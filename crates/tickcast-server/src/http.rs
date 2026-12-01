//! HTTP surface: publish API, health check, metrics and the WebSocket route.

use std::fmt::Write as _;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, FromRequestParts, State};
use axum::http::request::Parts;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::auth::api_key_matches;
use crate::state::{AppState, PublishError};
use crate::{native, pusher};

/// Room for the JSON envelope around a maximum-size payload.
const ENVELOPE_OVERHEAD_BYTES: usize = 1024;

pub(crate) fn router(state: Arc<AppState>) -> Router {
    let body_limit = state.config.max_payload_bytes + ENVELOPE_OVERHEAD_BYTES;
    let mut router = Router::new()
        .route("/v1/ws", get(native::upgrade))
        .route("/v1/publish", post(publish))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics));
    if state.pusher.is_some() {
        // The paths Pusher's client and server libraries use.
        router = router
            .route("/app/{key}", get(pusher::socket::upgrade))
            .route("/apps/{app_id}/events", post(pusher::api::events))
            .route(
                "/apps/{app_id}/batch_events",
                post(pusher::api::batch_events),
            )
            .route(
                "/apps/{app_id}/channels/{channel}/users",
                get(pusher::api::users),
            );
    }
    router
        .layer(DefaultBodyLimit::max(body_limit))
        .with_state(state)
}

/// Extracts the token from an `Authorization: Bearer <token>` header.
pub(crate) fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

#[derive(Deserialize)]
struct PublishRequest {
    channel: String,
    data: Box<RawValue>,
}

#[derive(Serialize)]
struct PublishResponse {
    seq: u64,
    subscribers: u64,
}

#[derive(Debug, thiserror::Error)]
enum ApiError {
    #[error("missing or invalid API key")]
    Unauthorized,
    #[error("invalid request body: {0}")]
    BadBody(#[from] serde_json::Error),
    #[error("payload is larger than {0} bytes")]
    PayloadTooLarge(usize),
    #[error(transparent)]
    Channel(#[from] tickcast_protocol::ChannelError),
    #[error("{0}")]
    Unavailable(String),
}

impl From<PublishError> for ApiError {
    fn from(error: PublishError) -> Self {
        match error {
            PublishError::Channel(invalid) => Self::Channel(invalid),
            #[cfg(feature = "redis")]
            PublishError::Cluster(unavailable) => Self::Unavailable(unavailable.to_string()),
        }
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::BadBody(_) | Self::Channel(_) => StatusCode::BAD_REQUEST,
            Self::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        };
        let body = ErrorBody {
            error: self.to_string(),
        };
        (status, Json(body)).into_response()
    }
}

/// Proof that a request carried the publish API key.
///
/// As an extractor it runs before the body is read, so a request without the
/// key is refused without buffering what it sends.
struct Authorized;

impl FromRequestParts<Arc<AppState>> for Authorized {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        if api_key_matches(state.config.api_key.as_deref(), bearer(&parts.headers)) {
            Ok(Self)
        } else {
            Err(ApiError::Unauthorized)
        }
    }
}

async fn publish(
    State(state): State<Arc<AppState>>,
    _: Authorized,
    body: Bytes,
) -> Result<Json<PublishResponse>, ApiError> {
    let request: PublishRequest = serde_json::from_slice(&body)?;
    let limit = state.config.max_payload_bytes;
    if request.data.get().len() > limit {
        return Err(ApiError::PayloadTooLarge(limit));
    }
    let outcome = state.publish_api(&request.channel, request.data).await?;
    Ok(Json(PublishResponse {
        seq: outcome.seq,
        subscribers: outcome.subscribers,
    }))
}

/// Whether the server delivers everything published; in a cluster, not
/// while it has lost the cluster's bus. Load balancers should send clients
/// elsewhere meanwhile; `/healthz` stays up, as the process is fine.
async fn readyz(State(state): State<Arc<AppState>>) -> (StatusCode, &'static str) {
    if state.is_ready() {
        (StatusCode::OK, "ready")
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "not following the cluster bus",
        )
    }
}

async fn healthz() -> &'static str {
    "ok"
}

async fn metrics(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let stats = state.hub.stats();
    let connections = state.connections.load(Ordering::Relaxed);
    let series: [(&str, &str, &str, u64); 11] = [
        (
            "tickcast_connections",
            "gauge",
            "Open WebSocket connections.",
            connections,
        ),
        (
            "tickcast_connections_rejected_total",
            "counter",
            "TCP connections refused because of the connection limit.",
            state.rejected.load(Ordering::Relaxed),
        ),
        (
            "tickcast_channels",
            "gauge",
            "Channels held in memory.",
            stats.channels,
        ),
        (
            "tickcast_subscriptions",
            "gauge",
            "Active subscriptions.",
            stats.subscriptions,
        ),
        (
            "tickcast_messages_published_total",
            "counter",
            "Messages accepted for publishing.",
            stats.published,
        ),
        (
            "tickcast_messages_delivered_total",
            "counter",
            "Frames handed to connections for writing.",
            stats.delivered,
        ),
        (
            "tickcast_messages_dropped_total",
            "counter",
            "Frames slow subscribers missed because the channel no longer kept them.",
            stats.dropped,
        ),
        (
            "tickcast_messages_conflated_total",
            "counter",
            "Frames skipped in favour of a newer one under the conflate policy.",
            stats.conflated,
        ),
        (
            "tickcast_slow_consumers_disconnected_total",
            "counter",
            "Subscribers disconnected for being slow.",
            stats.kicked,
        ),
        (
            "tickcast_write_timeouts_total",
            "counter",
            "Connections closed because the client stopped reading.",
            state.write_timeouts.load(Ordering::Relaxed),
        ),
        (
            "tickcast_retained_expired_total",
            "counter",
            "Retained messages dropped after the retention TTL.",
            stats.retained_expired,
        ),
    ];

    let mut body = String::with_capacity(1024);
    #[cfg(feature = "redis")]
    let cluster = state.cluster.get().map(|cluster| {
        [
            (
                "tickcast_cluster_following",
                "gauge",
                "1 while this server follows the cluster's bus.",
                u64::from(cluster.is_following()),
            ),
            (
                "tickcast_cluster_stale_messages_total",
                "counter",
                "Messages from the cluster numbered below what this server had delivered.",
                cluster.stale_messages(),
            ),
            (
                "tickcast_cluster_client_events_dropped_total",
                "counter",
                "Pusher client events this server could not hand to the cluster's Redis.",
                cluster.presence.dropped_events(),
            ),
        ]
    });
    #[cfg(not(feature = "redis"))]
    let cluster: Option<[(&str, &str, &str, u64); 0]> = None;
    let webhooks = state
        .pusher
        .as_ref()
        .and_then(|app| app.webhooks.as_ref())
        .map(|hooks| {
            [
                (
                    "tickcast_pusher_webhook_events_sent_total",
                    "counter",
                    "Pusher webhook events the receiver acknowledged.",
                    hooks.sent(),
                ),
                (
                    "tickcast_pusher_webhook_events_failed_total",
                    "counter",
                    "Pusher webhook events given up on after five minutes of failed requests.",
                    hooks.failed(),
                ),
                (
                    "tickcast_pusher_webhook_events_dropped_total",
                    "counter",
                    "Pusher webhook events dropped because --pusher-webhook-backlog was full.",
                    hooks.dropped(),
                ),
            ]
        });
    let extra = cluster
        .into_iter()
        .flatten()
        .chain(webhooks.into_iter().flatten());
    for (name, kind, help, value) in series.into_iter().chain(extra) {
        // Writing to a String cannot fail.
        let _ = writeln!(
            body,
            "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
        );
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}
