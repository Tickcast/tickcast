//! The parts of Pusher's HTTP API that publish, `POST /apps/{id}/events` and
//! `POST /apps/{id}/batch_events`, and that list a presence channel's users,
//! `GET /apps/{id}/channels/{channel}/users`; with Pusher's request signing.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use md5::{Digest, Md5};
use serde::Deserialize;
use serde_json::json;

use super::{access, hex, is_cache, validate_channel, Access, App};
use crate::auth::constant_time_eq;
use crate::state::{AppState, Published};

/// How far a request's timestamp may be from this server's clock, in seconds.
const TIMESTAMP_TOLERANCE_SECS: u64 = 600;
/// Most channels one event may be sent to.
const MAX_CHANNELS_PER_EVENT: usize = 100;
/// Most events in one batch request.
const MAX_BATCH_EVENTS: usize = 10;
/// Longest event name.
const MAX_EVENT_NAME_LEN: usize = 200;
/// Event names the protocol keeps for itself. An application event with one
/// of these would pass for a frame from the server.
const RESERVED_EVENT_PREFIXES: [&str; 2] = ["pusher:", "pusher_internal:"];

#[derive(Debug, thiserror::Error)]
pub(crate) enum ApiError {
    #[error("no application with that id")]
    UnknownApp,
    #[error("request signature rejected: {0}")]
    Unauthorized(&'static str),
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("event data is larger than {0} bytes")]
    TooLarge(usize),
    #[error("{0}")]
    Unavailable(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self {
            Self::UnknownApp => StatusCode::NOT_FOUND,
            Self::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            Self::Invalid(_) => StatusCode::BAD_REQUEST,
            Self::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        };
        (status, Json(json!({"error": self.to_string()}))).into_response()
    }
}

/// Proof that a request carries a valid Pusher signature.
///
/// The signature is the secret's HMAC over the method, the path and the
/// query parameters in key order. Those parameters name the key, a timestamp
/// and, for a `POST`, the MD5 of the body, so the body is covered without
/// being part of what is signed. As an extractor this runs before the body
/// is read: a request that is not signed is refused without its body being
/// buffered. What is left for a `POST` handler is [`Signed::covers`].
pub(crate) struct Signed {
    /// `None` for a `GET`, which has no body.
    body_md5: Option<String>,
}

impl FromRequestParts<Arc<AppState>> for Signed {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        let path = parts.uri.path();
        let app_id = path
            .strip_prefix("/apps/")
            .and_then(|rest| rest.split('/').next());
        let app = state
            .pusher
            .as_ref()
            .filter(|app| Some(app.id.as_str()) == app_id)
            .ok_or(ApiError::UnknownApp)?;
        let Query(query) = Query::<Vec<(String, String)>>::try_from_uri(&parts.uri)
            .map_err(|_| ApiError::Unauthorized("unreadable query string"))?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since_epoch| since_epoch.as_secs());
        verify(app, (parts.method.as_str(), path), &query, now)
    }
}

impl Signed {
    /// Checks that `body` is the body the signature was made for.
    fn covers(&self, body: &[u8]) -> Result<(), ApiError> {
        if self.body_md5.as_deref() == Some(hex(&Md5::digest(body)).as_str()) {
            Ok(())
        } else {
            Err(ApiError::Unauthorized("body_md5 does not match the body"))
        }
    }
}

fn verify(
    app: &App,
    (method, path): (&str, &str),
    query: &[(String, String)],
    now: u64,
) -> Result<Signed, ApiError> {
    // Keys compare without case, as they are signed in lower case.
    let mut params: Vec<(String, &str)> = query
        .iter()
        .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
        .collect();
    params.sort();
    if params.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        // Which of two values would count is not something to guess at.
        return Err(ApiError::Unauthorized("a parameter is given twice"));
    }
    let param = |name: &str| {
        params
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| *value)
    };

    if param("auth_key") != Some(app.key.as_str()) {
        return Err(ApiError::Unauthorized("unknown auth_key"));
    }
    let timestamp: u64 = param("auth_timestamp")
        .and_then(|value| value.parse().ok())
        .ok_or(ApiError::Unauthorized("missing auth_timestamp"))?;
    if now.abs_diff(timestamp) > TIMESTAMP_TOLERANCE_SECS {
        return Err(ApiError::Unauthorized("auth_timestamp is too far from now"));
    }
    let body_md5 = param("body_md5");
    // Only a request without a body may leave it out.
    if !matches!(method, "GET" | "HEAD") && body_md5.is_none() {
        return Err(ApiError::Unauthorized("missing body_md5"));
    }
    let given = param("auth_signature").ok_or(ApiError::Unauthorized("missing auth_signature"))?;

    let signed: Vec<String> = params
        .iter()
        .filter(|(key, _)| key != "auth_signature")
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    let expected = app.sign(&format!("{method}\n{path}\n{}", signed.join("&")));
    if !constant_time_eq(expected.as_bytes(), given.as_bytes()) {
        return Err(ApiError::Unauthorized("auth_signature does not match"));
    }
    Ok(Signed {
        body_md5: body_md5.map(str::to_owned),
    })
}

/// `GET /apps/{id}/channels/{channel}/users`: the users on a presence
/// channel, as `{"users": [{"id": "..."}]}`.
pub(crate) async fn users(
    State(state): State<Arc<AppState>>,
    _signed: Signed,
    Path((_, channel)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let Some(app) = state.pusher.as_ref() else {
        return Err(ApiError::UnknownApp);
    };
    validate_channel(&channel).map_err(|why| ApiError::Invalid(format!("{channel}: {why}")))?;
    if access(&channel) != Access::Presence {
        return Err(ApiError::Invalid(format!(
            "{channel}: only presence channels have users"
        )));
    }
    let key = app.hub_key(&channel);
    #[cfg(feature = "redis")]
    if let Some(cluster) = state.cluster.get() {
        let users = crate::cluster::presence::users(cluster, &key)
            .await
            .map_err(|error| ApiError::Unavailable(format!("cluster unavailable: {error}")))?;
        let users: Vec<_> = users.iter().map(|id| json!({"id": id})).collect();
        return Ok(Json(json!({"users": users})));
    }
    let users: Vec<_> = app
        .presence
        .users(&key)
        .iter()
        .map(|id| json!({"id": id}))
        .collect();
    Ok(Json(json!({"users": users})))
}

/// One event to publish, as the API takes it.
#[derive(Deserialize)]
struct Trigger {
    name: String,
    /// A string; applications put JSON in it.
    data: String,
    #[serde(default)]
    channels: Vec<String>,
    #[serde(default)]
    channel: Option<String>,
    /// A connection that must not receive the event, usually the one whose
    /// user caused it.
    #[serde(default)]
    socket_id: Option<String>,
}

#[derive(Deserialize)]
struct Batch {
    batch: Vec<Trigger>,
}

/// `POST /apps/{id}/events`: publishes one event to one or more channels.
pub(crate) async fn events(
    State(state): State<Arc<AppState>>,
    signed: Signed,
    body: Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    signed.covers(&body)?;
    let trigger: Trigger =
        serde_json::from_slice(&body).map_err(|error| ApiError::Invalid(error.to_string()))?;
    check(&state, &trigger)?;
    publish(&state, &trigger).await?;
    Ok(Json(json!({})))
}

/// `POST /apps/{id}/batch_events`: publishes several events in one request.
pub(crate) async fn batch_events(
    State(state): State<Arc<AppState>>,
    signed: Signed,
    body: Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    signed.covers(&body)?;
    let batch: Batch =
        serde_json::from_slice(&body).map_err(|error| ApiError::Invalid(error.to_string()))?;
    if batch.batch.len() > MAX_BATCH_EVENTS {
        return Err(ApiError::Invalid(format!(
            "a batch holds at most {MAX_BATCH_EVENTS} events"
        )));
    }
    // Nothing is published unless every event in the batch is acceptable.
    for trigger in &batch.batch {
        if !trigger.channels.is_empty() {
            let reason = "an event in a batch names one channel, with `channel`";
            return Err(ApiError::Invalid(reason.to_owned()));
        }
        check(&state, trigger)?;
    }
    for trigger in &batch.batch {
        publish(&state, trigger).await?;
    }
    Ok(Json(json!({})))
}

/// The channels an event goes to: `channels`, `channel`, or both.
fn targets(trigger: &Trigger) -> impl Iterator<Item = &str> {
    trigger
        .channels
        .iter()
        .chain(trigger.channel.as_ref())
        .map(String::as_str)
}

fn check(state: &AppState, trigger: &Trigger) -> Result<(), ApiError> {
    let name = trigger.name.as_str();
    if name.is_empty() || name.len() > MAX_EVENT_NAME_LEN {
        return Err(ApiError::Invalid(format!(
            "an event name has 1 to {MAX_EVENT_NAME_LEN} characters"
        )));
    }
    if RESERVED_EVENT_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
    {
        return Err(ApiError::Invalid(format!(
            "{name}: names starting with `pusher:` or `pusher_internal:` are the protocol's own"
        )));
    }
    // Measured as it will sit in a frame, quoted and escaped. That is what a
    // connection's write buffer has to hold, and escaping can make a string
    // several times its length.
    let limit = state.config.max_payload_bytes;
    let framed = serde_json::to_string(&trigger.data).map_or(usize::MAX, |quoted| quoted.len());
    if framed > limit.saturating_add(2) {
        return Err(ApiError::TooLarge(limit));
    }

    let mut seen = HashSet::new();
    for channel in targets(trigger) {
        validate_channel(channel).map_err(|why| ApiError::Invalid(format!("{channel}: {why}")))?;
        if !seen.insert(channel) {
            // Repeating a name would turn one request into a burst on one channel.
            return Err(ApiError::Invalid(format!("{channel}: named twice")));
        }
    }
    if seen.is_empty() || seen.len() > MAX_CHANNELS_PER_EVENT {
        return Err(ApiError::Invalid(format!(
            "an event goes to 1 to {MAX_CHANNELS_PER_EVENT} channels"
        )));
    }
    Ok(())
}

/// Publishes an event that [`check`] has accepted: through the cluster when
/// there is one, so that every server delivers it, and here otherwise.
async fn publish(state: &AppState, trigger: &Trigger) -> Result<(), ApiError> {
    let Some(app) = state.pusher.as_ref() else {
        return Ok(());
    };
    #[cfg(feature = "redis")]
    if let Some(cluster) = state.cluster.get() {
        // The data travels as the JSON string it is in the event.
        let data = serde_json::value::to_raw_value(&trigger.data)
            .map_err(|error| ApiError::Invalid(error.to_string()))?;
        for channel in targets(trigger) {
            let wire = crate::cluster::Wire {
                k: crate::cluster::Kind::Pusher,
                r: is_cache(channel),
                c: channel,
                d: &data,
                e: Some(&trigger.name),
                // Each server matches it against the ids it issued itself.
                s: trigger.socket_id.as_deref(),
                a: Some(app.id()),
                u: None,
            };
            cluster
                .publish(state, &app.hub_key(channel), &wire)
                .await
                // Events already sent to other channels of this request stay
                // sent; docs/pusher.md says so.
                .map_err(|unavailable| ApiError::Unavailable(unavailable.to_string()))?;
        }
        return Ok(());
    }
    // A socket id this server did not issue excludes nobody.
    let except = trigger
        .socket_id
        .as_deref()
        .and_then(|socket_id| app.socket_of(socket_id));
    for channel in targets(trigger) {
        // Encoded only if the hub takes the event: an ordinary channel
        // nobody is subscribed to costs no more than the lookup.
        let frame = |_seq| Published {
            text: super::frame(&trigger.name, channel, &trigger.data),
            except,
        };
        let key = app.hub_key(channel);
        // Only a cache channel keeps its last event for later subscribers.
        if is_cache(channel) {
            state.hub.publish(&key, frame);
        } else {
            state.hub.publish_transient(&key, frame);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::config::Config;

    fn app() -> App {
        let config = Config::parse_from([
            "tickcast",
            "--dev",
            "--pusher-app-id",
            "3",
            "--pusher-app-key",
            "278d425bdf160c739803",
            "--pusher-app-secret",
            "7ad3773142a6692b25b8",
        ]);
        App::from_config(&config).expect("pusher is configured")
    }

    /// The worked example of Pusher's REST API reference.
    fn documented() -> Vec<(String, String)> {
        [
            ("auth_key", "278d425bdf160c739803"),
            ("auth_timestamp", "1353088179"),
            ("auth_version", "1.0"),
            ("body_md5", "ec365a775a4cd0599faeb73354201b6f"),
            (
                "auth_signature",
                "da454824c97ba181a32ccc17a72625ba02771f50b50e1e7430e47a1f3f457e6c",
            ),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .to_vec()
    }

    const DOCUMENTED_AT: u64 = 1_353_088_179;

    #[test]
    fn pushers_documented_request_verifies_and_covers_its_body() {
        let signed = verify(
            &app(),
            ("POST", "/apps/3/events"),
            &documented(),
            DOCUMENTED_AT,
        )
        .expect("valid");

        let body = br#"{"name":"foo","channels":["project-3"],"data":"{\"some\":\"data\"}"}"#;
        assert!(signed.covers(body).is_ok());
        assert!(signed.covers(b"{}").is_err());
    }

    #[test]
    fn anything_that_was_not_signed_is_refused() {
        let app = app();
        let refused = |path: &str, query: &[(String, String)], now: u64| {
            verify(&app, ("POST", path), query, now).is_err()
        };
        // The same request with another method.
        assert!(verify(
            &app,
            ("GET", "/apps/3/events"),
            &documented(),
            DOCUMENTED_AT
        )
        .is_err());

        // Another path, or the same request ten minutes and a second later.
        assert!(refused(
            "/apps/3/batch_events",
            &documented(),
            DOCUMENTED_AT
        ));
        assert!(refused(
            "/apps/3/events",
            &documented(),
            DOCUMENTED_AT + 601
        ));

        // A parameter changed, added, repeated or left out.
        let mut changed = documented();
        changed[3].1 = "00000000000000000000000000000000".to_owned();
        assert!(refused("/apps/3/events", &changed, DOCUMENTED_AT));
        let mut added = documented();
        added.push(("info".to_owned(), "user_count".to_owned()));
        assert!(refused("/apps/3/events", &added, DOCUMENTED_AT));
        let mut repeated = documented();
        repeated.push(("AUTH_KEY".to_owned(), "278d425bdf160c739803".to_owned()));
        assert!(refused("/apps/3/events", &repeated, DOCUMENTED_AT));
        for missing in 0..documented().len() {
            let mut without = documented();
            without.remove(missing);
            assert!(
                refused("/apps/3/events", &without, DOCUMENTED_AT),
                "{missing}"
            );
        }
    }

    #[test]
    fn a_get_is_signed_without_a_body_and_covers_none() {
        let app = app();
        let path = "/apps/3/channels/presence-room/users";
        let query = |signature: String| {
            [
                ("auth_key", "278d425bdf160c739803".to_owned()),
                ("auth_timestamp", DOCUMENTED_AT.to_string()),
                ("auth_version", "1.0".to_owned()),
                ("auth_signature", signature),
            ]
            .map(|(key, value)| (key.to_owned(), value))
            .to_vec()
        };
        let signature = app.sign(&format!(
            "GET\n{path}\nauth_key=278d425bdf160c739803&auth_timestamp={DOCUMENTED_AT}&auth_version=1.0"
        ));

        let signed = verify(
            &app,
            ("GET", path),
            &query(signature.clone()),
            DOCUMENTED_AT,
        )
        .expect("valid");
        assert!(
            signed.covers(b"").is_err(),
            "a GET signature covers no body"
        );
        // The same signature does not make a POST without body_md5 valid.
        assert!(verify(&app, ("POST", path), &query(signature), DOCUMENTED_AT).is_err());
    }
}
