//! Tickcast's own protocol, version 1: the frames of `docs/protocol.md` on
//! top of the connection loop in [`crate::ws`].

use std::sync::Arc;

use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use tickcast_core::Resume;
use tickcast_protocol::{validate_channel, ClientMsg, ErrorCode, ServerMsg};

use crate::http::bearer;
use crate::state::{encode, AppState, Frame};
use crate::ws::{self, Dialect, JoinError, Session};

/// Protocol version announced in `hello`.
const PROTOCOL_VERSION: u32 = 1;

#[derive(Deserialize)]
pub(crate) struct WsQuery {
    token: Option<String>,
}

/// `GET /v1/ws`: authenticates the request and upgrades it to a WebSocket.
pub(crate) async fn upgrade(
    State(state): State<Arc<AppState>>,
    Query(query): Query<WsQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let token = query.token.as_deref().or_else(|| bearer(&headers));
    let grant = match state.auth.authorize(token) {
        Ok(grant) => grant,
        Err(error) => return (StatusCode::UNAUTHORIZED, error.to_string()).into_response(),
    };
    ws::upgrade(ws, state, Dialect::Native(grant))
}

/// The first frame on every connection.
pub(crate) fn hello(session: &Session) -> Frame {
    encode(&ServerMsg::Hello {
        sid: session.conn.get(),
        v: PROTOCOL_VERSION,
        ping_interval_s: session.state.config.ping_interval_secs,
    })
}

/// Handles one client text frame and returns the frames to send back.
pub(crate) fn handle(session: &mut Session, text: &str) -> Vec<Frame> {
    match serde_json::from_str::<ClientMsg>(text) {
        Ok(ClientMsg::Sub {
            ch,
            id,
            since,
            epoch,
        }) => {
            // Without the epoch a sequence number says nothing, so `since`
            // alone asks for no more than an ordinary subscription.
            let resume = since
                .zip(epoch)
                .map(|(since, epoch)| Resume { epoch, since });
            subscribe(session, ch, id, resume)
        }
        Ok(ClientMsg::Unsub { ch, id }) => {
            session.leave(&ch);
            vec![encode(&ServerMsg::UnsubOk { ch, id })]
        }
        Ok(ClientMsg::Ping) => vec![encode(&ServerMsg::Pong)],
        Err(_) => vec![error(
            ErrorCode::BadRequest,
            "unrecognised frame",
            None,
            None,
        )],
    }
}

/// The answer to a binary frame.
pub(crate) fn binary_refused() -> Frame {
    error(
        ErrorCode::BadRequest,
        "binary frames are not supported",
        None,
        None,
    )
}

fn subscribe(
    session: &mut Session,
    ch: String,
    id: Option<u64>,
    resume: Option<Resume>,
) -> Vec<Frame> {
    if let Err(invalid) = validate_channel(&ch) {
        return vec![error(
            ErrorCode::InvalidChannel,
            &invalid.to_string(),
            Some(ch),
            id,
        )];
    }
    let allowed = match &session.dialect {
        Dialect::Native(grant) => grant.allows(&ch),
        Dialect::Pusher(_) => false,
    };
    if !allowed {
        return vec![error(
            ErrorCode::Forbidden,
            "token does not grant this channel",
            Some(ch),
            id,
        )];
    }
    let joined = match session.join(&ch, session.state.config.max_channels, resume) {
        Ok(joined) => joined,
        Err(refused) => {
            let msg = match refused {
                JoinError::TooManySubscriptions => "too many subscriptions on this connection",
                JoinError::TooManyChannels => "server channel limit reached",
            };
            return vec![error(ErrorCode::LimitExceeded, msg, Some(ch), id)];
        }
    };
    // `sub_ok`, then the retained message, which is `seq` itself. A client
    // that resumed gets neither here: what it missed, the newest included,
    // comes through the connection's normal path, in order.
    let mut replies = vec![encode(&ServerMsg::SubOk {
        ch,
        seq: joined.seq,
        epoch: joined.epoch,
        recovered: resume.map(|_| joined.recovered),
        id,
    })];
    replies.extend(joined.last);
    replies
}

fn error(code: ErrorCode, msg: &str, ch: Option<String>, id: Option<u64>) -> Frame {
    encode(&ServerMsg::Err {
        code,
        msg: msg.to_owned(),
        ch,
        id,
    })
}
