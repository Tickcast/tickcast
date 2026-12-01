//! Compatibility with the Pusher Channels protocol, so that applications
//! written for Pusher, with its client and server libraries, can point at
//! Tickcast unchanged. `docs/pusher.md` lists what is covered.
//!
//! [`socket`] is the WebSocket side and [`api`] the HTTP side. Both sit on
//! the same hub as Tickcast's own protocol. Pusher channels get hub names
//! that no Tickcast channel can have, so the two never meet.

pub(crate) mod api;
pub(crate) mod presence;
pub(crate) mod socket;
pub(crate) mod webhook;

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::time::{Duration, Instant};

use hmac::{Hmac, Mac};
use sha2::Sha256;
use tickcast_core::ConnId;

use crate::config::Config;
use crate::state::Frame;

/// Close code Pusher clients take as "this application does not exist here;
/// do not reconnect".
pub(crate) const CLOSE_UNKNOWN_APP: u16 = 4001;
/// Close code Pusher clients take as "reconnect now".
pub(crate) const CLOSE_RECONNECT: u16 = 4200;
/// Close code Pusher clients take as "full at the moment; try again later".
pub(crate) const CLOSE_OVER_CAPACITY: u16 = 4100;

/// Longest channel name Pusher accepts.
const MAX_CHANNEL_LEN: usize = 164;
/// The window `--pusher-client-event-rate` and
/// `--pusher-presence-join-rate` count in.
const RATE_WINDOW: Duration = Duration::from_secs(1);

/// The frame of an application event on `channel`.
pub(crate) fn frame(event: &str, channel: &str, data: &str) -> Frame {
    frame_from(event, channel, data, None)
}

/// The frame of an event on `channel`, with the user who sent it for a
/// client event on a presence channel.
pub(crate) fn frame_from(event: &str, channel: &str, data: &str, user_id: Option<&str>) -> Frame {
    socket::encode(&socket::Event {
        event,
        channel: Some(channel),
        data,
        user_id,
    })
}

/// The Pusher application this server answers for.
pub(crate) struct App {
    id: String,
    key: String,
    secret: String,
    /// Keyed with random numbers at start. Socket ids come out of it, so a
    /// client cannot work out anyone else's from its own.
    ids: RandomState,
    /// First half of every socket id this process hands out. It changes with
    /// every start, so an id from an earlier run is never taken for a
    /// connection of this one.
    instance: u32,
    /// Who is on each presence channel.
    pub(crate) presence: presence::Presence,
    /// With `--pusher-webhook-url`.
    pub(crate) webhooks: Option<webhook::Webhooks>,
}

/// What a connection that speaks Pusher needs to remember.
pub(crate) struct Client {
    /// Whether the key in the connection URL was this server's application.
    pub(crate) known_app: bool,
    /// Whether the connection came in above `--pusher-max-connections`.
    pub(crate) over_capacity: bool,
    /// Second half of the connection's socket id.
    pub(crate) socket: u64,
    /// Start of the second the counts below are for.
    pub(crate) window: Instant,
    /// Client events sent in that second.
    pub(crate) events: u32,
    /// Presence channels joined in that second.
    pub(crate) joins: u32,
}

/// What a Pusher connection may only do so many times per second.
#[derive(Clone, Copy)]
pub(crate) enum Limited {
    ClientEvent,
    PresenceJoin,
}

impl Client {
    /// A new connection to the application with key `known_app`.
    pub(crate) fn new(known_app: bool) -> Self {
        Self {
            known_app,
            // Both are settled once the connection has its number.
            over_capacity: false,
            socket: 0,
            window: Instant::now(),
            events: 0,
            joins: 0,
        }
    }

    /// Counts one more `what`, if fewer than `rate` happened in the current
    /// second; `false` if the connection has used them up. A rate of 0 is
    /// no limit.
    pub(crate) fn take(&mut self, what: Limited, rate: u32) -> bool {
        if rate == 0 {
            return true;
        }
        let now = Instant::now();
        if now.duration_since(self.window) >= RATE_WINDOW {
            self.window = now;
            self.events = 0;
            self.joins = 0;
        }
        let count = match what {
            Limited::ClientEvent => &mut self.events,
            Limited::PresenceJoin => &mut self.joins,
        };
        if *count >= rate {
            return false;
        }
        *count += 1;
        true
    }
}

/// How a channel's name says it may be subscribed to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Access {
    /// Anyone who knows the application key.
    Public,
    /// Holders of a signature from the application's backend.
    Private,
    /// Like `Private`, and the signature also names the user, whom the
    /// channel's other subscribers are told about.
    Presence,
    /// A kind of channel this server does not offer; the text names it.
    Unsupported(&'static str),
}

impl App {
    /// The application named by the `--pusher-app-*` settings, if they are set.
    pub(crate) fn from_config(config: &Config) -> Option<Self> {
        let ids = RandomState::new();
        Some(Self {
            id: config.pusher_app_id.clone()?,
            key: config.pusher_app_key.clone()?,
            secret: config.pusher_app_secret.clone()?,
            instance: (ids.hash_one("instance") as u32).max(1),
            ids,
            presence: presence::Presence::default(),
            webhooks: webhook::Webhooks::from_config(config),
        })
    }

    /// Second half of a connection's socket id. Connections are numbered in
    /// order; this is not, so that knowing one id says nothing about another.
    /// A backend may pass a client's socket id back to keep an event from
    /// that client, and a guessable id would let a client name someone else.
    pub(crate) fn socket_number(&self, conn: ConnId) -> u64 {
        self.ids.hash_one(conn.get()).max(1)
    }

    /// The application's id.
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// The application's key.
    pub(crate) fn key(&self) -> &str {
        &self.key
    }

    /// A socket id: two numbers joined by a dot, the form Pusher's libraries
    /// check for.
    pub(crate) fn socket_id(&self, socket: u64) -> String {
        format!("{}.{socket}", self.instance)
    }

    /// The second half of a socket id this process handed out.
    pub(crate) fn socket_of(&self, socket_id: &str) -> Option<u64> {
        let (instance, socket) = socket_id.split_once('.')?;
        (instance.parse() == Ok(self.instance))
            .then(|| socket.parse().ok())
            .flatten()
    }

    /// Name of a Pusher channel in the hub. `#` cannot appear in a Tickcast
    /// channel name or in a Pusher one, so the names cannot collide.
    pub(crate) fn hub_key(&self, channel: &str) -> String {
        format!("#{}#{channel}", self.id)
    }

    /// The Pusher channel a hub name made by [`App::hub_key`] stands for.
    pub(crate) fn channel_of<'a>(&self, key: &'a str) -> Option<&'a str> {
        key.strip_prefix('#')?
            .strip_prefix(self.id.as_str())?
            .strip_prefix('#')
    }

    /// Hex HMAC-SHA256 of `message` under the application secret, which is
    /// how Pusher signs both subscriptions and API requests.
    pub(crate) fn sign(&self, message: &str) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(self.secret.as_bytes())
            .expect("HMAC accepts a key of any length");
        mac.update(message.as_bytes());
        hex(&mac.finalize().into_bytes())
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        // Writing to a String cannot fail.
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Checks a channel name against Pusher's rules: 1 to 164 characters out of
/// letters, digits and `_ - = @ , . ;`.
pub(crate) fn validate_channel(name: &str) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("channel name is empty");
    }
    if name.len() > MAX_CHANNEL_LEN {
        return Err("channel name is longer than 164 characters");
    }
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b"_-=@,.;".contains(&b);
    if name.bytes().all(allowed) {
        Ok(())
    } else {
        Err("channel name may only contain letters, digits and _ - = @ , . ;")
    }
}

/// What subscribing to `channel` takes, going by its prefix.
pub(crate) fn access(channel: &str) -> Access {
    if channel.starts_with("private-encrypted-") {
        Access::Unsupported("encrypted channels are not supported")
    } else if channel.starts_with("presence-cache-") {
        // A cache channel's last event is the newest frame the hub holds for
        // it, and member events would take its place.
        Access::Unsupported("presence cache channels are not supported")
    } else if channel.starts_with("presence-") {
        Access::Presence
    } else if channel.starts_with("private-") {
        Access::Private
    } else {
        Access::Public
    }
}

/// Whether `channel` is a cache channel: one whose last event is given to
/// every new subscriber. That is Tickcast's retained last value.
pub(crate) fn is_cache(channel: &str) -> bool {
    let name = channel
        .strip_prefix("private-")
        .or_else(|| channel.strip_prefix("presence-"))
        .unwrap_or(channel);
    name.starts_with("cache-")
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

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

    #[test]
    fn signatures_match_pushers_documented_examples() {
        // From the Pusher docs: authorising socket 1234.1234 for a private channel.
        assert_eq!(
            app().sign("1234.1234:private-foobar"),
            "58df8b0c36d6982b82c3ecf6b4662e34fe8c25bba48f5369f135bf843651c3a4"
        );
        // From the Pusher REST API reference: a request to trigger an event.
        assert_eq!(
            app().sign(
                "POST\n/apps/3/events\nauth_key=278d425bdf160c739803&auth_timestamp=1353088179\
                 &auth_version=1.0&body_md5=ec365a775a4cd0599faeb73354201b6f"
            ),
            "da454824c97ba181a32ccc17a72625ba02771f50b50e1e7430e47a1f3f457e6c"
        );
    }

    #[test]
    fn socket_ids_are_two_numbers_and_only_this_process_owns_them() {
        let app = app();
        let hub = tickcast_core::Hub::<()>::new(tickcast_core::HubConfig::default());
        let socket = app.socket_number(hub.next_conn_id());
        let socket_id = app.socket_id(socket);

        let (first, second) = socket_id.split_once('.').expect("two parts");
        assert!(first.parse::<u64>().is_ok() && second.parse::<u64>().is_ok());
        assert_eq!(app.socket_of(&socket_id), Some(socket));
        assert_eq!(app.socket_of("0.1"), None, "another process's id");
        assert_eq!(app.socket_of("not-an-id"), None);
    }

    #[test]
    fn socket_ids_do_not_follow_the_order_of_connections() {
        let (app, other) = (app(), app());
        let hub = tickcast_core::Hub::<()>::new(tickcast_core::HubConfig::default());
        let conns: Vec<_> = (0..100).map(|_| hub.next_conn_id()).collect();
        let sockets: Vec<u64> = conns.iter().map(|conn| app.socket_number(*conn)).collect();

        let steps: std::collections::HashSet<u64> = sockets
            .windows(2)
            .map(|pair| pair[1].wrapping_sub(pair[0]))
            .collect();
        assert!(steps.len() > 90, "ids advance by a pattern");
        // Keyed afresh at every start: the same connections get other ids.
        assert_ne!(app.socket_number(conns[0]), other.socket_number(conns[0]));
    }

    #[test]
    fn channel_names_follow_pushers_rules() {
        for name in [
            "my-channel",
            "private-chat.42",
            "presence-room_1",
            "a=b@c,d;e",
        ] {
            assert_eq!(validate_channel(name), Ok(()), "{name}");
        }
        for name in ["", "has space", "slash/no", "colon:no", "hash#no"] {
            assert!(validate_channel(name).is_err(), "{name}");
        }
        assert!(validate_channel(&"x".repeat(165)).is_err());
    }

    #[test]
    fn prefixes_decide_access_and_caching() {
        assert_eq!(access("news"), Access::Public);
        assert_eq!(access("private-chat"), Access::Private);
        assert_eq!(access("presence-room"), Access::Presence);
        for unsupported in ["private-encrypted-x", "presence-cache-room"] {
            assert!(
                matches!(access(unsupported), Access::Unsupported(_)),
                "{unsupported}"
            );
        }

        assert!(is_cache("cache-odds"));
        assert!(is_cache("private-cache-odds"));
        assert!(!is_cache("odds"));
        assert!(!is_cache("private-odds-cache-"));
    }

    #[test]
    fn hub_keys_cannot_be_tickcast_channel_names() {
        let app = app();
        let key = app.hub_key("my-channel");
        assert_eq!(key, "#3#my-channel");
        assert!(tickcast_protocol::validate_channel(&key).is_err());
        assert_eq!(app.channel_of(&key), Some("my-channel"));
        assert_eq!(app.channel_of("#30#my-channel"), None);
        assert_eq!(app.channel_of("my-channel"), None);
    }
}
