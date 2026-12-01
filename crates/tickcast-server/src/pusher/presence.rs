//! Who is on each presence channel.
//!
//! A presence channel tells its subscribers who else is subscribed: the
//! current members when they join, then a `pusher_internal:member_added` or
//! `pusher_internal:member_removed` for every change. A member is a user,
//! named by the `user_id` the application's backend signed; a user on
//! several connections is one member, added with the first connection and
//! removed with the last.
//!
//! The member lists are kept here, apart from the hub, one lock per channel.
//! It is taken only when a connection joins or leaves the channel, never when
//! a message is published. While it is held, a joining connection subscribes
//! to the hub and takes the list, and member events are published, so every
//! subscriber gets exactly the changes made after the list it was given, in
//! order. For that to stay true, presence channels never skip a frame in the
//! hub ([`tickcast_core::Subscription::require_every_frame`]): a subscriber
//! too far behind is disconnected, and gets a fresh list when it comes back.
//! Lock order: this map's, then the hub's.

use std::collections::HashMap;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tickcast_core::{ConnId, Hub};

use crate::state::{Frame, Published};

/// Longest `user_id` Pusher accepts, in characters.
const MAX_USER_ID_CHARS: usize = 128;
/// Largest `user_info` Pusher accepts, in bytes of JSON.
const MAX_USER_INFO_BYTES: usize = 1024;

/// The member lists of every presence channel, keyed by hub channel name.
#[derive(Default)]
pub(crate) struct Presence {
    channels: DashMap<Box<str>, Roster>,
}

#[derive(Default)]
struct Roster {
    members: HashMap<Box<str>, Member>,
    /// The user each subscribed connection joined as.
    connections: HashMap<ConnId, Box<str>>,
    /// The `subscription_succeeded` frame for the current members, built
    /// when the members change, so a client that subscribes again and again
    /// does not have the list encoded every time.
    list: Option<Frame>,
}

struct Member {
    info: Option<Box<RawValue>>,
    /// Connections of this user on the channel.
    connections: u32,
}

/// A user about to join a presence channel, as the application's backend
/// described it in the signed `channel_data`.
pub(crate) struct Joining {
    user_id: Box<str>,
    info: Option<Box<RawValue>>,
}

/// What a channel's member list may grow to.
#[derive(Clone, Copy)]
pub(crate) struct Limits {
    /// Users on the channel.
    pub(crate) members: usize,
    /// Size of the frame carrying the list. A frame larger than the payload
    /// limit could fail to fit the connection's write buffer.
    pub(crate) list_bytes: usize,
}

/// Why a connection did not join a presence channel.
#[derive(Debug)]
pub(crate) enum Refused<E> {
    /// The channel has [`Limits::members`] other users already.
    Full,
    /// The list with this user in it would be larger than [`Limits::list_bytes`].
    ListTooLarge,
    /// Subscribing to the hub failed.
    Subscribe(E),
}

#[derive(Deserialize)]
struct ChannelData {
    user_id: serde_json::Value,
    #[serde(default)]
    user_info: Option<Box<RawValue>>,
}

impl Joining {
    /// Reads `channel_data`: `{"user_id": ..., "user_info": ...}`. The id may
    /// be a number, as Laravel sends it, and is kept as its decimal text.
    pub(crate) fn parse(channel_data: &str) -> Result<Self, &'static str> {
        let data: ChannelData = serde_json::from_str(channel_data)
            .map_err(|_| "channel_data must be a JSON object with a user_id")?;
        let user_id = match data.user_id {
            serde_json::Value::String(id) => id,
            serde_json::Value::Number(id) if id.is_u64() || id.is_i64() => id.to_string(),
            _ => return Err("user_id must be a string or an integer"),
        };
        if user_id.is_empty() || user_id.chars().count() > MAX_USER_ID_CHARS {
            return Err("user_id must have 1 to 128 characters");
        }
        if data
            .user_info
            .as_ref()
            .is_some_and(|info| info.get().len() > MAX_USER_INFO_BYTES)
        {
            return Err("user_info must be at most 1024 bytes of JSON");
        }
        Ok(Self {
            user_id: user_id.into(),
            info: data.user_info,
        })
    }
}

/// `data` of `pusher_internal:subscription_succeeded` on a presence channel.
#[derive(Serialize)]
struct Snapshot<'a> {
    presence: Members<'a>,
}

#[derive(Serialize)]
struct Members<'a> {
    ids: Vec<&'a str>,
    hash: HashMap<&'a str, Option<&'a RawValue>>,
    count: usize,
}

#[derive(Serialize)]
struct MemberData<'a> {
    user_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_info: Option<Option<&'a RawValue>>,
}

impl Roster {
    /// The `subscription_succeeded` frame for the current members.
    fn list(&mut self, channel: &str) -> Frame {
        if let Some(list) = &self.list {
            return list.clone();
        }
        let mut members = Members {
            ids: Vec::with_capacity(self.members.len()),
            hash: HashMap::with_capacity(self.members.len()),
            count: self.members.len(),
        };
        for (id, member) in &self.members {
            members.ids.push(id);
            members.hash.insert(id, member.info.as_deref());
        }
        let data = encode(&Snapshot { presence: members });
        let list = super::frame("pusher_internal:subscription_succeeded", channel, &data);
        self.list = Some(list.clone());
        list
    }
}

impl Presence {
    /// Adds connection `conn`, whose socket number is `socket`, to the
    /// presence channel `channel` (hub name `key`), and returns its
    /// `subscription_succeeded` frame: everyone on the channel, itself
    /// included. `subscribe` puts the connection's hub subscription in place;
    /// it runs under the channel's lock, after the member limit is checked.
    /// Other subscribers are told about a user new to the channel.
    ///
    /// A connection that is on the channel already keeps the user it joined
    /// as and is given the list again. On [`Refused::ListTooLarge`] the
    /// caller ends the hub subscription that `subscribe` made.
    pub(crate) fn join<E>(
        &self,
        hub: &Hub<Published>,
        (key, channel): (&str, &str),
        (conn, socket): (ConnId, u64),
        joining: Joining,
        limits: Limits,
        subscribe: impl FnOnce() -> Result<(), E>,
    ) -> Result<Frame, Refused<E>> {
        let joined = self.join_locked(
            hub,
            (key, channel),
            (conn, socket),
            joining,
            limits,
            subscribe,
        );
        if joined.is_err() {
            // A channel this call created must not stay behind empty.
            self.channels
                .remove_if(key, |_, roster| roster.connections.is_empty());
        }
        joined
    }

    fn join_locked<E>(
        &self,
        hub: &Hub<Published>,
        (key, channel): (&str, &str),
        (conn, socket): (ConnId, u64),
        joining: Joining,
        limits: Limits,
        subscribe: impl FnOnce() -> Result<(), E>,
    ) -> Result<Frame, Refused<E>> {
        let mut roster = self.channels.entry(key.into()).or_default();
        if roster.connections.contains_key(&conn) {
            return Ok(roster.list(channel));
        }
        let known = roster.members.contains_key(&joining.user_id);
        if !known && roster.members.len() >= limits.members {
            return Err(Refused::Full);
        }
        subscribe().map_err(Refused::Subscribe)?;

        if let Some(member) = roster.members.get_mut(&joining.user_id) {
            member.connections += 1;
        } else {
            let added = encode(&MemberData {
                user_id: &joining.user_id,
                user_info: Some(joining.info.as_deref()),
            });
            roster.members.insert(
                joining.user_id.clone(),
                Member {
                    info: joining.info,
                    connections: 1,
                },
            );
            roster.list = None;
            if roster.list(channel).len() > limits.list_bytes {
                roster.members.remove(&joining.user_id);
                roster.list = None;
                return Err(Refused::ListTooLarge);
            }
            // Everyone but the joining connection, which learns of itself
            // from the list it is given.
            hub.publish_transient(key, |_| Published {
                text: super::frame("pusher_internal:member_added", channel, &added),
                except: Some(socket),
            });
        }
        roster.connections.insert(conn, joining.user_id);
        Ok(roster.list(channel))
    }

    /// Takes connection `conn` off the presence channel `channel` (hub name
    /// `key`). When it was its user's last connection there, the remaining
    /// subscribers are told the user left.
    pub(crate) fn leave(&self, hub: &Hub<Published>, (key, channel): (&str, &str), conn: ConnId) {
        self.channels.remove_if_mut(key, |_, roster| {
            let Some(user_id) = roster.connections.remove(&conn) else {
                return false;
            };
            let gone = roster.members.get_mut(&user_id).is_none_or(|member| {
                member.connections -= 1;
                member.connections == 0
            });
            if gone {
                roster.members.remove(&user_id);
                roster.list = None;
                let removed = encode(&MemberData {
                    user_id: &user_id,
                    user_info: None,
                });
                hub.publish_transient(key, |_| Published {
                    text: super::frame("pusher_internal:member_removed", channel, &removed),
                    except: None,
                });
            }
            roster.connections.is_empty()
        });
    }

    /// The user connection `conn` joined the channel `key` as.
    pub(crate) fn user_of(&self, key: &str, conn: ConnId) -> Option<Box<str>> {
        self.channels
            .get(key)
            .and_then(|roster| roster.connections.get(&conn).cloned())
    }

    /// The ids of the users on the channel `key`.
    pub(crate) fn users(&self, key: &str) -> Vec<Box<str>> {
        self.channels
            .get(key)
            .map(|roster| roster.members.keys().cloned().collect())
            .unwrap_or_default()
    }
}

fn encode<T: Serialize>(data: &T) -> String {
    // Plain structs with string keys; serializing them cannot fail.
    serde_json::to_string(data).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{json, Value};
    use tickcast_core::{HubConfig, Subscription};
    use tokio::sync::Notify;

    use super::*;

    const KEY: &str = "#app#presence-room";
    const ROOM: (&str, &str) = (KEY, "presence-room");
    const ROOMY: Limits = Limits {
        members: 100,
        list_bytes: 1 << 20,
    };

    fn joining(user_id: &str) -> Joining {
        let data = format!(r#"{{"user_id":"{user_id}","user_info":{{"name":"{user_id}"}}}}"#);
        Joining::parse(&data).expect("valid channel_data")
    }

    /// The `data` of a frame, parsed.
    fn data_of(frame: &str) -> Value {
        let frame: Value = serde_json::from_str(frame).expect("JSON");
        serde_json::from_str(frame["data"].as_str().expect("data is a string"))
            .expect("data is JSON")
    }

    fn try_join(
        presence: &Presence,
        hub: &Hub<Published>,
        conn: ConnId,
        user_id: &str,
        limits: Limits,
    ) -> Result<Frame, Refused<()>> {
        presence.join(
            hub,
            ROOM,
            (conn, conn.get()),
            joining(user_id),
            limits,
            || Ok(()),
        )
    }

    /// Joins with plenty of room and returns the member list, parsed.
    fn join(presence: &Presence, hub: &Hub<Published>, conn: ConnId, user_id: &str) -> Value {
        let list = try_join(presence, hub, conn, user_id, ROOMY).expect("room for the member");
        data_of(&list)
    }

    /// The `data` of each frame a subscription has waiting, parsed.
    fn waiting(hub: &Hub<Published>, subscription: &mut Subscription<Published>) -> Vec<Value> {
        let mut out = Vec::new();
        hub.drain(subscription, 100, |published| {
            out.push(data_of(published.text.as_str()));
        })
        .expect("nothing lost");
        out
    }

    #[test]
    fn a_user_is_one_member_however_many_connections_it_has() {
        let hub = Hub::new(HubConfig::default());
        let presence = Presence::default();
        let wake = Arc::new(Notify::new());
        let (mut watcher, _) = hub
            .subscribe(KEY, hub.next_conn_id(), &wake)
            .expect("subscribed");
        let (first, second) = (hub.next_conn_id(), hub.next_conn_id());

        let list = join(&presence, &hub, first, "7");
        assert_eq!(list["presence"]["count"], 1);
        assert_eq!(list["presence"]["ids"], json!(["7"]));
        assert_eq!(list["presence"]["hash"]["7"], json!({"name": "7"}));
        assert_eq!(
            waiting(&hub, &mut watcher),
            [json!({"user_id": "7", "user_info": {"name": "7"}})]
        );

        // The same user again: no news for anyone, and still one member.
        assert_eq!(join(&presence, &hub, second, "7")["presence"]["count"], 1);
        assert!(waiting(&hub, &mut watcher).is_empty());

        presence.leave(&hub, ROOM, first);
        assert!(
            waiting(&hub, &mut watcher).is_empty(),
            "still on one connection"
        );
        assert_eq!(presence.users(KEY), vec![Box::from("7")]);

        presence.leave(&hub, ROOM, second);
        assert_eq!(waiting(&hub, &mut watcher), [json!({"user_id": "7"})]);
        assert!(
            presence.channels.is_empty(),
            "an empty channel is forgotten"
        );
    }

    #[test]
    fn joining_twice_on_one_connection_changes_nothing() {
        let hub = Hub::new(HubConfig::default());
        let presence = Presence::default();
        let conn = hub.next_conn_id();
        join(&presence, &hub, conn, "7");
        // Another user id on the same connection is ignored, and the hub
        // subscription is not made again.
        let again = presence.join(&hub, ROOM, (conn, 1), joining("8"), ROOMY, || {
            Err("subscribed again")
        });
        let list = data_of(&again.expect("the list again"));
        assert_eq!(list["presence"]["ids"], json!(["7"]));
        assert_eq!(presence.user_of(KEY, conn).as_deref(), Some("7"));

        presence.leave(&hub, ROOM, conn);
        assert!(presence.users(KEY).is_empty());
    }

    #[test]
    fn a_full_channel_takes_known_users_but_no_new_ones() {
        let hub = Hub::new(HubConfig::default());
        let presence = Presence::default();
        let limits = Limits {
            members: 2,
            ..ROOMY
        };
        let join = |user_id: &str| try_join(&presence, &hub, hub.next_conn_id(), user_id, limits);
        assert!(join("1").is_ok() && join("2").is_ok());

        assert!(matches!(join("3"), Err(Refused::Full)));
        assert!(join("1").is_ok(), "a user already there");
        assert_eq!(presence.users(KEY).len(), 2);
    }

    #[test]
    fn a_member_list_larger_than_its_frame_may_be_is_refused_and_nobody_is_told() {
        let hub = Hub::new(HubConfig::default());
        let presence = Presence::default();
        let wake = Arc::new(Notify::new());
        let (mut watcher, _) = hub
            .subscribe(KEY, hub.next_conn_id(), &wake)
            .expect("subscribed");
        let one = try_join(&presence, &hub, hub.next_conn_id(), "1", ROOMY).expect("joins");
        let limits = Limits {
            list_bytes: one.len() + 10,
            ..ROOMY
        };
        assert_eq!(waiting(&hub, &mut watcher).len(), 1);

        let refused = try_join(&presence, &hub, hub.next_conn_id(), "2", limits);
        assert!(matches!(refused, Err(Refused::ListTooLarge)));
        assert!(waiting(&hub, &mut watcher).is_empty());
        assert_eq!(presence.users(KEY), vec![Box::from("1")]);
    }

    #[test]
    fn a_refused_join_leaves_no_empty_channel_behind() {
        let hub = Hub::new(HubConfig::default());
        let presence = Presence::default();
        let refused = presence.join(
            &hub,
            ROOM,
            (hub.next_conn_id(), 1),
            joining("1"),
            ROOMY,
            || Err("hub refused"),
        );
        assert!(matches!(refused, Err(Refused::Subscribe("hub refused"))));
        assert!(presence.channels.is_empty());
    }

    #[test]
    fn channel_data_is_checked() {
        let numeric = Joining::parse(r#"{"user_id":42}"#).expect("an integer id");
        assert_eq!(&*numeric.user_id, "42");
        let bare = Joining::parse(r#"{"user_id":"7"}"#).expect("no user_info");
        assert!(bare.info.is_none());
        let wide = format!(r#"{{"user_id":"{}"}}"#, "é".repeat(128));
        assert!(Joining::parse(&wide).is_ok(), "characters, not bytes");

        let long_id = format!(r#"{{"user_id":"{}"}}"#, "x".repeat(129));
        let large_info = format!(r#"{{"user_id":"7","user_info":"{}"}}"#, "x".repeat(1100));
        for refused in [
            "not json",
            r#"{"user_info":{}}"#,
            r#"{"user_id":""}"#,
            r#"{"user_id":1.5}"#,
            r#"{"user_id":{"id":1}}"#,
            &long_id,
            &large_info,
        ] {
            assert!(Joining::parse(refused).is_err(), "{refused}");
        }
    }
}
