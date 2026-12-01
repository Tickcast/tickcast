//! Command-line and environment configuration.

use std::net::SocketAddr;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use tickcast_core::{HubConfig, SlowConsumerPolicy};

/// Self-hosted realtime WebSocket fan-out gateway.
#[derive(Debug, Clone, Parser)]
#[command(name = "tickcast", version, about)]
pub struct Config {
    /// Address to listen on.
    #[arg(long, env = "TICKCAST_LISTEN", default_value = "0.0.0.0:8080")]
    pub listen: SocketAddr,

    /// HS256 secret used to verify client connection tokens.
    #[arg(long, env = "TICKCAST_JWT_SECRET", hide_env_values = true)]
    pub jwt_secret: Option<String>,

    /// Bearer key required by the HTTP publish API.
    #[arg(long, env = "TICKCAST_API_KEY", hide_env_values = true)]
    pub api_key: Option<String>,

    /// Development mode: start even if the JWT secret or API key is missing.
    /// Whatever is missing is left unauthenticated.
    #[arg(long, env = "TICKCAST_DEV")]
    pub dev: bool,

    /// Application id for Pusher-compatible clients. Setting it, the key and
    /// the secret turns on the Pusher protocol and HTTP API.
    #[arg(long, env = "TICKCAST_PUSHER_APP_ID")]
    pub pusher_app_id: Option<String>,

    /// Application key Pusher-compatible clients connect with. It is public.
    #[arg(long, env = "TICKCAST_PUSHER_APP_KEY")]
    pub pusher_app_key: Option<String>,

    /// Application secret that signs Pusher API requests and private
    /// channel subscriptions.
    #[arg(long, env = "TICKCAST_PUSHER_APP_SECRET", hide_env_values = true)]
    pub pusher_app_secret: Option<String>,

    /// Most Pusher clients connected at once. They need no token, so this
    /// keeps them from taking every place under --max-connections. 0 means
    /// no limit of their own.
    #[arg(long, env = "TICKCAST_PUSHER_MAX_CONNECTIONS", default_value_t = 0)]
    pub pusher_max_connections: u64,

    /// A Pusher subscription creates no new channel once the server holds
    /// this many channels of any kind. Kept below --max-channels, it leaves
    /// room for Tickcast's own channels whatever Pusher clients subscribe to.
    #[arg(long, env = "TICKCAST_PUSHER_MAX_CHANNELS", default_value_t = 500_000)]
    pub pusher_max_channels: usize,

    /// Most users on one presence channel. A user on several connections
    /// counts once. Pusher's limit is 100 as well.
    #[arg(
        long,
        env = "TICKCAST_PUSHER_MAX_PRESENCE_MEMBERS",
        default_value_t = 100
    )]
    pub pusher_max_presence_members: usize,

    /// Presence channels one connection may join per second; more are
    /// refused. Every join is announced to the channel's members, so without
    /// a limit a client joining and leaving in a loop floods them. 0 means
    /// no limit.
    #[arg(long, env = "TICKCAST_PUSHER_PRESENCE_JOIN_RATE", default_value_t = 10)]
    pub pusher_presence_join_rate: u32,

    /// Let Pusher clients send events (`client-...`) to the other subscribers
    /// of a private or presence channel they are subscribed to. Off, as on
    /// Pusher until an application turns it on.
    #[arg(long, env = "TICKCAST_PUSHER_CLIENT_EVENTS")]
    pub pusher_client_events: bool,

    /// Client events one connection may send per second; more are refused
    /// with error 4301. 0 means no limit. Pusher's limit is 10.
    #[arg(long, env = "TICKCAST_PUSHER_CLIENT_EVENT_RATE", default_value_t = 10)]
    pub pusher_client_event_rate: u32,

    /// URL that receives Pusher webhooks: POST requests signed with the
    /// application secret, as Pusher sends them. http:// or https://.
    #[arg(long, env = "TICKCAST_PUSHER_WEBHOOK_URL", hide_env_values = true)]
    pub pusher_webhook_url: Option<String>,

    /// Webhook events to send, comma-separated. By default every kind this
    /// server can send: all of them, or in a cluster all but
    /// channel_occupied and channel_vacated.
    #[arg(
        long,
        env = "TICKCAST_PUSHER_WEBHOOK_EVENTS",
        value_enum,
        value_delimiter = ','
    )]
    pub pusher_webhook_events: Vec<WebhookEvent>,

    /// Send up to 100 webhook events in one request, as Pusher's batch
    /// webhooks do. Off: one event per request.
    #[arg(long, env = "TICKCAST_PUSHER_WEBHOOK_BATCH")]
    pub pusher_webhook_batch: bool,

    /// Webhook events that may wait to be sent. Further ones are dropped and
    /// counted while the receiver is slow or down.
    #[arg(
        long,
        env = "TICKCAST_PUSHER_WEBHOOK_BACKLOG",
        default_value_t = 10_000
    )]
    pub pusher_webhook_backlog: usize,

    /// How long a channel stays empty, or a user away, before
    /// channel_vacated or member_removed is sent. Someone back within it
    /// causes no webhook at all. Pusher waits 3 seconds.
    #[arg(long, env = "TICKCAST_PUSHER_WEBHOOK_DELAY_MS", default_value_t = 3000)]
    pub pusher_webhook_delay_ms: u64,

    /// Redis URL to ingest messages from, for example redis://127.0.0.1:6379.
    #[arg(long, env = "TICKCAST_REDIS_URL", hide_env_values = true)]
    pub redis_url: Option<String>,

    /// Redis that this server shares its channels through with others. Every
    /// server given the same Redis and --cluster-prefix delivers every
    /// message, with the same sequence numbers, so clients can move between
    /// them. A message can be published to any of them.
    #[arg(long, env = "TICKCAST_CLUSTER_REDIS_URL", hide_env_values = true)]
    pub cluster_redis_url: Option<String>,

    /// Prefix of every Redis key and channel the cluster uses, so that
    /// several clusters can share one Redis.
    #[arg(
        long,
        env = "TICKCAST_CLUSTER_PREFIX",
        default_value = "tickcast:cluster:"
    )]
    pub cluster_prefix: String,

    /// Milliseconds between heartbeats on the cluster's bus. A bus silent
    /// for three of them is taken as a lost connection. Hidden: for tests.
    #[arg(
        long,
        env = "TICKCAST_CLUSTER_HEARTBEAT_MS",
        default_value_t = 2000,
        hide = true
    )]
    pub cluster_heartbeat_ms: u64,

    /// Pusher client events a server holds for the cluster's Redis at once;
    /// more are dropped, and counted, until Redis catches up.
    #[arg(
        long,
        env = "TICKCAST_CLUSTER_CLIENT_EVENT_BACKLOG",
        default_value_t = 10_000
    )]
    pub cluster_client_event_backlog: usize,

    /// Redis channels with this prefix are forwarded; the prefix is stripped.
    #[arg(long, env = "TICKCAST_REDIS_PREFIX", default_value = "tickcast:")]
    pub redis_prefix: String,

    /// Messages a channel keeps for subscribers that have not read them yet.
    /// A subscriber further behind than this has lost messages.
    #[arg(long, env = "TICKCAST_CHANNEL_BUFFER", default_value_t = 256)]
    pub channel_buffer: usize,

    /// Seconds a channel keeps a message for subscribers that have not read
    /// it yet, whatever the buffer's size.
    #[arg(long, env = "TICKCAST_CHANNEL_BUFFER_SECS", default_value_t = 10)]
    pub channel_buffer_secs: u64,

    /// Keep the message buffer of channels nobody is subscribed to, so that
    /// a client that was a channel's only subscriber can still get what it
    /// missed when it reconnects. It costs memory for every channel that is
    /// published to.
    #[arg(long, env = "TICKCAST_BUFFER_IDLE_CHANNELS")]
    pub buffer_idle_channels: bool,

    /// What happens to a subscriber that falls behind a channel.
    #[arg(long, env = "TICKCAST_SLOW_CONSUMER", value_enum, default_value_t = SlowConsumer::Drop)]
    pub slow_consumer: SlowConsumer,

    /// Seconds a connection may take to accept one batch of outbound frames.
    /// A client that stops reading is closed after this long.
    #[arg(long, env = "TICKCAST_WRITE_TIMEOUT_SECS", default_value_t = 10)]
    pub write_timeout_secs: u64,

    /// Do not keep the last message of each channel for new subscribers.
    #[arg(long, env = "TICKCAST_NO_RETAIN")]
    pub no_retain: bool,

    /// Seconds a channel's last message is kept after it was published.
    /// 0 keeps it until the next publish or a restart.
    #[arg(long, env = "TICKCAST_RETAIN_TTL_SECS", default_value_t = 86_400)]
    pub retain_ttl_secs: u64,

    /// Maximum open TCP connections, WebSocket and HTTP together. Further
    /// connections are closed as soon as they are accepted. 0 means no limit
    /// other than the process's file descriptors.
    #[arg(long, env = "TICKCAST_MAX_CONNECTIONS", default_value_t = 0)]
    pub max_connections: usize,

    /// Seconds an HTTP connection may take to send a complete request
    /// header. It also closes kept-alive connections that stay idle this long.
    #[arg(long, env = "TICKCAST_HTTP_HEADER_TIMEOUT_SECS", default_value_t = 30)]
    pub http_header_timeout_secs: u64,

    /// Maximum subscriptions per connection.
    #[arg(long, env = "TICKCAST_MAX_SUBSCRIPTIONS", default_value_t = 100)]
    pub max_subscriptions: usize,

    /// Maximum channels held in memory.
    #[arg(long, env = "TICKCAST_MAX_CHANNELS", default_value_t = 1_000_000)]
    pub max_channels: usize,

    /// Maximum size of a published payload, in bytes.
    #[arg(long, env = "TICKCAST_MAX_PAYLOAD_BYTES", default_value_t = 65_536)]
    pub max_payload_bytes: usize,

    /// Seconds between server pings. A connection that stays silent for two
    /// intervals is closed.
    #[arg(long, env = "TICKCAST_PING_INTERVAL_SECS", default_value_t = 25)]
    pub ping_interval_secs: u64,
}

/// Command-line spelling of [`SlowConsumerPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum SlowConsumer {
    /// It misses the messages the channel no longer keeps.
    Drop,
    /// Its connection is closed.
    Disconnect,
    /// It gets only the newest message of the channel whenever several are
    /// waiting for it.
    Conflate,
}

/// A kind of Pusher webhook event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum WebhookEvent {
    /// A channel got its first subscriber.
    ChannelOccupied,
    /// A channel lost its last subscriber.
    ChannelVacated,
    /// A user joined a presence channel.
    MemberAdded,
    /// A user's last connection left a presence channel.
    MemberRemoved,
    /// A client sent a client event.
    ClientEvent,
    /// A client subscribed to a cache channel with no cached event.
    CacheMiss,
}

impl WebhookEvent {
    /// Every kind, in Pusher's order.
    pub(crate) const ALL: [Self; 6] = [
        Self::ChannelOccupied,
        Self::ChannelVacated,
        Self::MemberAdded,
        Self::MemberRemoved,
        Self::ClientEvent,
        Self::CacheMiss,
    ];

    /// Whether the kind needs every server's subscribers counted together,
    /// which a cluster does not do yet.
    fn is_occupancy(self) -> bool {
        matches!(self, Self::ChannelOccupied | Self::ChannelVacated)
    }
}

impl Config {
    /// The webhook events to send: those asked for, or every kind this
    /// server can send.
    pub(crate) fn webhook_events(&self) -> Vec<WebhookEvent> {
        if !self.pusher_webhook_events.is_empty() {
            return self.pusher_webhook_events.clone();
        }
        let clustered = self.cluster_redis_url.is_some();
        WebhookEvent::ALL
            .into_iter()
            .filter(|kind| !(clustered && kind.is_occupancy()))
            .collect()
    }

    /// Rejects configurations that would run without authentication by accident.
    pub fn validate(&self) -> anyhow::Result<()> {
        if !self.dev {
            anyhow::ensure!(
                self.jwt_secret.is_some(),
                "--jwt-secret (TICKCAST_JWT_SECRET) is required; pass --dev to allow anonymous clients"
            );
            anyhow::ensure!(
                self.api_key.is_some(),
                "--api-key (TICKCAST_API_KEY) is required; pass --dev to leave publishing open"
            );
        }
        // Every server would receive the same Redis message and number it on
        // its own; in a cluster, messages are published through the API.
        anyhow::ensure!(
            self.cluster_redis_url.is_none() || self.redis_url.is_none(),
            "--redis-url cannot be combined with --cluster-redis-url; in a cluster, publish through the HTTP API of any server"
        );
        anyhow::ensure!(
            self.cluster_redis_url.as_deref() != Some(""),
            "--cluster-redis-url must not be empty"
        );
        anyhow::ensure!(
            self.cluster_heartbeat_ms >= 50,
            "--cluster-heartbeat-ms must be at least 50"
        );
        // An empty secret would be accepted as a real one: tokens signed with
        // an empty key, or an empty bearer key, would then be valid.
        anyhow::ensure!(
            self.jwt_secret.as_deref() != Some(""),
            "--jwt-secret (TICKCAST_JWT_SECRET) must not be empty"
        );
        anyhow::ensure!(
            self.api_key.as_deref() != Some(""),
            "--api-key (TICKCAST_API_KEY) must not be empty"
        );
        let pusher = [
            &self.pusher_app_id,
            &self.pusher_app_key,
            &self.pusher_app_secret,
        ];
        anyhow::ensure!(
            pusher.iter().all(|setting| setting.is_some())
                || pusher.iter().all(|setting| setting.is_none()),
            "--pusher-app-id, --pusher-app-key and --pusher-app-secret go together"
        );
        anyhow::ensure!(
            pusher.iter().all(|setting| setting.as_deref() != Some("")),
            "the --pusher-app-* settings must not be empty"
        );
        anyhow::ensure!(
            self.pusher_max_presence_members > 0,
            "--pusher-max-presence-members must be at least 1"
        );
        anyhow::ensure!(
            self.channel_buffer > 0,
            "--channel-buffer must be at least 1"
        );
        anyhow::ensure!(
            self.channel_buffer_secs > 0,
            "--channel-buffer-secs must be at least 1"
        );
        anyhow::ensure!(
            self.http_header_timeout_secs > 0,
            "--http-header-timeout-secs must be at least 1"
        );
        anyhow::ensure!(
            self.write_timeout_secs > 0,
            "--write-timeout-secs must be at least 1"
        );
        anyhow::ensure!(
            self.ping_interval_secs > 0,
            "--ping-interval-secs must be at least 1"
        );
        self.validate_webhooks()
    }

    fn validate_webhooks(&self) -> anyhow::Result<()> {
        let Some(url) = self.pusher_webhook_url.as_deref() else {
            return Ok(());
        };
        anyhow::ensure!(
            self.pusher_app_id.is_some(),
            "--pusher-webhook-url needs the --pusher-app-* settings"
        );
        anyhow::ensure!(
            url.starts_with("http://") || url.starts_with("https://"),
            "--pusher-webhook-url must start with http:// or https://"
        );
        anyhow::ensure!(
            self.pusher_webhook_backlog > 0,
            "--pusher-webhook-backlog must be at least 1"
        );
        // Each server knows only its own subscribers; a channel empty on one
        // server may be full on another.
        anyhow::ensure!(
            self.cluster_redis_url.is_none()
                || !self
                    .pusher_webhook_events
                    .iter()
                    .any(|kind| kind.is_occupancy()),
            "channel_occupied and channel_vacated webhooks are not available in a cluster yet"
        );
        Ok(())
    }

    /// How long retained messages live; `None` if they never expire or
    /// retention is off.
    pub(crate) fn retain_ttl(&self) -> Option<Duration> {
        (!self.no_retain && self.retain_ttl_secs > 0)
            .then(|| Duration::from_secs(self.retain_ttl_secs))
    }

    /// How often the hub is tidied: often enough that neither an unread
    /// message nor an expired retained one outstays its limit by much.
    pub(crate) fn sweep_period(&self) -> Duration {
        let buffer = Duration::from_secs(self.channel_buffer_secs);
        let period = self.retain_ttl().map_or(buffer, |ttl| buffer.min(ttl / 2));
        period.clamp(Duration::from_secs(1), Duration::from_secs(60))
    }

    pub(crate) fn hub(&self) -> HubConfig {
        HubConfig {
            slow_consumer: match self.slow_consumer {
                SlowConsumer::Drop => SlowConsumerPolicy::Drop,
                SlowConsumer::Disconnect => SlowConsumerPolicy::Disconnect,
                SlowConsumer::Conflate => SlowConsumerPolicy::Conflate,
            },
            retain_last: !self.no_retain,
            retain_ttl: self.retain_ttl(),
            buffer_frames: self.channel_buffer,
            buffer_age: Duration::from_secs(self.channel_buffer_secs),
            buffer_unwatched: self.buffer_idle_channels,
            external_sequence: self.cluster_redis_url.is_some(),
            max_channels: self.max_channels,
        }
    }
}
