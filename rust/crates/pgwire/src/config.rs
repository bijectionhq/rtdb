use std::collections::BTreeMap;
use std::time::Duration;

#[derive(Clone)]
pub struct ServerConfig {
    pub scratch_parent: std::path::PathBuf,
    /// Authenticated sessions served at once.
    pub maximum_connections: usize,
    /// Connections served beyond `maximum_connections`: those still starting up, waiting for a session, or bringing one
    /// CancelRequest. It is not zero, so that a query can be cancelled while every session is taken.
    pub pending_connections: usize,
    /// The whole of startup, including a person's device authorization.
    pub authentication_timeout: Duration,
    /// How long a startup or password message may take to arrive once the server waits for it.
    pub startup_message_timeout: Duration,
    /// How long an authenticated client waits for a session to end before it is refused.
    pub session_wait: Duration,
    pub drain_timeout: Duration,
    /// Maximum authenticated message body length, excluding the tag and four-byte length prefix.
    pub maximum_message_bytes: usize,
    pub maximum_copy_bytes: u64,
    pub parameters: BTreeMap<String, String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            scratch_parent: "/tmp".into(),
            maximum_connections: 42,
            pending_connections: 42,
            authentication_timeout: Duration::from_secs(60),
            startup_message_timeout: Duration::from_secs(10),
            session_wait: Duration::from_secs(5),
            drain_timeout: Duration::from_secs(5),
            maximum_message_bytes: 0x3fff_ffff,
            maximum_copy_bytes: 1024 * 1024 * 1024,
            parameters: BTreeMap::from([
                ("server_version".into(), "16".into()),
                ("server_encoding".into(), "UTF8".into()),
                ("client_encoding".into(), "UTF8".into()),
                ("search_path".into(), "public".into()),
                ("datestyle".into(), "ISO".into()),
                ("intervalstyle".into(), "ISO_8601".into()),
                ("timezone".into(), "UTC".into()),
                ("integer_datetimes".into(), "on".into()),
                ("standard_conforming_strings".into(), "on".into()),
            ]),
        }
    }
}
