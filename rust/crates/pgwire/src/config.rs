use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use rtdb_net::NetAddress;
use std::sync::Arc;
use std::time::Duration;

/// Transport security mode of a PostgreSQL listener (N-4).
/// Reusable-secret authentication methods are only permitted on [`ListenerTransport::Tls`].
#[derive(Clone, Default)]
pub enum ListenerTransport {
    #[default]
    Plain,
    Tls(Arc<rustls::ServerConfig>),
}

impl ListenerTransport {
    pub fn tls(&self) -> Option<&Arc<rustls::ServerConfig>> {
        match self {
            Self::Plain => None,
            Self::Tls(config) => Some(config),
        }
    }

    pub fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }
}

#[derive(Clone)]
pub struct ServerConfig {
    pub address: NetAddress,
    pub maximum_connections: usize,
    pub pending_connections: usize,
    pub authentication_timeout: Duration,
    pub drain_timeout: Duration,
    /// Maximum authenticated message body length, excluding the tag and four-byte length prefix.
    pub maximum_message_bytes: usize,
    pub maximum_copy_bytes: u64,
    pub read_only: bool,
    pub transport: ListenerTransport,
    pub parameters: BTreeMap<String, String>,
    /// True only on mTLS-authenticated gateway listeners that speak `rtdb.gateway.v1` on the reserved tag.
    pub gateway_listener: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            address: NetAddress::Tcp((Ipv4Addr::LOCALHOST, 0).into()),
            maximum_connections: 42,
            pending_connections: 42,
            authentication_timeout: Duration::from_secs(60),
            drain_timeout: Duration::from_secs(5),
            maximum_message_bytes: 0x3fff_ffff,
            maximum_copy_bytes: 1024 * 1024 * 1024,
            read_only: false,
            transport: ListenerTransport::Plain,
            gateway_listener: false,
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
