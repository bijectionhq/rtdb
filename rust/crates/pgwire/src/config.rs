use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio_rustls::rustls;

pub struct ServerConfig<A> {
    pub address: SocketAddr,
    pub maximum_connections: usize,
    pub pending_connections: usize,
    pub authentication_timeout: Duration,
    pub drain_timeout: Duration,
    /// Maximum authenticated message body length, excluding the tag and four-byte length prefix.
    pub maximum_message_bytes: usize,
    pub maximum_copy_bytes: u64,
    pub read_only: bool,
    pub tls: Option<Arc<rustls::ServerConfig>>,
    pub require_tls: bool,
    pub parameters: BTreeMap<String, String>,
    /// Accepts a capability in the startup's `rtdb.capability` parameter in place of the configured authentication.
    pub capabilities: Option<Arc<dyn CapabilityVerifier<A>>>,
    pub gateway_session_state: bool,
}

/// The authenticated identity of an isolated checkpoint reader.
pub const CHECKPOINT_STAGE_PARAMETER: &str = "rtdb.checkpoint_stage";

/// A placed session can exchange its connection state with the gateway.
pub const GATEWAY_AWAIT_TOKEN_PARAMETER: &str = "rtdb.gateway_await_token";
pub const GATEWAY_REPLAY_VERSION: &str = "bounded-replay-v1";
pub const GATEWAY_SESSION_STATE_TAG: u8 = b'Y';
pub const GATEWAY_SETTINGS_KIND: u8 = 2;
pub const GATEWAY_SQL_PREPARE_KIND: u8 = 3;
pub const GATEWAY_NAMED_PARSE_KIND: u8 = 4;
pub const GATEWAY_KEY_KIND: u8 = 5;
pub const GATEWAY_KEY_CONFIRM_KIND: u8 = 6;
pub const GATEWAY_ANSWER_DEADLINE_KIND: u8 = 9;
pub const GATEWAY_SETTINGS_PARAMETER: &str = "rtdb.gateway_settings";

/// The parameter status a server reports at startup when the session's principal may be re-established from its name, by a capability.
pub const DELEGABLE_PARAMETER: &str = "rtdb.delegable";

/// What a verified capability grants: one principal's session on the database it names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedCapability { pub principal: String, pub read_only: bool }

/// Verifies capabilities minted by a party the server trusts to have authenticated their principal.
pub trait CapabilityVerifier<A>: Send + Sync {
    /// The grant `token` carries for `database`, refused unless it is genuine, unexpired and names `database`.
    fn verify(&self, token: &str, database: &str) -> rtdb_value::error::Result<VerifiedCapability>;
    fn require_installation(&self, _installation: &str, _database: &A) -> rtdb_value::error::Result<()> {
        Err(rtdb_value::error::Anomaly::incorrect("rtdb.pgwire/installation", "This listener cannot verify deployment installations"))
    }
}
impl<A> Clone for ServerConfig<A> {
    fn clone(&self) -> Self {
        Self {
            address: self.address,
            maximum_connections: self.maximum_connections,
            pending_connections: self.pending_connections,
            authentication_timeout: self.authentication_timeout,
            drain_timeout: self.drain_timeout,
            maximum_message_bytes: self.maximum_message_bytes,
            maximum_copy_bytes: self.maximum_copy_bytes,
            read_only: self.read_only,
            tls: self.tls.clone(),
            require_tls: self.require_tls,
            parameters: self.parameters.clone(),
            capabilities: self.capabilities.clone(),
            gateway_session_state: self.gateway_session_state,
        }
    }
}

impl<A> Default for ServerConfig<A> {
    fn default() -> Self {
        Self { address: (Ipv4Addr::LOCALHOST, 0).into(), maximum_connections: 42, pending_connections: 42,
            authentication_timeout: Duration::from_secs(60), drain_timeout: Duration::from_secs(5), maximum_message_bytes: 0x3fff_ffff, maximum_copy_bytes: 1024 * 1024 * 1024,
            read_only: false, tls: None, require_tls: false, capabilities: None, gateway_session_state: false,
            parameters: BTreeMap::from([("server_version".into(), "16".into()), ("server_encoding".into(), "UTF8".into()), ("client_encoding".into(), "UTF8".into()),
                ("search_path".into(), "public".into()), ("datestyle".into(), "ISO".into()), ("intervalstyle".into(), "ISO_8601".into()),
                ("timezone".into(), "UTC".into()), ("integer_datetimes".into(), "on".into()), ("standard_conforming_strings".into(), "on".into())]) }
    }
}
