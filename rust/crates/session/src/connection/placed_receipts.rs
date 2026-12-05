use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::position::ReplicaPosition};
use rtdb_format::PlacedAttemptScope;


#[async_trait::async_trait]
pub trait ReplicaReadIndex: Send + Sync {
    fn deployment(&self) -> Option<uuid::Uuid> { None }
    fn requires_anchored_catalog(&self) -> bool { false }

    /// Bounds writes completed before the call on the replica log opened with this capability.
    async fn confirm(&self) -> Result<ReplicaPosition>;

    /// Keeps the protected source basis alive until the database applies it.
    async fn protect(&self, _applied: ReplicaPosition) -> Result<ProtectedReadIndex> {
        Ok(ProtectedReadIndex {
            offset: self.confirm().await?,
            wait: std::time::Duration::from_millis(20),
            retention: None,
            certified_read: None,
        })
    }
}

pub struct ProtectedReadIndex {
    pub offset: ReplicaPosition,
    pub wait: std::time::Duration,
    pub retention: Option<std::sync::Arc<dyn Send + Sync>>,
    pub certified_read: Option<std::sync::Arc<rtdb_observe::storage_trace::CertifiedRead>>,
}


pub enum AwaitAuthority {
    SourcePosition,
    Live {
        codec: Box<dyn PlacedReceiptCodec>,
        recovery: ClosedEpochRecovery,
        admits_direct_commits: bool,
    },
    Checkpoint {
        codec: Box<dyn PlacedReceiptCodec>,
        through: ReplicaPosition,
        root: [u8; 32],
    },
    Frozen,
}

impl AwaitAuthority {
    pub fn codec(&self) -> Option<&dyn PlacedReceiptCodec> {
        match self {
            Self::Live { codec, .. } | Self::Checkpoint { codec, .. } => Some(codec.as_ref()),
            _ => None,
        }
    }
}

pub enum ClosedEpochRecovery {
    Opened(ReplicaPosition),
    ReadIndex(Box<dyn ReplicaReadIndex>),
}

impl ClosedEpochRecovery {
    pub async fn confirm(&self) -> Result<ReplicaPosition> {
        match self {
            Self::Opened(position) => Ok(*position),
            Self::ReadIndex(index) => index.confirm().await,
        }
    }
}

pub trait PlacedReceiptCodec: Send + Sync {
    fn scope(&self) -> PlacedAttemptScope;
    fn seal(&self, value: &[u8]) -> Result<String>;
    fn open(&self, token: &str) -> Result<Vec<u8>>;
    fn seal_snapshot(&self, value: &[u8]) -> Result<String>;
    fn open_snapshot(&self, token: &str) -> Result<Vec<u8>>;
    fn seal_range(&self, value: &[u8]) -> Result<String> { self.seal(value) }
    fn open_range(&self, token: &str) -> Result<Vec<u8>> { self.open(token) }
}

pub fn invalid_token() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-await-token", "Await token does not belong to this database history and principal")
}
