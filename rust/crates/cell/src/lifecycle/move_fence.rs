//! Evidence selected by the keeper head while a pool Move is in flight.

use bytes::Bytes;
use logkeeper_contract::{Head, Refusal};
use rtdb_log::{DatabaseLog, log_error, scoped_head::HeadObservation};
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::records::MoveAuthority;
use crate::standing::{Standing, SuspensionCut};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MoveFence {
    pub database: Db,
    pub source: Pool,
    pub destination: Pool,
    pub authority: MoveAuthority,
    pub predecessor: u64,
    pub cut: SuspensionCut,
    pub standing: Standing,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum MoveStep {
    Fenced,
    Adopted,
}

impl MoveFence {
    pub fn id(&self) -> Result<Uuid> {
        match &self.authority {
            MoveAuthority::Route(proof) => Ok(proof.destination),
            MoveAuthority::PreparedFork(receipt) => {
                let key = serde_json::to_vec(receipt).map_err(codec)?;
                let mut digest = Sha256::new();
                digest.update(b"rtdb/fork-move/v1\0");
                digest.update(self.database.0.as_bytes());
                digest.update(key);
                let bytes: [u8; 32] = digest.finalize().into();
                let (id, _) = bytes.split_first_chunk::<16>().expect("a SHA-256 digest has 32 bytes");
                Ok(Uuid::from_bytes(*id))
            }
        }
    }

    pub fn encode(&self) -> Result<Bytes> {
        serde_json::to_vec(self).map(Bytes::from).map_err(codec)
    }

    pub fn require_order(&self, source: &Pool, destination: &Pool, authority: &MoveAuthority) -> Result<()> {
        if &self.source == source && &self.destination == destination && &self.authority == authority {
            return Ok(());
        }
        Err(rtdb_log::moving(self.id()?))
    }

    pub async fn open(log: &DatabaseLog, observed: &HeadObservation) -> Result<Option<(Self, MoveStep)>> {
        let Some((id, bytes)) = log.move_control(&observed.head).await.map_err(log_error)? else { return Ok(None); };
        let fence: Self = serde_json::from_slice(&bytes).map_err(codec)?;
        let head = &observed.head;
        if fence.id()? != id || fence.database.0 != log.database() || fence.source == fence.destination
            || fence.predecessor.checked_add(1) != Some(fence.cut.head_version)
            || fence.cut.head_position != head.value.recorded().0
            || fence.cut.time_micros != observed.cut.time_micros
            || fence.cut.frame_digest != observed.cut.frame_digest
            || !matches!(&head.value, Head::Cold(_)) || fence.standing.is_ended()
        {
            return Err(log_error(Refusal::Corrupted));
        }
        let current = head.pool.name.as_str();
        let phase = if current == fence.source.as_str() && head.version.0 == fence.cut.head_version {
            MoveStep::Fenced
        } else if current == fence.destination.as_str() && fence.cut.head_version.checked_add(1) == Some(observed.last_seal.0) {
            MoveStep::Adopted
        } else {
            return Err(log_error(Refusal::Corrupted));
        };
        Ok(Some((fence, phase)))
    }
}

fn codec(error: serde_json::Error) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string())
}
