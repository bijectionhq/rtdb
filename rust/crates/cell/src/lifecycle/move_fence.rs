//! Evidence selected by the keeper head while a pool Move is in flight.

use bytes::Bytes;
use logkeeper_contract::{Head, Refusal};
use rtdb_log::{DatabaseLog, log_error, scoped_head::HeadObservation};
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_cell_records::records::MoveAuthority;
use rtdb_cell_records::standing::{Standing, SuspensionCut};

use super::succession::{MoveStep, move_step};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MoveFence {
    pub database: Db,
    pub source: Pool,
    pub destination: Pool,
    pub authority: MoveAuthority,
    #[serde(rename = "predecessor")]
    pub predecessor_head_version: u64,
    pub cut: SuspensionCut,
    /// The name differs from the first version's, whose binary would drop the retired move of the standing it carries.
    #[serde(rename = "carried_standing")]
    pub standing: Standing,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_digest: Option<[u8; 32]>,
}

/// The keeper id of the one move of `database` that `authority` admits.
pub(crate) fn move_id(database: Db, authority: &MoveAuthority) -> Result<Uuid> {
    match authority {
        MoveAuthority::Route(proof) => Ok(proof.destination()),
        MoveAuthority::PreparedFork(receipt) => {
            let key = serde_json::to_vec(receipt).map_err(codec)?;
            let mut digest = Sha256::new();
            digest.update(b"rtdb/fork-move/v1\0");
            digest.update(database.0.as_bytes());
            digest.update(key);
            let bytes: [u8; 32] = digest.finalize().into();
            let (id, _) = bytes.split_first_chunk::<16>().expect("a SHA-256 digest has 32 bytes");
            Ok(Uuid::from_bytes(*id))
        }
    }
}

impl MoveFence {
    pub fn id(&self) -> Result<Uuid> { move_id(self.database, &self.authority) }

    pub fn encode(&self) -> Result<Bytes> {
        serde_json::to_vec(self).map(Bytes::from).map_err(codec)
    }

    pub fn require_order(&self, source: &Pool, destination: &Pool, authority: &MoveAuthority) -> Result<()> {
        if &self.source == source && &self.destination == destination && &self.authority == authority {
            return Ok(());
        }
        Err(rtdb_log::moving(self.id()?))
    }

    pub fn same_selection(&self, other: &Self) -> bool {
        self.database == other.database && self.source == other.source && self.destination == other.destination
            && self.authority == other.authority && self.predecessor_head_version == other.predecessor_head_version && self.cut == other.cut
    }

    pub fn selected_digest(&self, head: &logkeeper_contract::Versioned<Head>) -> Result<[u8; 32]> {
        self.original_digest.or_else(|| {
            rtdb_log::head_annex::HeadAnnex::decode(&head.annex)
                .and_then(|annex| annex.selected_control(rtdb_log::head_annex::ControlKind::Move))
                .map(|control| control.digest)
        }).ok_or_else(|| log_error(Refusal::Corrupted))
    }

    pub async fn open(log: &DatabaseLog, observed: &HeadObservation) -> Result<Option<(Self, MoveStep)>> {
        let Some((id, bytes)) = log.move_control(&observed.head).await.map_err(log_error)? else { return Ok(None); };
        let fence: Self = serde_json::from_slice(&bytes).map_err(codec)?;
        let head = &observed.head;
        if fence.id()? != id || fence.database.0 != log.database() || fence.source == fence.destination
            || fence.predecessor_head_version.checked_add(1) != Some(fence.cut.head_version)
            || fence.cut.head_position != head.value.recorded().0
            || fence.cut.time_micros != observed.cut.time_micros
            || fence.cut.frame_digest != observed.cut.frame_digest
            || !matches!(&head.value, Head::Cold(_)) || fence.standing.is_ended()
        {
            return Err(log_error(Refusal::Corrupted));
        }
        let current = head.pool.name.as_str();
        let phase = move_step(
            current == fence.source.as_str(), current == fence.destination.as_str(),
            head.version.0, observed.last_seal.0, fence.cut.head_version,
        ).ok_or_else(|| log_error(Refusal::Corrupted))?;
        if let Some(digest) = fence.original_digest {
            if phase != MoveStep::Adopted { return Err(log_error(Refusal::Corrupted)); }
            let registers = log.scoped_heads.as_ref().ok_or_else(|| log_error(Refusal::Corrupted))?;
            let (original_id, bytes) = registers.move_control_by_digest(&log.db, digest).await.map_err(log_error)?;
            let original: Self = serde_json::from_slice(&bytes).map_err(codec)?;
            if original_id != id || original.original_digest.is_some() || !original.same_selection(&fence) {
                return Err(log_error(Refusal::Corrupted));
            }
        }
        Ok(Some((fence, phase)))
    }
}

fn codec(error: serde_json::Error) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string())
}
