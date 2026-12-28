//! Evidence selected by the keeper head while a pool Move is in flight.

use bytes::Bytes;
use logkeeper_proto::{Head, Cause};
use rtdb_log::{DatabaseLog, log_error, scoped_head::HeadObservation};
use rtdb_store::register::{Db, Pool};
use rtdb_storage_encoding::counter::follows;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_cell_registers::records::MoveAuthority;
use rtdb_cell_registers::standing::{ParkedCut, Standing};

use super::succession::{MoveStep, move_step};

#[path = "move_fence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod move_fence_step;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MoveFence {
    pub database: Db,
    pub source: Pool,
    pub destination: Pool,
    pub authority: MoveAuthority,
    #[serde(rename = "predecessor")]
    pub predecessor_head_version: u64,
    pub cut: ParkedCut,
    /// The name differs from the first version's, whose binary would drop the retired move of the standing it carries.
    #[serde(rename = "carried_standing")]
    pub standing: Standing,
    /// The digest of the first control of this move, in a control that amends it. A move keeps the identity of its first one.
    /// The first control is only in the annex of the head that selected it, which the amended head replaced, so the digest
    /// stands on the head CAS that wrote it: the amending cell takes it from the control that the head before selected.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "rtdb_cell_registers::byte_text")]
    pub original_digest: Option<[u8; 32]>,
}

/// The keeper id of the one move of `database` that `authority` admits.
pub(crate) fn move_id(database: Db, authority: &MoveAuthority) -> Result<Uuid> {
    match authority {
        MoveAuthority::Route(proof) => Ok(proof.destination()),
    }
}

impl MoveFence {
    pub fn id(&self) -> Result<Uuid> { move_id(self.database, &self.authority) }

    pub fn encode(&self) -> Result<Bytes> {
        serde_json::to_vec(self).map(Bytes::from).map_err(codec)
    }

    pub fn require_order(&self, source: &Pool, destination: &Pool, authority: &MoveAuthority) -> Result<()> {
        if self.carries_out(source, destination, authority) { return Ok(()); }
        Err(rtdb_log::moving(self.id()?))
    }

    pub fn same_selection(&self, other: &Self) -> bool {
        move_fence_step::same_choice(
            self.carries_out(&other.source, &other.destination, &other.authority),
            self.database.0.as_u128(), other.database.0.as_u128(),
            self.predecessor_head_version, other.predecessor_head_version, self.cut == other.cut,
        )
    }

    fn carries_out(&self, source: &Pool, destination: &Pool, authority: &MoveAuthority) -> bool {
        move_fence_step::same_order(&self.source == source, &self.destination == destination, &self.authority == authority)
    }

    fn names(&self, id: Uuid, database: Uuid) -> Result<bool> {
        Ok(move_fence_step::names_move(
            self.id()?.as_u128(), id.as_u128(), self.database.0.as_u128(), database.as_u128(), self.source == self.destination,
        ))
    }

    /// Whether the fence was written over the head right before the observed one, at the end that both have.
    fn stands_on(&self, observed: &HeadObservation) -> bool {
        let value = &observed.head.value;
        follows(self.cut.head_version, self.predecessor_head_version)
            && move_fence_step::may_move(matches!(value, Head::Sealed { .. }), self.standing.is_ended())
            && move_fence_step::same_cut(
                self.cut.head_position, value.recorded().0, self.cut.time_micros, observed.cut.time_micros,
                self.cut.frame_digest == observed.cut.frame_digest,
            )
    }

    fn phase(&self, observed: &HeadObservation) -> Option<MoveStep> {
        let pool = rtdb_log::log_address::pool_id(&observed.head.owner).ok()?;
        let current = pool.name.as_str();
        move_step(
            current == self.source.as_str(), current == self.destination.as_str(),
            observed.head.version.0, observed.last_seal.0, self.cut.head_version,
        )
    }

    /// The digest of the first control of this move, which `head` selected.
    pub fn selected_digest(&self, head: &logkeeper_proto::Versioned<Head>) -> Result<[u8; 32]> {
        self.original_digest.or_else(|| {
            rtdb_log::head_annex::HeadAnnex::decode(&head.annex)?
                .selected_control(rtdb_log::head_annex::ControlKind::Move).map(rtdb_log::head_annex::Control::digest)
        }).ok_or_else(corrupted)
    }

    pub async fn open(log: &DatabaseLog, observed: &HeadObservation) -> Result<Option<(Self, MoveStep)>> {
        let Some((id, bytes)) = log.move_control(&observed.head).await.map_err(log_error)? else { return Ok(None); };
        let fence: Self = serde_json::from_slice(&bytes).map_err(codec)?;
        if !fence.names(id, log.database())? || !fence.stands_on(observed) { return Err(corrupted()); }
        let phase = fence.phase(observed).ok_or_else(corrupted)?;
        if !move_fence_step::may_amend(fence.original_digest.is_some(), phase == MoveStep::Adopted) { return Err(corrupted()); }
        Ok(Some((fence, phase)))
    }
}

fn corrupted() -> Anomaly { log_error(Cause::Corrupted) }

fn codec(error: serde_json::Error) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string())
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::standing::longest;
    use rtdb_log::head_annex::{CONTROL_ROOM, Control};

    use super::*;

}
