use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::row_deadlines::HandedReactionLanes;
use rtdb_value::{coord::Version, error::Result};

use crate::{Granted, Registration, ShardPort};
use super::UnpublishedGate;

#[async_trait::async_trait]
impl<P: ShardPort + ?Sized> ShardPort for UnpublishedGate<P> {

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }

    /// Forwarded, so the slots a handoff carries reach the database the port appends to (SHARD-v2 R12).
    async fn adopt_slots(&self, moved: &crate::MovedPlaces, slots: crate::DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> { self.port.adopt_slots(moved, slots, lanes).await }

    async fn adopt_expiries(&self, moved: &crate::MovedPlaces, expiries: crate::HandedExpiries) -> Result<()> {
        self.port.adopt_expiries(moved, expiries).await
    }

    /// Forwarded, so a handoff's enrollments, and a restore's reading and rewinding of the reaction custody, reach the database
    /// the port appends to (SHARD-v2 R73, R60 §4).
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>) -> Result<()> {
        self.port.adopt_reaction_enrollments(enrollments).await
    }

    async fn reaction_restore_basis(&self, cut: rtdb_value::coord::Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        self.port.reaction_restore_basis(cut).await
    }

    async fn restore_row_deadlines(&self, restore: &crate::RowRestore<'_>) -> Result<()> {
        self.port.restore_row_deadlines(restore).await
    }

    async fn restore_reactions(
        &self, cut: rtdb_value::coord::Version, cap: rtdb_value::timestamp::Timestamp, marker: rtdb_value::coord::Version, shard: ShardId,
    ) -> Result<()> {
        self.port.restore_reactions(cut, cap, marker, shard).await
    }

    /// Forwarded, so a coordinator behind the gate places a cursor's guard at the custody slot holding its firing (SHARD-v2 R73).
    async fn reaction_enrollments(&self) -> Result<Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>> { self.port.reaction_enrollments().await }

    async fn moved_reaction_lanes(&self, moved: &crate::MovedPlaces) -> Result<HandedReactionLanes> {
        self.port.moved_reaction_lanes(moved).await
    }

    async fn moved_slots(&self, moved: &crate::MovedPlaces) -> Result<crate::DeadlineSlots> { self.port.moved_slots(moved).await }

    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.port.mark(through, principal).await }

    async fn register(&self, held: Option<u64>) -> Result<Registration> { self.port.register(held).await }

    async fn take_read_lease(&self, shards: std::collections::BTreeSet<ShardId>, at: Version) -> Result<crate::ReadLeaseGrant> {
        self.port.take_read_lease(shards, at).await
    }

    async fn renew_read_lease(&self, id: u64) -> Result<crate::ReadLeaseGrant> { self.port.renew_read_lease(id).await }

    async fn release_read_lease(&self, id: u64) -> Result<()> { self.port.release_read_lease(id).await }

    async fn grant_erase_xact(&self, ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> { self.port.grant_erase_xact(ask).await }
    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> { self.port.ask_erase_turn(ask).await }
    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> { self.port.await_erase_turn(ask).await }
    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> { self.port.withdraw_erase_turn(ask).await }

    async fn grant_xact(&self, ask: crate::XactAsk) -> Result<Granted> { self.port.grant_xact(ask).await }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.port.xact_ready(v).await }

    async fn xact_end(&self, v: Version) -> Result<crate::XactEnd> { self.port.xact_end(v).await }
}
