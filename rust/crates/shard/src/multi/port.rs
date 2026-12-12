use std::{collections::BTreeSet, time::Duration};

use rtdb_fold_persisted::row_deadlines::HandedReactionLanes;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}, timestamp::Timestamp};

use crate::owner::port::{Ask, Granted, OwnerPort};

/// A coordinator's ask for a cross-shard transaction's grant (SHARD-v2 §4 X1): a framed grant `(v, v + 1)`, `v` the
/// transaction's and `v + 1` its `Xact`'s, whose predicted participants home holds until each acknowledges.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XactAsk {
    pub shard: ShardId,
    pub epoch: u64,
    pub home_epoch: WriterEpoch,
    pub globals_through: Version,
    pub applied_through: Version,
    pub vector_seen: u64,
    /// The transaction's own ask; a transaction is always framed `(v, v + 1)`, whatever the ask says: no batch grant is
    /// framed.
    pub ask: Ask,
    /// The asks of the plain writes queued ahead of the transaction at the coordinator, which share its append (SHARD-v2
    /// §4 X4, R56): home grants them first, then `(v, v + 1)`, in one grant, so the versions are contiguous and nothing
    /// of another shard lies between them and `v`. The grants come back in order, the transaction's last. None may gate
    /// (`Ask::global` unset): a global record opens its own window.
    pub joined: Vec<Ask>,
    pub transaction: [u8; 32],
    /// The coordinator and predicted owners that write or fold.
    pub participants: BTreeSet<ShardId>,
    /// Owners that only answer a read at the predecessor.
    pub guards: BTreeSet<ShardId>,
    pub span: Option<rtdb_tx::transact::SpanGrant>,
    /// The erase by unit it carries (SHARD-v2 §5.1 K5): home holds every owner of its family's places and anchors, and writes its
    /// `ScopedGrant` durably before any hold or the grant reply. `None` for every other transaction.
    pub scoped: Option<ScopedAsk>,
}

/// What a scoped erase's grant asks of home besides its framed grant (SHARD-v2 §5.1 K5): the erase's scope, its family's
/// registered places (`Fam`, exact since its units were frozen) and its anchors' cells. Home grants it only once no `Place`
/// is pending and `participants` holds every owner of them at its placement map, and records them in its `ScopedGrant`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedAsk {
    pub scope: rtdb_format::log_record::shard::ScopedErase,
    pub places: BTreeSet<rtdb_value::id::Place>,
}

/// A follower's or feed's registration with home (SHARD-v2 §3): while one is live and some grant is unaccounted for,
/// home writes the backstop Mark. It is a lease: it expires `ttl` after the last call that named it, so a node that went
/// away or cannot reach home any more stops costing home appends, and renewing it is one small call that appends nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Registration {
    /// What a renewal names. A port or a home that does not hold it answers a new one.
    pub id: u64,
    pub ttl: Duration,
}

/// A pinned cut's lease on retention at home (SHARD-v2 ix-interface 2): the lease a reader holds for a shard it cannot pin in
/// memory, which a follower or a node other than the shard's seat is. It is keyed by `id`, renewed by naming it, and expires `ttl`
/// after the last call that named it, and never lives past the maximum from its first ([`READ_LEASE_MAX`](crate::multi::home::READ_LEASE_MAX)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadLeaseGrant {
    /// What a renewal and the release name.
    pub id: u64,
    /// How long the lease lives from the call that answered it.
    pub ttl: Duration,
}

/// The calls that coordinate multiple owners on the version line.
#[async_trait::async_trait]
pub trait CoordinationPort: OwnerPort {

    /// Whether `shard` is complete through `through` (V5): its stream holds a frame at or above `through`, or every
    /// version at or below `through` home granted it is in its stream or voided by an epoch fence, and no later grant
    /// can fall at or below `through`. The sequencer's side of completeness: one query.
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool>;

    /// Checks completeness with a durable head from the same owner stream the reader will use.
    async fn completeness_at_head(&self, shard: ShardId, through: Version, _durable: Version) -> Result<bool> {
        self.completeness(shard, through).await
    }

    /// Asks home for a durable Mark (SHARD-v2 §3, on demand) whose `w` is at or above `through`: every grant at or below
    /// `through` is then accounted for in home's log, which a reader that sees only logs proves a shard complete from
    /// (V5'). Returns the `w` of the newest durable Mark. A port that writes no Mark answers at once.
    async fn mark(&self, through: Version, _principal: Option<[u8; 32]>) -> Result<Version> { Ok(through) }

    /// Makes the deadline slots of the rows `moved` holds in the database this port appends to exactly `slots`, the
    /// giver's (SHARD-v2 R12, SHARD-v1 V8): the receiver's `Adopted` follows it, so a place's deadlines arrive with the
    /// place. Idempotent. A port whose frames lie in home's log, a shard of stage 1, holds those slots in the database
    /// the giver's frames lie in already, and takes none.
    async fn adopt_slots(&self, moved: &crate::MovedPlaces, slots: crate::DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> {
        let _ = (moved, slots);
        if !lanes.is_empty() {
            return Err(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "This port cannot carry keyed reaction lanes"));
        }
        Ok(())
    }

    /// Adds `expiries`, the automatic expiries of the rows `moved` holds in the giver's index, to the index of the database
    /// this port appends to (SHARD-v2 R69, R57 §1), beside the slots [`Self::adopt_slots`] carries: the receiver's sweep
    /// nominates them from here. Idempotent, and additive: the giver releases what it handed over once the receiver holds it,
    /// so a handoff repeated after that release still keeps what the first adopted. A port that appends to no database of
    /// its own holds no index, and takes none.
    async fn adopt_expiries(&self, moved: &crate::MovedPlaces, expiries: crate::HandedExpiries) -> Result<()> {
        let _ = (moved, expiries);
        Ok(())
    }

    /// Joins a giver's reaction enrollments into the custody root of the database this port appends to (SHARD-v2 R73), before
    /// the receiver's `Adopted`: every custody owner holds the enrollments and their stock. Idempotent. A port whose frames
    /// lie in home's log holds them in the giver's database already, and takes none.
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>) -> Result<()> {
        let _ = enrollments;
        Ok(())
    }

    /// The reaction enrollments the custody root of the database this port appends to holds now (SHARD-v2 R73,
    /// [`crate::HomeLog::reaction_enrollments`]): what a restore that rebuilds the custody a handoff moved joins into its receiver.
    /// A port whose frames lie in home's log holds none of its own.
    async fn reaction_enrollments(&self) -> Result<Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>> { Ok(Vec::new()) }

    /// Opens the logical partitions of every member of which the handoff moves cells.
    async fn moved_reaction_lanes(&self, _moved: &crate::MovedPlaces) -> Result<HandedReactionLanes> {
        Ok(HandedReactionLanes::default())
    }

    /// The deadline and reaction custody slots of the rows `moved` holds in the database this port appends to, now
    /// ([`crate::HomeLog::moved_slots`]): what a restore that rebuilds a handoff's custody carries from its giver (SHARD-v2 R73,
    /// R60 §4). A port whose frames lie in home's log holds none of its own.
    async fn moved_slots(&self, moved: &crate::MovedPlaces) -> Result<crate::DeadlineSlots> {
        let _ = moved;
        Ok(crate::DeadlineSlots::new())
    }

    /// What an exact restore of the reaction custody of the database this port appends to adopts at `cut` (SHARD-v2 R73 at
    /// N > 1, R60 §4, [`crate::HomeLog::reaction_restore_basis`]). A port whose frames lie in home's log holds its custody in
    /// home's database, which home's restore reads, and answers none.
    async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        let _ = cut;
        Ok(None)
    }

    /// Reconciles ordinary ROW deadlines before this owner applies a sharded restore.
    async fn restore_row_deadlines(&self, _restore: &crate::RowRestore<'_>) -> Result<()> { Ok(()) }

    /// Rewinds the reaction custody of the database this port appends to, to its exact checkpoint at `cut`
    /// ([`crate::HomeLog::restore_reactions`]). A port whose frames lie in home's log holds none of its own.
    async fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, shard: ShardId) -> Result<()> {
        let _ = (cut, cap, marker, shard);
        Ok(())
    }

    /// Registers a follower or a feed with home, or renews its registration `held` (SHARD-v2 §3): the expiring
    /// registration home's backstop Mark waits on. A reader that sees only logs on a node other than home's calls this
    /// before it waits on a Mark, and again every third of the answered `ttl`; [`Self::mark`] is its on-demand ask.
    /// Neither appends by itself: home coalesces every ask into the one Mark of its round. A port that writes no Mark
    /// holds no registration and answers one that never expires.
    async fn register(&self, held: Option<u64>) -> Result<Registration> {
        let _ = held;
        Ok(Registration { id: 0, ttl: Duration::MAX })
    }

    /// Takes a lease on retention at `at` for `shards` (SHARD-v2 ix-interface 2, A21, R107).
    /// Home refuses a lease below any selected owner's retained floor with [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED).
    /// While the lease lives, Home blocks a selected owner's trim past `at` and clamps a history floor raise to `at`.
    /// The reader of a shard it cannot pin in memory takes it before it waits for completeness, renews it
    /// every third of the answered `ttl` and releases it when the cut drops; it expires if the reader dies. A port that holds no
    /// lease refuses [`SHARD_UNSUPPORTED`](crate::SHARD_UNSUPPORTED), and a cut over a remote owner is then refused.
    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        let _ = (shards, at);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port holds no read lease"))
    }

    /// Renews the lease `id` ([`Self::take_read_lease`]), never past its maximum. A lease that lapsed, or that home does not hold,
    /// is refused [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED): the cut it held may be trimmed, and its reader must not read it.
    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> {
        let _ = id;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port holds no read lease"))
    }

    /// Ends the lease `id` at once; one home does not hold changes nothing.
    async fn release_read_lease(&self, id: u64) -> Result<()> {
        let _ = id;
        Ok(())
    }

    /// A cut of the one version line that home certifies under its current tenure (SHARD-v2 R49): every decision home acknowledged before
    /// this call lies at or below the version answered, whichever owner decided it. The answer is the newest version home granted when the
    /// call began, returned only after a durable Mark covering it was appended, an append only the current home tenure can make. Callers
    /// that arrive while a Mark is in flight share it when it covers their version: one round serves a batch ([`Home::certified_cut`]).
    /// A port that cannot reach home's tenure refuses [`SHARD_UNSUPPORTED`](crate::SHARD_UNSUPPORTED), and a read that needs the cut is then refused.
    async fn certify_cut(&self) -> Result<Version> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port certifies no cut"))
    }

    async fn grant_erase_xact(&self, _ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port holds no scoped-erase tickets"))
    }

    async fn ask_erase_turn(&self, _ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port holds no scoped-erase tickets"))
    }

    async fn await_erase_turn(&self, _ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port holds no scoped-erase tickets"))
    }

    async fn withdraw_erase_turn(&self, _ask: crate::AwaitEraseTurn) -> Result<()> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port holds no scoped-erase tickets"))
    }

    /// Grants a cross-shard transaction `(v, v + 1)` and opens it at `v` (SHARD-v2 §4 X1): home holds each predicted
    /// participant until it acknowledges. Refused [`SHARD_STALE`](crate::SHARD_STALE) when the coordinator's or a participant's epoch is
    /// not current. The grant waits while the coordinator is a participant of an open transaction, and on the V6 gate
    /// as any grant does.
    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> {
        let _ = ask;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port runs no cross-shard transaction"))
    }

    /// Waits until every participant acknowledged its hold of `v` (X1, X2), or refuses [`SHARD_STALE`](crate::SHARD_STALE) once the
    /// transaction is voided. The coordinator bounds the wait by `slot_window_max` (X8).
    async fn xact_ready(&self, v: Version) -> Result<()> {
        let _ = v;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port runs no cross-shard transaction"))
    }

    /// Waits for the definite end of the transaction at `v` (X7): its coordinator's `Xact`, or the installed end.
    async fn xact_end(&self, v: Version) -> Result<crate::XactEnd> {
        let _ = v;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This port runs no cross-shard transaction"))
    }
}
