//! What holds for every due of one kind: whether it moves with its database, whether it stays when the database is
//! disposed, whether its token is part of what it asks for, and when an operator is told that it keeps failing.
//!
//! The Verus area `due_kind` proves what the queue, the move and the disposal rely on.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long a due of most kinds fails, from its first failure since its last success, before an operator is told, in
/// milliseconds.
pub const FAILING_AFTER: i64 = 3_600_000;

const DAY: i64 = 86_400_000;
const WEEK: u64 = 604_800_000;

/// Why a timer fires (SPEC r4 §5.5, and the storage lane's kinds).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum DueKind {
    /// `awake/<db>`: armed when the writer that holds an erase back stays silent, and by nothing else. A live writer brings its
    /// hold lease up to date, seated again where its process holds no seat. A writer that is gone is failed over.
    Awake,
    /// `unbound/<db>`: armed before a create. No name binds the head: end it.
    Unbound,
    /// `fork/<C>`: armed before a fork. Edge still pending, or no name binds `C`: end it.
    Fork,
    /// A unique storage admission. The marker stays until the preparer's writes are settled.
    ForkStaging,
    /// `fork_edge/<C>`: armed before a fork opens its edge, naming the parent. Close the edge and release its hold:
    /// by then `C` never bound, ended, or bound and only the edge's own close failed.
    ForkEdge,
    /// `late_birth/<db>`: armed before an attempt writes a birth record or birth root that no fork edge and no unbound
    /// timer covers. Take both back if the database was disposed meanwhile. Unlike `Unbound` it ends no database.
    LateBirth,
    /// `dispose/<db>`: armed before a drop; drives disposal by reachability.
    Dispose,
    /// An erasure's puncture deadline, `erase_by − L_key`. Armed before the erase is acknowledged.
    Erasure,
    /// Collection of retired files (GC by reachability).
    Collect,
    /// Compaction, missing sections, artefacts and router work for a writer.
    Maintenance,
    IndexExpiry,
    /// `pin_expiry/<db>`: a history pin's folded expiry. Reach the database's writer, waking it if parked, so that a
    /// fold past the expiry drops the pin and the next root and collection let its history go.
    PinExpiry,
    RegisterDisposal,
    RowDeadline,
    ReactionConversion,
    /// `row_expiry/<db>` wakes a parked database for its writer's expiry sweep, and seats a writer over one that died.
    RowExpiry,
    /// `held_copies/<db>`: armed before the record of every erase, and before the first held copy that goes ahead of one. Reach the
    /// database's writer, waking it if parked or suspended: it tells the descendants of an erase that landed, and removes every
    /// copy whose erase never closed. It is not done while a record that a writer sent can still land. A database that serves asks for it
    /// too while an erase owes the names of its rows there, and its writer then names them.
    HeldCopies,
    /// `after_erase/<issuer>.<follow-up>`: a follow-up an erase of the issuer owes, router retirement or kept-total
    /// confirmation, targeted at the owner that owes it, its payload in the body (SHARD-v2 R52, R53). Reach the owner's
    /// writer, waking a cold database, unless the owner's witness is recorded already.
    AfterErase,
    /// `scope_job/<issuer>.<job>`: a hold close owed by the issuer, or a scoped-erase job owed by an anchor owner.
    /// The payload is in the body; reach the writer no sooner than the instant it was armed for.
    ScopeJob,
    /// `restore/<db>`: armed before a restore hides the head. Finish the restore or take it back, whoever began it.
    Restore,
}

/// How long a due fails before an operator is told, and how much later again, in milliseconds. Without `every`, each later
/// failure tells.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Told {
    pub after: i64,
    pub every: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Several dues of this kind can stand for one database at once, and only the token after its id tells them apart.
pub open spec fn several_per_database(kind: DueKind) -> bool {
    kind is ForkStaging || kind is ForkEdge || kind is LateBirth || kind is RegisterDisposal || named_by_token(kind)
}

/// `DueMarker::from_index` reads the token of such a due and refuses one that is not of its form.
pub open spec fn named_by_token(kind: DueKind) -> bool {
    kind is RowDeadline || kind is ReactionConversion || kind is AfterErase || kind is ScopeJob || kind is IndexExpiry
}

/// The due was armed on this pool before a step of the life of a database, and asks what became of that step here.
pub open spec fn asks_about_a_step_here(kind: DueKind) -> bool {
    kind is Unbound || kind is Fork || kind is ForkStaging || kind is ForkEdge || kind is LateBirth || kind is Dispose
        || kind is RegisterDisposal || kind is Restore
}

/// The due takes away what other records still say of a disposed database, or what a late writer of it still stores.
pub open spec fn cleans_after_disposal(kind: DueKind) -> bool {
    kind is ForkStaging || kind is ForkEdge || kind is LateBirth || kind is RegisterDisposal
}

/// Another alert says that a due of this kind keeps failing.
pub open spec fn has_own_alert(kind: DueKind) -> bool {
    kind is Erasure || kind is AfterErase || kind is Restore
}

/// How often an operator is told of a due that has failed for `failing`: once at `after`, and once after each further
/// `every`.
pub open spec fn tellings(after: int, every: int, failing: int) -> int {
    if failing < after { 0 } else { 1 + (failing - after) / every }
}

impl Told {
    pub open spec fn wf(self) -> bool {
        &&& self.after >= 3_600_000
        &&& self.every matches Some(every) ==> every > 0
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DueKind {
    /// Database obligations follow the database. Pool-local admission, seat and cleanup work
    /// still refers to the source objects that its invitation was armed to check.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !asks_about_a_step_here(self)))]
    pub(crate) fn follows_database(self) -> bool {
        match self {
            Self::Awake | Self::Erasure | Self::Collect | Self::Maintenance | Self::PinExpiry
            | Self::RowDeadline | Self::ReactionConversion | Self::RowExpiry | Self::HeldCopies | Self::AfterErase | Self::ScopeJob | Self::IndexExpiry => true,
            Self::Unbound | Self::Fork | Self::ForkStaging
            | Self::ForkEdge | Self::LateBirth | Self::Dispose | Self::RegisterDisposal | Self::Restore => false,
        }
    }

    /// Whether a due of this kind stays when its database is disposed. It takes away what other records still say of the
    /// database, or what a late writer of it still stores.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cleans_after_disposal(self)))]
    pub fn outlives_disposal(self) -> bool {
        match self {
            Self::ForkStaging | Self::ForkEdge | Self::LateBirth | Self::RegisterDisposal => true,
            Self::Awake | Self::Unbound | Self::Fork | Self::Dispose | Self::Erasure | Self::Collect | Self::Maintenance | Self::IndexExpiry
            | Self::PinExpiry | Self::RowDeadline | Self::ReactionConversion | Self::RowExpiry | Self::HeldCopies | Self::AfterErase
            | Self::ScopeJob | Self::Restore => false,
        }
    }

    /// When an operator is told that a due of this kind keeps failing. `None` for a kind that has alerts of its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> has_own_alert(self),
            out matches Some(told) ==> told.wf() && told.after <= 86_400_000,
            // Only an unbound database can wait lawfully for longer than an operator should hear of it each time.
            out matches Some(told) ==> (told.every is Some <==> self is Unbound),
    ))]
    pub(crate) fn told(self) -> Option<Told> {
        match self {
            // An erase waits lawfully for days, for a reader, a hold, a fork or a recovery copy, and answers an error each
            // time. Its own incidents tell from one margin before its deadline on.
            Self::Erasure | Self::AfterErase => None,
            // Its alert also says that the database does not open.
            Self::Restore => None,
            // The successor of a refused loss waits until the head of the lost database moves on. That can be lawful, has no
            // bound, and can need a person.
            Self::Unbound => Some(Told { after: DAY, every: Some(WEEK) }),
            Self::Awake | Self::Fork | Self::ForkStaging | Self::ForkEdge | Self::LateBirth | Self::Dispose | Self::Collect
            | Self::Maintenance | Self::IndexExpiry | Self::PinExpiry | Self::RegisterDisposal
            | Self::RowDeadline | Self::ReactionConversion | Self::RowExpiry | Self::HeldCopies | Self::ScopeJob => Some(Told { after: FAILING_AFTER, every: None }),
        }
    }

    /// Whether one act of this kind does all that its database owes by then, whatever time the due was armed for. So one item
    /// answers every arm for now, and an act that names a later time leaves nothing owed before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> !several_per_database(self) && !asks_about_a_step_here(self)))]
    pub(crate) fn pays_all_owed(self) -> bool {
        match self {
            Self::Collect | Self::Maintenance => true,
            _ => false,
        }
    }

    /// For these invitations the subject's token is part of the obligation's identity.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures several_per_database(self) ==> out))]
    pub(crate) fn keeps_id_when_retimed(self) -> bool {
        match self {
            Self::ForkStaging | Self::ForkEdge | Self::LateBirth | Self::RegisterDisposal | Self::RowDeadline | Self::ReactionConversion
            | Self::AfterErase | Self::ScopeJob | Self::Maintenance | Self::IndexExpiry | Self::HeldCopies => true,
            _ => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Told {
    /// For a due that its database's pool does not take. No alert of its kind can tell then, since those come from its runs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.wf(), out.every is None))]
    pub(crate) fn not_handed_over() -> Self {
        Self { after: FAILING_AFTER, every: None }
    }

    /// Whether a failure tells that is settled `failing` after the first one. The attempt before it was settled `before`
    /// after the first one, and told what was to tell by then.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            self.every is None ==> out == (failing >= self.after),
            self.every matches Some(every) ==>
                (out <==> tellings(self.after as int, every as int, before as int) < tellings(self.after as int, every as int, failing as int)),
    ))]
    pub(crate) fn tells(self, before: i64, failing: i64) -> bool {
        if failing < self.after { return false; }
        match self.every {
            None => true,
            Some(every) => {
                let told = (failing - self.after) as u64 / every;
                before < self.after || (before - self.after) as u64 / every < told
            }
        }
    }
}
