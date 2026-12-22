//! Whether an order may undo what a database committed after the cut that it names.
//!
//! An order from outside the cell names one suspension. It runs only while exactly that suspension stands, so no commit and
//! no legal hold lies between what its sender judged and what the restore undoes. An operator's order names the last commit
//! that the operator saw, for the same reason. The Verus area `restore_step` proves the rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One suspension: the epoch and the retry key it was ordered under, and the cut it fixed. An erase during the suspension
/// moves the head, and none of these.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Frozen<'a> {
    pub epoch: u64,
    pub retry_key: &'a [u8],
    pub position: u64,
    pub time_micros: Option<i64>,
}

/// What an order rests on.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Ground<'a> {
    /// No hold stood under this suspension.
    Suspension(Frozen<'a>),
    /// An operator of the cell answers for the holds of a database that serves, through the last commit that the operator saw.
    Operator { last_commit: u64 },
}

/// What the head says when the order runs.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Stand<'a> {
    Serving { last_commit: u64 },
    Suspended(Frozen<'a>),
    /// A suspension or a resume is under way, or the database has ended.
    Changing,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Refusal {
    OtherDatabase,
    OtherStanding,
    /// The last commit is not the one that the operator saw.
    OtherCommit,
}

/// An order that may run on the head it was judged with. Only [`admit_restore`] makes one, and every seal of a restore
/// needs it, so nothing is undone before the judgment.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub struct AdmittedRestore {
    database: u128,
    ends_suspension: bool,
    /// The last commit that an operator saw. A suspended database takes no commit.
    last_commit: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn same_suspension(a: Frozen, b: Frozen) -> bool {
    &&& a.epoch == b.epoch
    &&& a.retry_key@ == b.retry_key@
    &&& a.position == b.position
    &&& a.time_micros == b.time_micros
}

pub open spec fn holds_good(ground: Ground, stand: Stand) -> bool {
    match (ground, stand) {
        (Ground::Suspension(named), Stand::Suspended(standing)) => same_suspension(named, standing),
        (Ground::Operator { last_commit: seen }, Stand::Serving { last_commit }) => seen == last_commit,
        _ => false,
    }
}

impl AdmittedRestore {
    pub closed spec fn of(&self) -> u128 { self.database }

    pub closed spec fn ends(&self) -> bool { self.ends_suspension }

    pub closed spec fn through(&self) -> Option<u64> { self.last_commit }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AdmittedRestore {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of()))]
    pub fn database(&self) -> u128 { self.database }

    /// Whether the restore ends the suspension it was admitted under.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends()))]
    pub fn ends_suspension(&self) -> bool { self.ends_suspension }

    /// Whether the admission still covers the parked head that the restore is about to replace. An awake writer commits
    /// until its park, after the order was admitted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (database == self.of() && suspended == self.ends()
            && (self.through() matches Some(seen) ==> seen == last_commit)),
    ))]
    pub fn covers(&self, database: u128, suspended: bool, last_commit: u64) -> bool {
        let committed_since = match self.last_commit {
            Some(seen) => seen != last_commit,
            None => false,
        };
        database == self.database && suspended == self.ends_suspension && !committed_since
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= a@.len(), a@.len() == b@.len(),
            forall|i: int| 0 <= i < at ==> a@[i] == b@[i],
        decreases a@.len() - at,
    ))]
    while at < a.len() {
        if a[at] != b[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a == b)))]
fn same_time(a: Option<i64>, b: Option<i64>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_suspension(a, b)))]
fn same(a: Frozen<'_>, b: Frozen<'_>) -> bool {
    a.epoch == b.epoch && a.position == b.position && same_time(a.time_micros, b.time_micros)
        && same_bytes(a.retry_key, b.retry_key)
}

/// `restored` is the database that the order's hold decision names, and `database` the one whose head is `stand`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> restored == database && holds_good(ground, stand),
        out matches Ok(admitted) ==> admitted.of() == database && admitted.ends() == (ground is Suspension),
        out matches Ok(admitted) ==> admitted.through() == match ground {
            Ground::Operator { last_commit } => Some(last_commit),
            Ground::Suspension(_) => None,
        },
        out matches Err(refusal) ==> (refusal is OtherDatabase <==> restored != database),
))]
pub(super) fn admit_restore(
    restored: u128, database: u128, ground: Ground<'_>, stand: Stand<'_>,
) -> Result<AdmittedRestore, Refusal> {
    if restored != database {
        return Err(Refusal::OtherDatabase);
    }
    match (ground, stand) {
        (Ground::Suspension(named), Stand::Suspended(standing)) => {
            if same(named, standing) {
                Ok(AdmittedRestore { database, ends_suspension: true, last_commit: None })
            } else {
                Err(Refusal::OtherStanding)
            }
        }
        (Ground::Operator { last_commit: seen }, Stand::Serving { last_commit }) => {
            if seen == last_commit {
                Ok(AdmittedRestore { database, ends_suspension: false, last_commit: Some(seen) })
            } else {
                Err(Refusal::OtherCommit)
            }
        }
        _ => Err(Refusal::OtherStanding),
    }
}
