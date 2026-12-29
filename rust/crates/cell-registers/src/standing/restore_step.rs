//! Whether an order may undo what a database committed after the cut that it names, or lift a suspension.
//!
//! An order from outside the cell names one suspension. It runs only while exactly that suspension stands, so no
//! commit lies between what its sender judged and what the restore undoes. An operator's order names the last commit
//! that the operator saw, for the same reason.
//!
//! An operator freezes a database to look at something, and Control freezes one for a fence rebuild. So a caller of a hosted
//! cell does not restore under their freeze. It does under the freeze of any hosted caller, because the service that freezes a
//! database need not be the one that restores it. A Drop has no such rule: a legal hold is the means to
//! stop a deletion, and a freeze is not.
//!
//! A Resume names the suspension by the epoch and the retry key of the order that began it. A caller of a hosted cell lifts
//! only one that its own order began.
//!
//! Once a Drop or a fence rebuild relies on a suspension ([`relies`]), no hosted caller ends it, so none can delay that act by
//! a Resume.
//!
//! A Resume that ended a suspension answers every later order to end the same one ([`resume_answers`]), and that order then
//! changes nothing. The Verus area `restore_step` proves all of these rules.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One suspension: the epoch and the retry key it was ordered under, and the cut it fixed. An erase during the suspension
/// moves the head, and none of these.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Frozen<'a> {
    pub epoch: u64,
    pub retry_key: &'a [u8],
    pub position: u64,
    pub time_micros: Option<i64>,
}

/// What an order rests on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ground<'a> {
    /// The suspension `named` stands, and `by` orders the restore that ends it.
    Suspension { named: Frozen<'a>, by: Party<'a> },
    /// An operator of the cell restores a database that serves, and names the last commit that the operator saw.
    Operator { last_commit: u64 },
}

/// What the head says when the order runs.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Stand<'a> {
    Serving { last_commit: u64 },
    Suspended { database: u128, standing: Frozen<'a>, began_by: Party<'a>, relied_on: bool },
    /// A suspension or a resume is under way, or the database has ended.
    Changing,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal {
    OtherDatabase,
    OtherStanding,
    /// The last commit is not the one that the operator saw.
    OtherCommit,
}

/// Why a restore was refused, as far as it says whether the same order can still run.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RestoreRefusal {
    /// The order is about another database.
    OtherDatabase,
    /// The target lies past the head.
    PastHead,
    /// The history holds no such cut, not any more, or not at the time that the order names.
    NoCut,
    /// Anything else. It can pass, or its cause is not known.
    Passing,
}

/// A suspension by the order that began it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Named<'a> {
    pub database: u128,
    pub epoch: u64,
    pub retry_key: &'a [u8],
}

/// Who began a suspension, or orders the act that ends it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Party<'a> {
    /// A caller of a hosted cell, by its lifecycle principal.
    Caller(&'a [u8]),
    /// The configured operator of the cell, or Control.
    Cell,
}

/// An order that finds a suspension or begins one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SuspensionOrder {
    /// A caller's freeze or an operator's. Nothing is decided about the database yet.
    Freeze,
    /// Control's freeze for a recorded fence rebuild.
    Rebuild,
    /// A Drop that was judged over the head and may end the database.
    Drop,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ResumeRefusal {
    /// The named epoch does not come back.
    Retired,
    /// The suspension that stands was begun by another order or by somebody else, or an act relies on it.
    OtherOrder,
}

/// An order that may run on the head it was judged with. Only [`admit_restore`] makes one, and every seal of a restore
/// needs it, so nothing is undone before the judgment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AdmittedRestore {
    database: u128,
    ends_suspension: bool,
    /// The last commit that an operator saw. A suspended database takes no commit.
    last_commit: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn same_suspension(a: Frozen, b: Frozen) -> bool {
    &&& a.epoch == b.epoch
    &&& a.retry_key@ == b.retry_key@
    &&& a.position == b.position
    &&& a.time_micros == b.time_micros
}

pub(crate) open spec fn holds_good(database: u128, ground: Ground, stand: Stand) -> bool {
    match (ground, stand) {
        (Ground::Suspension { named, by }, Stand::Suspended { database: held, standing, began_by, relied_on }) => {
            held == database && same_suspension(named, standing) && may_undo(by, began_by, relied_on)
        },
        (Ground::Operator { last_commit: seen }, Stand::Serving { last_commit }) => seen == last_commit,
        _ => false,
    }
}

pub(crate) open spec fn same_order(a: Named, b: Named) -> bool {
    &&& a.database == b.database
    &&& a.epoch == b.epoch
    &&& a.retry_key@ == b.retry_key@
}

// lean-link: control_words = RTDB.Cell.HostedSuspension.lifts
pub(crate) open spec fn lift_allowed(by_cell: bool, cell_freeze: bool, relied: bool, same_caller: bool) -> bool {
    by_cell || (!cell_freeze && !relied && same_caller)
}

// lean-link: control_words = RTDB.Cell.HostedSuspension.undoes
pub(crate) open spec fn undo_allowed(by_cell: bool, cell_freeze: bool, relied: bool) -> bool {
    by_cell || (!cell_freeze && !relied)
}

/// A hosted caller resumes only what its own order froze.
pub(crate) open spec fn may_lift(by: Party, began_by: Party, relied_on: bool) -> bool {
    match (by, began_by) {
        (Party::Cell, _) => true,
        (Party::Caller(asks), Party::Caller(began)) => asks@ == began@ && !relied_on,
        (Party::Caller(_), Party::Cell) => false,
    }
}

/// A hosted caller restores under the freeze of any hosted caller. The one that froze the database need
/// not be the one that restores it.
pub(crate) open spec fn may_undo(by: Party, began_by: Party, relied_on: bool) -> bool {
    by is Cell || (began_by is Caller && !relied_on)
}

/// Whether no later attempt of a refused order can run. A suspended database takes no commit, so its head never reaches a
/// target past it, and a cut that is gone stays gone. A serving database commits, so nothing is final there. An order that
/// keeps the undone head can have borne that fork, and it is not told as without effect.
pub open spec fn ends(under_suspension: bool, refusal: RestoreRefusal) -> bool {
    under_suspension && !(refusal is Passing)
}

/// Which orders rely on a suspension from then on.
pub open spec fn relied(order: SuspensionOrder) -> bool { order is Rebuild || order is Drop }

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

    /// Whether the admission is of `database` and its suspension, whatever was committed since.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (database == self.of() && suspended == self.ends())))]
    pub fn covers_scope(&self, database: u128, suspended: bool) -> bool {
        database == self.database && suspended == self.ends_suspension
    }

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == may_lift(by, began_by, relied_on),
    out == lift_allowed(by is Cell, began_by is Cell, relied_on, match (by, began_by) {
        (Party::Caller(asks), Party::Caller(began)) => asks@ == began@,
        _ => false,
    }),
))]
fn lifts(by: Party<'_>, began_by: Party<'_>, relied_on: bool) -> bool {
    match (by, began_by) {
        (Party::Cell, _) => true,
        (Party::Caller(asks), Party::Caller(began)) => !relied_on && same_bytes(asks, began),
        (Party::Caller(_), Party::Cell) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == may_undo(by, began_by, relied_on),
    out == undo_allowed(by is Cell, began_by is Cell, relied_on),
))]
fn undoes(by: Party<'_>, began_by: Party<'_>, relied_on: bool) -> bool {
    match (by, began_by) {
        (Party::Cell, _) => true,
        (Party::Caller(_), Party::Caller(_)) => !relied_on,
        (Party::Caller(_), Party::Cell) => false,
    }
}

/// Whether a refused restore is given up under its key, so that every repeat gets a final answer ([`ends`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends(under_suspension, refusal)))]
pub(crate) fn refused_for_good(under_suspension: bool, refusal: RestoreRefusal) -> bool {
    match refusal {
        RestoreRefusal::Passing => false,
        RestoreRefusal::OtherDatabase | RestoreRefusal::PastHead | RestoreRefusal::NoCut => {
            under_suspension
        }
    }
}

/// Whether `order` relies on the suspension that it was judged over, so that no hosted caller ends it any more.
///
/// A freeze is not enough. Its caller reads the legal holds next, and resumes the database if one stands. A Drop relies on it
/// once it was judged over the head and may end the database. One that is refused was never relied on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == relied(order)))]
pub(crate) fn relies(order: SuspensionOrder) -> bool {
    match order {
        SuspensionOrder::Freeze => false,
        SuspensionOrder::Rebuild => true,
        SuspensionOrder::Drop => true,
    }
}

/// `restored` is the database that the order's statement names, and `database` the one whose head is `stand`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> restored == database && holds_good(database, ground, stand),
        out matches Ok(admitted) ==> admitted.of() == database && admitted.ends() == (ground is Suspension),
        out matches Ok(admitted) ==> admitted.through() == match ground {
            Ground::Operator { last_commit } => Some(last_commit),
            Ground::Suspension { .. } => None,
        },
        out matches Err(refusal) ==> (refusal is OtherDatabase <==> restored != database),
        out == Err(Refusal::OtherCommit) <==> restored == database && match (ground, stand) {
            (Ground::Operator { last_commit: seen }, Stand::Serving { last_commit }) => seen != last_commit,
            _ => false,
        },
))]
pub(crate) fn admit_restore(
    restored: u128, database: u128, ground: Ground<'_>, stand: Stand<'_>,
) -> Result<AdmittedRestore, Refusal> {
    if restored != database {
        return Err(Refusal::OtherDatabase);
    }
    match (ground, stand) {
        (Ground::Suspension { named, by }, Stand::Suspended { database: held, standing, began_by, relied_on }) => {
            if held != database { return Err(Refusal::OtherStanding); }
            if same(named, standing) && undoes(by, began_by, relied_on) {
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

/// Whether `by` may lift the suspension `held`, which `began_by` began, with an order that names `named`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> same_order(named, held) && may_lift(by, began_by, relied_on),
        out matches Err(refusal) ==> (refusal is Retired <==> named.epoch <= retired_through),
))]
pub(crate) fn admit_resume(
    held: Named<'_>, began_by: Party<'_>, relied_on: bool, named: Named<'_>, by: Party<'_>, retired_through: u64,
) -> Result<(), ResumeRefusal> {
    if lifts(by, began_by, relied_on) && named.database == held.database && named.epoch == held.epoch
        && same_bytes(named.retry_key, held.retry_key)
    {
        return Ok(());
    }
    if named.epoch <= retired_through { Err(ResumeRefusal::Retired) } else { Err(ResumeRefusal::OtherOrder) }
}

/// Whether an order that names `named` and the cut `asked` is answered by the Resume that ended the suspension `held`, which
/// `began_by` began, at the cut `resumed`. That Resume may have been ordered under another key, so a caller whose key has
/// expired learns the outcome under a new one. What relied on the suspension ended with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_order(named, held) && may_lift(by, began_by, false) && asked.0 == resumed.0 && asked.1 == resumed.1),
))]
pub(crate) fn resume_answers(
    held: Named<'_>, began_by: Party<'_>, resumed: (u64, Option<i64>), named: Named<'_>, by: Party<'_>, asked: (u64, Option<i64>),
) -> bool {
    match admit_resume(held, began_by, false, named, by, 0) {
        Ok(()) => asked.0 == resumed.0 && same_time(asked.1, resumed.1),
        Err(_) => false,
    }
}

#[cfg(test)]
#[test]
fn a_copied_operator_admission_still_checks_the_parked_head() {
    let ground = Ground::Operator { last_commit: 7 };
    let stand = Stand::Serving { last_commit: 7 };
    let admitted = admit_restore(42, 42, ground, stand);
    let copied = admitted.as_ref().copied().unwrap();
    assert!(copied.covers(42, false, 7));
    assert!(!copied.covers(43, false, 7));
    assert!(!copied.covers(42, true, 7));
    assert!(!copied.covers(42, false, 8));
}
