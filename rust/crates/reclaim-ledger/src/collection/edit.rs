//! The one decision that changes a root register.
//! Log records may already be gone below a covered root. An edit therefore
//! keeps a covered root at or beyond every cut covered before it, or it is
//! refused. Only [`RootRegister::edited`] makes an [`Edited`], and only an
//! [`Edited`] can be written.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use super::register::{CoveredRoot, RegisteredRoot, RootRegister};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::root_history::RootHistory;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::coverage::{self, RootHistory};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use crate::root_history::coverage;
#[cfg(verus_keep_ghost)]
use super::{
    boundary::{extended, newest_decides, reaches}, register::RegisteredEntry,
    winners::{self, carried, replayed},
};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::btree_set_inv};

/// Every way to change a register.
#[derive(Clone, Copy)]
pub(super) enum RootEdit<'a> {
    /// One opened writer's applied history, uploads and required positions.
    Writer {
        history: &'a RootHistory,
        newest: Option<RegisteredRoot>,
        staging: Option<RegisteredRoot>,
        required: &'a BTreeSet<u64>,
        /// `newest`, when no replayed control covers it. Only this register keeps its files.
        withheld: Option<RegisteredRoot>,
    },
    /// Withholds the files of a boundary root before its upload.
    Stage(RegisteredRoot),
    /// Covers a sealed boundary, after its own stage or from a parked head.
    Boundary { record: CoveredRoot, requires_stage: bool },
    /// Replaces the writer's obligations with one sealed head.
    Park(CoveredRoot),
    /// Any register, for fixtures.
    #[cfg(any(test, feature = "test-support"))]
    Install(&'a RootRegister),
}

pub(super) enum Refused {
    /// The register is at a later writer epoch.
    Fenced,
    /// No covered root would reach the newest covered cut.
    Regressed,
    /// The register released the root the writer opened from, and collection may have deleted some of its files.
    Released,
}

/// A register that an edit made, with the edit's answer.
pub(super) struct Edited {
    next: RootRegister,
    answer: Option<RegisteredRoot>,
}

/// The register covered no cut past `through` when it was read. A caller asks for this before the step it cannot take
/// back, and [`super::CollectionRecords::park_checkpoint`] takes it. A park that tries its seal again clones it.
///
/// It belongs to the writer epoch that asked. The next writer of the same database cannot use it: a park compares the epoch
/// before its seal, and `park_checkpoint` compares it again.
///
/// It is perishable. It holds until some writer covers a later cut, and the caller, which owns the head, covers none
/// between the two calls. A writer of a later epoch can. So it licenses no edit: [`RootRegister::edited`] decides again on
/// the register it changes, and answers a stale admission with [`Refused::Fenced`] or [`Refused::Regressed`]. A stale
/// admission costs a sealed head that is not registered, never a covered root.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ParkAdmission {
    database: u128,
    epoch: u64,
    through: u64,
}

/// A stored register of `epoch` held `root`, pending or published, when this was made: collection deletes no file of it.
///
/// Only a landed edit gives it, so a root object is put after its registration ([`super::CollectionRecords::stage_boundary`],
/// [`super::CollectionRecords::register_writer_roots`]). A later edit can let the root go, so the put asks the register again
/// once it has its claim.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct StagedRoot {
    database: u128,
    epoch: u64,
    root: RegisteredRoot,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> RootEdit<'a> {
    // What a caller holds already. A history keeps its winners in order,
    // and a boundary or a park offers a sealed record, which names a root
    // object at a usable cut.
    pub(super) open spec fn offered(self) -> bool {
        match self {
            RootEdit::Writer { history, required, .. } =>
                coverage::ordered(history.covered@) && btree_set_inv(required),
            RootEdit::Stage(_) => true,
            RootEdit::Boundary { record, .. } => record.well_formed() && record.evidence is Seal,
            RootEdit::Park(record) => record.well_formed() && record.evidence is Seal,
        }
    }

    // The covered entries an edit can add. The caller has their objects.
    pub(super) open spec fn brings(self, entry: RegisteredEntry) -> bool {
        match self {
            RootEdit::Writer { history, .. } => replayed(history.covered@, entry),
            RootEdit::Stage(_) => false,
            RootEdit::Boundary { record, .. } => record.observation() == entry,
            RootEdit::Park(record) => record.observation() == entry,
        }
    }

    // The two facts whose absence lets an edit be refused. A takeover needs
    // a replay that reaches the entries it drops. A park needs a seal that
    // reaches every covered root.
    pub(super) open spec fn regresses(self, prior: RootRegister, epoch: u64) -> bool {
        match self {
            RootEdit::Writer { history, .. } => !carried(prior.covered@, prior.epoch == epoch, history.covered@),
            RootEdit::Park(record) => prior.newer(record.root.0),
            _ => false,
        }
    }

    // Holding a root again brings back no file that collection deleted since
    // its release, also when a later root is published by now. Before any
    // writer's edit nothing was staged or released.
    pub(super) open spec fn released(self, prior: RootRegister) -> bool {
        self matches RootEdit::Writer { withheld: Some(root), .. } && prior.epoch != 0 && !prior.holding(root)
    }
}

impl Edited {
    pub(super) closed spec fn held(self) -> RootRegister { self.next }

    pub(super) closed spec fn replied(self) -> Option<RegisteredRoot> { self.answer }
}

impl ParkAdmission {
    pub closed spec fn at(self) -> (u128, u64, u64) { (self.database, self.epoch, self.through) }
}

impl StagedRoot {
    pub closed spec fn of(self) -> (u128, u64, RegisteredRoot) { (self.database, self.epoch, self.root) }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Edited {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.held()))]
    pub(super) fn register(&self) -> &RootRegister { &self.next }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.replied()))]
    pub(super) fn answer(&self) -> Option<RegisteredRoot> { self.answer }

    /// The evidence that this register holds `root`, for once it is stored.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.held().holding(root),
        out matches Some(staged) ==> staged.of() == (database, epoch, root),
    ))]
    pub(super) fn staged(&self, database: u128, epoch: u64, root: RegisteredRoot) -> Option<StagedRoot> {
        if self.next.holds(root) { Some(StagedRoot { database, epoch, root }) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StagedRoot {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of().0))]
    pub fn database(&self) -> u128 { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of().1))]
    pub fn epoch(&self) -> u64 { self.epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of().2))]
    pub fn root(&self) -> RegisteredRoot { self.root }
}

#[cfg(any(test, feature = "test-support"))]
impl StagedRoot {
    /// A test's stand-in for a registration.
    pub fn fixture(database: uuid::Uuid, epoch: u64, root: RegisteredRoot) -> Self {
        Self { database: database.as_u128(), epoch, root }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> RootEdit<'a> {
    /// The root whose upload this edit protects.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match *self {
            RootEdit::Writer { staging, .. } => staging,
            RootEdit::Stage(root) => Some(root),
            RootEdit::Boundary { .. } | RootEdit::Park(_) => None,
        },
    ))]
    pub(super) fn staging(&self) -> Option<RegisteredRoot> {
        match self {
            Self::Writer { staging, .. } => *staging,
            Self::Stage(root) => Some(*root),
            _ => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ParkAdmission {
    /// Whether the writer of `epoch` asked for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.at().1 == epoch)))]
    pub fn belongs_to(&self, epoch: u64) -> bool { self.epoch == epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.at() == (database, epoch, through))))]
    pub(super) fn names(&self, database: u128, epoch: u64, through: u64) -> bool {
        self.database == database && self.belongs_to(epoch) && self.through == through
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(admission) ==> {
            &&& admission.at() == (database, epoch, through)
            &&& self.epoch <= epoch && !self.newer(through)
        },
        out matches Err(Refused::Fenced) ==> self.epoch > epoch,
        out matches Err(Refused::Regressed) ==> self.epoch <= epoch && self.newer(through),
        !(out matches Err(Refused::Released)),
    ))]
    pub(super) fn admit_park(&self, database: u128, epoch: u64, through: u64) -> Result<ParkAdmission, Refused> {
        if !self.permits(epoch) { return Err(Refused::Fenced); }
        if !self.admits_park(through) { return Err(Refused::Regressed); }
        Ok(ParkAdmission { database, epoch, through })
    }

    /// Decides `edit` on the register observed for this write.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.consistent(), edit.offered(),
        ensures
            out matches Ok(edited) ==> {
                &&& edited.held().consistent()
                &&& edited.held().epoch == epoch || edited.held() == self
                &&& reaches(self.covered@, edited.held().covered@)
                &&& forall|i: int| 0 <= i < edited.held().covered@.len() ==>
                    self.covered@.contains(#[trigger] edited.held().covered@[i])
                        || edit.brings(edited.held().covered@[i])
                &&& !edit.released(self)
                &&& edit matches RootEdit::Park(record) ==> edited.replied() == Some(record.root)
            },
            out matches Err(Refused::Fenced) ==> self.epoch > epoch,
            out matches Err(Refused::Regressed) ==> self.epoch <= epoch && edit.regresses(self, epoch),
            out matches Err(Refused::Released) ==> self.epoch <= epoch && edit.released(self),
    ))]
    pub(super) fn edited(self, epoch: u64, edit: RootEdit<'_>) -> Result<Edited, Refused> {
        let mut next = self;
        #[cfg(verus_keep_ghost)]
        let prior = verus_exec_expr! { Ghost(next) };
        if !next.permits(epoch) { return Err(Refused::Fenced); }
        let held = next.newest_cut();
        let answer = match edit {
            RootEdit::Writer { history, newest, staging, required, withheld } => {
                if let Some(root) = withheld {
                    if next.epoch != 0 && !next.holds(root) { return Err(Refused::Released); }
                }
                let (taken, answer) = next.for_writer(epoch, history, newest, staging, required);
                #[cfg(verus_keep_ghost)]
                proof! {
                    winners::sourced(prior@.covered@, prior@.epoch == epoch, history.covered@,
                        winners::demands(required@, newest, staging), taken.covered@);
                }
                next = taken;
                answer
            }
            RootEdit::Stage(root) => {
                let answer = next.stage(epoch, root);
                #[cfg(verus_keep_ghost)]
                proof! { extended(prior@.covered@, next.covered@); }
                answer
            }
            RootEdit::Boundary { record, requires_stage } => {
                let answer = next.boundary(epoch, record, requires_stage);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if answer.is_some() { prior@.promotion_consistent(&next, epoch, record); }
                    extended(prior@.covered@, next.covered@);
                }
                answer
            }
            RootEdit::Park(record) => {
                next.park(epoch, record);
                Some(record.root)
            }
            #[cfg(any(test, feature = "test-support"))]
            RootEdit::Install(register) => {
                next = register.clone();
                None
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            newest_decides(prior@.covered@, held, next.covered@);
            assert forall|i: int| 0 <= i < next.covered@.len() implies
                prior@.covered@.contains(#[trigger] next.covered@[i]) || edit.brings(next.covered@[i]) by {
                if i < prior@.covered@.len() && next.covered@[i] == prior@.covered@[i] {
                    assert(prior@.covered@.contains(prior@.covered@[i]));
                }
            }
        }
        if !next.keeps_newest(held) { return Err(Refused::Regressed); }
        Ok(Edited { next, answer })
    }
}
