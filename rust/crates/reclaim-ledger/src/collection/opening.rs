//! What one opened writer proposes to the root register.

use std::collections::BTreeSet;

use rtdb_log::DurableRoot;
use rtdb_storage_encoding::counter::previous_or_first;
use rtdb_value::error::{Anomaly, Result};

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::btree_set_inv};
#[cfg(verus_keep_ghost)]
use crate::root_history::coverage::{ordered, present};

use super::{RegisteredRoot, winners::request};
use crate::root_history::{RootCheckpoint, RootHistory};

/// The roots one opened writer accounts for: the publications its applied prefix replayed, the newest root it opened
/// from or published, and the positions its floor and the installed root still need.
///
/// All of them are read at once from that writer's state and log, so a register edit and a root's checkpoint cannot
/// combine the inputs of two openings. Rival openings differ here, and the register orders them by epoch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct WriterRoots<'a> {
    pub(super) history: &'a RootHistory,
    pub(super) newest: Option<RegisteredRoot>,
    pub(super) staging: Option<RegisteredRoot>,
    pub(super) required: BTreeSet<u64>,
    head: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: writer_opening = RTDB.Reclaim.WriterOpening.required
pub(super) open spec fn opening_requires(log_floor: u64, installed: Option<u64>, position: u64) -> bool {
    (if log_floor == 0 { position == 0 } else { position + 1 == log_floor })
        || installed == Some(position)
}

impl<'a> WriterRoots<'a> {
    pub closed spec fn opened_state(
        self,
        history: &'a RootHistory,
        newest: Option<RegisteredRoot>,
        head: u64,
        log_floor: u64,
        installed: Option<&DurableRoot>,
    ) -> bool {
        &&& self.history == history
        &&& self.newest == newest
        &&& self.head == head
        &&& self.staging == None
        &&& btree_set_inv(&self.required)
        &&& forall|position: u64| #[trigger] self.required@.contains(position) <==>
            opening_requires(log_floor, match installed {
                Some(root) => Some(root.spec_cursor().spec_through().0),
                None => None,
            }, position)
        &&& self.required@ == {
            let floor = Set::<u64>::empty().insert(if log_floor > 0 { (log_floor - 1) as u64 } else { 0 });
            match installed {
                Some(root) => floor.insert(root.spec_cursor().spec_through().0),
                None => floor,
            }
        }
    }

    pub closed spec fn can_checkpoint(self) -> bool {
        self.history.can_checkpoint(&self.required)
    }

    pub closed spec fn freezes(self, through: u64, out: RootCheckpoint) -> bool {
        self.history.freezes(through, &self.required, out)
    }

    pub closed spec fn has_ordered_history(self) -> bool {
        ordered(self.history.covered@)
    }

    pub closed spec fn is_overtaken_by(self, winner: Option<RegisteredRoot>) -> bool {
        self.newest matches Some(root) && present(self.history.covered@, root) && winner != Some(root)
    }

    pub(super) closed spec fn withheld_root(self) -> Option<RegisteredRoot> {
        match self.newest {
            Some(root) => if present(self.history.covered@, root) { None } else { Some(root) },
            None => None,
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> WriterRoots<'a> {
    /// `head` ends the applied prefix that `history` and `newest` come from, and `log_floor` is its retained start. The log
    /// replays from `installed`, so its image has to stay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.opened_state(history, newest, head, log_floor, installed),
    ))]
    pub fn opened(
        history: &'a RootHistory, newest: Option<RegisteredRoot>, head: u64, log_floor: u64, installed: Option<&DurableRoot>,
    ) -> Self {
        let mut required = BTreeSet::new();
        request(&mut required, previous_or_first(log_floor));
        if let Some(root) = installed {
            request(&mut required, root.cursor().through().0);
        }
        Self { history, newest, staging: None, required, head }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.can_checkpoint(),
        ensures self.freezes(through, out),
    ))]
    pub fn checkpoint(&self, through: u64) -> RootCheckpoint {
        self.history.checkpoint(through, &self.required)
    }

    /// Whether `winner`, the register's answer, contradicts the root this opening saw covered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.has_ordered_history(),
        ensures out <==> self.is_overtaken_by(winner),
    ))]
    pub fn overtaken_by(&self, winner: Option<RegisteredRoot>) -> bool {
        self.history.overtaken(self.newest, winner)
    }

    /// The newest root while no publication of it is covered: one this writer opened from or published, and which only
    /// a register entry keeps from collection.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.has_ordered_history(),
        ensures out == self.withheld_root(),
    ))]
    pub(super) fn withheld(&self) -> Option<RegisteredRoot> {
        self.history.uncovered_root(self.newest)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl<'a> WriterRoots<'a> {
    /// Adds the root this writer is about to upload, which cannot lie past the prefix it was cut from.
    pub fn staging(self, root: RegisteredRoot) -> Result<Self> {
        let Some(root) = crate::root_history::coverage::stage_root(root, self.head) else {
            return Err(Anomaly::from_code(crate::errors::ROOT_REGISTRY,
                format!("A root at {} lies past the applied prefix, which ends at {}", root.0, self.head)));
        };
        Ok(Self { staging: Some(root), ..self })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(
        history: &'a RootHistory, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>, required: &BTreeSet<u64>,
    ) -> Self {
        Self { history, newest, staging, required: required.clone(), head: u64::MAX }
    }
}
