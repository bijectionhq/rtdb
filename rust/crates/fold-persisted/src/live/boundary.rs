//! A segment boundary freezes the latest completed transaction strictly above
//! the absorbed cut. The journal stores its version. Replay keeps its local key.

#![allow(unexpected_cfgs)]

use crate::sections::FlushCut;
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::position::TransactionKey;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum BoundaryError {
    BeforeLog,
    WrongVersion,
}

/// The published version comes from the same key that replay will restore.
pub struct Boundary(Option<TransactionKey>);

#[cfg(verus_keep_ghost)]
verus! {
    impl Boundary {
        pub closed spec fn frozen(&self) -> Option<TransactionKey> { self.0 }

        #[verifier::type_invariant]
        closed spec fn in_log(&self) -> bool {
            self.0 matches Some(key) ==> key.tx_id.0 >= 0
        }
    }
}

/// The two ends of the live batch interval. Applying a write changes the
/// completed end only. Publishing a cut changes the absorbed end only.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) struct BatchClock {
    flushed: Option<TransactionKey>,
    latest: Option<TransactionKey>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl BatchClock {
        pub closed spec fn marks(self) -> (Option<TransactionKey>, Option<TransactionKey>) {
            (self.flushed, self.latest)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.marks() == (flushed, flushed)))]
pub(super) fn opened(flushed: Option<TransactionKey>) -> BatchClock {
    BatchClock { flushed, latest: flushed }
}

impl BatchClock {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.marks().0))]
    pub(super) fn flushed(self) -> Option<TransactionKey> { self.flushed }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.marks().1))]
    pub(super) fn latest(self) -> Option<TransactionKey> { self.latest }

    /// Staging checked the order. The staged predecessor must still be
    /// the exact completed key, including its time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        if self.marks().1 == predecessor {
            out matches Some(next) && next.marks() == (self.marks().0, Some(key))
        } else {
            out == None
        },
    ))]
    pub(super) fn advance(self, predecessor: Option<TransactionKey>, key: TransactionKey) -> Option<Self> {
        let follows = match (self.latest, predecessor) {
            (None, None) => true,
            (Some(a), Some(b)) => a.tx_id.0 == b.tx_id.0 && a.system_time.0 == b.system_time.0,
            _ => false,
        };
        if !follows { return None; }
        Some(Self { flushed: self.flushed, latest: Some(key) })
    }

    /// A cut already absorbed needs no work, including at equality.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        if self.marks().0 matches Some(p) && p.tx_id.0 >= hi.tx_id.0 {
            out == None
        } else {
            out matches Some(next) && next.marks() == (Some(hi), self.marks().1)
        },
    ))]
    pub(super) fn absorb(self, hi: TransactionKey) -> Option<Self> {
        if matches!(self.flushed, Some(p) if p.tx_id.0 >= hi.tx_id.0) { return None; }
        Some(Self { flushed: Some(hi), latest: self.latest })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match self.marks().1 {
            None => out matches Ok(cut) && cut.frozen() == None,
            Some(key) =>
                if self.marks().0 matches Some(p) && p.tx_id.0 >= key.tx_id.0 {
                    out matches Ok(cut) && cut.frozen() == None
                } else if key.tx_id.0 < 0 {
                    out == Err(BoundaryError::BeforeLog)
                } else {
                    out matches Ok(cut) && cut.frozen() == Some(key)
                },
        },
    ))]
    pub(super) fn select(self) -> Result<Boundary, BoundaryError> {
        let Some(key) = self.latest else { return Ok(Boundary(None)) };
        if matches!(self.flushed, Some(p) if p.tx_id.0 >= key.tx_id.0) {
            return Ok(Boundary(None));
        }
        if key.version().is_none() {
            return Err(BoundaryError::BeforeLog);
        }
        Ok(Boundary(Some(key)))
    }
}

impl Boundary {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() { None => None, Some(key) => Some(Version(key.tx_id.0 as u64)) },
    ))]
    fn through_tx(&self) -> Option<Version> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        match self.0 {
            None => None,
            Some(key) => key.version(),
        }
    }

    /// Write the physical predecessor end and the logical frozen version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (FlushCut::Boundary {
            end,
            through_tx: match self.frozen() {
                None => None,
                Some(key) => Some(Version(key.tx_id.0 as u64)),
            },
        }),
    ))]
    pub fn section(&self, end: Lsn) -> FlushCut {
        let through_tx = self.through_tx();
        FlushCut::Boundary { end, through_tx }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() {
            None => if recorded == None { Ok(None) } else { Err(BoundaryError::WrongVersion) },
            Some(key) => if recorded == Some(Version(key.tx_id.0 as u64)) { Ok(Some(key)) } else { Err(BoundaryError::WrongVersion) },
        },
    ))]
    pub fn replay(self, recorded: Option<Version>) -> Result<Option<TransactionKey>, BoundaryError> {
        match (self.through_tx(), recorded) {
            (None, None) => Ok(None),
            (Some(local), Some(through)) if local.0 == through.0 => Ok(self.0),
            _ => Err(BoundaryError::WrongVersion),
        }
    }
}
