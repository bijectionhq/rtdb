//! What a seated writer admits, and how a seat's grant narrows. `verification/verus/scope_verdict` mounts this file.
//!
//! A suspended writer commits nothing but erasure, whatever path the record takes: [`WriterAdmission::allows_commit`] is the
//! only answer, and every append asks it. A grant that was narrowed never allows what it refused before.

#![allow(unexpected_cfgs)]

use super::{Db, ScopeRef, SuspensionFence, scope_step::admits};
#[cfg(verus_keep_ghost)]
use super::scope_step::clears;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a seated writer admits under its standing grant.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriterAdmission {
    /// Writes and calls naming the current, unretired writer epoch.
    Serving { retired_through: u64 },
    /// No commit but an erase, and no call naming a writer epoch. `fence` is absent while the suspension is decided.
    Suspended { scope: ScopeRef, fence: Option<SuspensionFence>, retired_through: u64 },
}

/// Admission grant held by a seated writer for the lifetime of its seat (Pass C §3.4).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SeatGrant {
    /// Ordinary serving seat; `retired_through` is the highest writer epoch retired by any prior resume.
    Serving { retired_through: u64 },
    /// Erasure-only seat: admits only erases and no commits beyond erasure (used during the drain
    /// before `Suspending` and for transient erase-only seats while `Suspended`, Amendment 8).
    ErasureOnly {
        retired_through: u64,
        scope: Option<ScopeRef>,
        fence: Option<SuspensionFence>,
    },
}

/// Sealed narrowing mutator accepted by `SeatLifecycle::restrict` (T39a).
/// Every widening takes effect only at the next seat (reseal / `Reseat`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Narrowing {
    ToErasureOnly,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl WriterAdmission {
        /// The highest writer epoch that a resume retired.
        pub open spec fn retired(self) -> u64 {
            match self {
                Self::Serving { retired_through } => retired_through,
                Self::Suspended { retired_through, .. } => retired_through,
            }
        }
    }

    impl SeatGrant {
        pub open spec fn retired(self) -> u64 {
            match self {
                Self::Serving { retired_through } => retired_through,
                Self::ErasureOnly { retired_through, .. } => retired_through,
            }
        }

        /// The admission that this grant gives a writer at `epoch`.
        pub open spec fn admission(self, database_id: Db, writer_epoch: u64) -> WriterAdmission {
            match self {
                Self::Serving { retired_through } => WriterAdmission::Serving { retired_through },
                Self::ErasureOnly { retired_through, scope, fence } => WriterAdmission::Suspended {
                    scope: match scope { Some(scope) => scope, None => ScopeRef { database_id, writer_epoch } },
                    fence,
                    retired_through,
                },
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriterAdmission {
    /// An absent fence still names a suspended scope while the suspension is being decided.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            WriterAdmission::Serving { .. } => None,
            WriterAdmission::Suspended { scope, fence, .. } => Some((scope, fence)),
        },
    ))]
    pub(super) fn suspension_evidence(self) -> Option<(ScopeRef, Option<SuspensionFence>)> {
        match self {
            Self::Serving { .. } => None,
            Self::Suspended { scope, fence, .. } => Some((scope, fence)),
        }
    }

    /// Whether only erasure is admitted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Suspended)))]
    pub fn is_suspended(self) -> bool {
        match self {
            Self::Suspended { .. } => true,
            Self::Serving { .. } => false,
        }
    }

    /// Whether a writer may append a record. `erasure` says that the record commits nothing but erasure.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clears(self is Suspended, erasure)))]
    pub fn allows_commit(self, erasure: bool) -> bool { admits(self.is_suspended(), erasure) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.retired()))]
    pub fn retired_through(self) -> u64 {
        match self {
            Self::Serving { retired_through } => retired_through,
            Self::Suspended { retired_through, .. } => retired_through,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SeatGrant {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (SeatGrant::Serving { retired_through: 0 }),
    ))]
    pub(super) fn initial() -> Self {
        Self::Serving { retired_through: 0 }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|database_id: Db, writer_epoch: u64| #[trigger] out.admission(database_id, writer_epoch) == admission,
    ))]
    pub fn from_admission(admission: WriterAdmission) -> Self {
        match admission {
            WriterAdmission::Serving { retired_through } => Self::Serving { retired_through },
            WriterAdmission::Suspended { scope, fence, retired_through } => Self::ErasureOnly {
                retired_through,
                scope: Some(scope),
                fence,
            },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admission(database_id, writer_epoch)))]
    pub fn to_admission(self, database_id: Db, writer_epoch: u64) -> WriterAdmission {
        match self {
            Self::Serving { retired_through } => WriterAdmission::Serving { retired_through },
            Self::ErasureOnly { retired_through, scope, fence } => WriterAdmission::Suspended {
                scope: match scope {
                    Some(scope) => scope,
                    None => ScopeRef { database_id, writer_epoch },
                },
                fence,
                retired_through,
            },
        }
    }

    /// Applies the sealed [`Narrowing`] transition. A grant that is already as narrow stays as it is, with the scope and the
    /// fence that its refusals name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is ErasureOnly,
            out.retired() == self.retired(),
            self is ErasureOnly ==> out == self,
            self is Serving ==> out == (Self::ErasureOnly {
                retired_through: self.retired(), scope: None, fence: None,
            }),
    ))]
    pub fn narrow(self, narrowing: Narrowing) -> Self {
        match (self, narrowing) {
            (Self::ErasureOnly { retired_through, scope, fence }, Narrowing::ToErasureOnly) => {
                Self::ErasureOnly { retired_through, scope, fence }
            }
            (Self::Serving { retired_through }, Narrowing::ToErasureOnly) => Self::ErasureOnly {
                retired_through,
                scope: None,
                fence: None,
            },
        }
    }
}
