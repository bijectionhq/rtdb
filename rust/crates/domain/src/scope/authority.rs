//! What a caller that was admitted may learn of stored rows and what it may write.
//!
//! `verification/verus/read_authority` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Database read authority after admission. Table grants are checked before binding a request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ScopeFilter {
    Denied,
    Database,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition that the default is Denied.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ScopeFilter {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Denied))]
    fn default() -> Self { Self::Denied }
}

/// Whether the answer of a decision may tell its caller about stored rows, which the Read right grants on every table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowAnswers {
    Refused,
    Given,
}

/// Whether the decision may do more than erase, which the Write right grants.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowWrites {
    Refused,
    Given,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ProtectedRowUnreadable;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DecisionSupport {
    Written,
    Open,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowAccess {
    All,
    Hidden,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DecisionScope {
    rows: ScopeFilter,
    row_writes: RowWrites,
}

/// The scope of a statement that may use either kind of read.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StatementScope {
    Query(ScopeFilter),
    Decision(DecisionScope),
}

#[cfg(verus_keep_ghost)]
verus! {

impl ScopeFilter {
    pub open spec fn reads(self) -> bool { self is Database }
}

impl DecisionScope {
    pub closed spec fn reader(self) -> ScopeFilter { self.rows }

    pub closed spec fn writes(self) -> bool { self.row_writes is Given }
}

impl StatementScope {
    pub open spec fn reader(self) -> ScopeFilter {
        match self {
            StatementScope::Query(scope) => scope,
            StatementScope::Decision(decision) => decision.reader(),
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowAccess {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is All)))]
    pub fn is_allowed(self) -> bool {
        match self {
            Self::All => true,
            Self::Hidden => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ScopeFilter {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.reader() == self, out.writes()))]
    pub fn for_decision(self) -> DecisionScope {
        DecisionScope { rows: self, row_writes: RowWrites::Given }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is All) == self.reads()))]
    pub fn access(&self) -> RowAccess {
        match self {
            Self::Database => RowAccess::All,
            Self::Denied => RowAccess::Hidden,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StatementScope {
    /// The scope that a row of this statement is seen under.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.reader()))]
    fn scope(&self) -> &ScopeFilter {
        match self {
            Self::Query(scope) => scope,
            Self::Decision(decision) => decision.read_scope(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is All) == self.reader().reads()))]
    pub fn row_access(&self) -> RowAccess { self.scope().access() }

    /// A query leaves out what its caller may not read. A decision is refused instead, because a row that it leaves out
    /// would change what it decides.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Query && !self.reader().reads())))]
    pub fn filters_table(&self) -> bool {
        match self {
            Self::Query(scope) => !scope.access().is_allowed(),
            Self::Decision(_) => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.reader().reads()))]
    pub fn restricts_table(&self) -> bool { !self.row_access().is_allowed() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Ok) == (self is Query || self.reader().reads())))]
    pub fn admit_table(&self) -> Result<(), ProtectedRowUnreadable> {
        match self {
            Self::Query(_) => Ok(()),
            Self::Decision(decision) => decision.require_read(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (self is Query || self.reader().reads()),
        out matches Ok(seen) ==> seen == self.reader().reads(),
    ))]
    pub fn admits_winner(&self) -> Result<bool, ProtectedRowUnreadable> {
        match self.admit_table() {
            Ok(()) => Ok(self.row_access().is_allowed()),
            Err(unreadable) => Err(unreadable),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecisionScope {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.reader().reads(), out.writes()))]
    pub fn unrestricted() -> Self { ScopeFilter::Database.for_decision() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.reader()))]
    pub fn read_scope(&self) -> &ScopeFilter { &self.rows }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Given) == self.writes()))]
    pub fn row_writes(&self) -> RowWrites { self.row_writes }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.reader() == self.reader(),
        out.writes() == (admitted is Given),
    ))]
    pub fn with_row_writes(self, admitted: RowWrites) -> Self {
        Self { rows: self.rows, row_writes: admitted }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Given) == self.reader().reads()))]
    pub fn row_answers(&self) -> RowAnswers {
        match self.rows {
            ScopeFilter::Database => RowAnswers::Given,
            ScopeFilter::Denied => RowAnswers::Refused,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.reader().reads() == (admitted is Given),
        out.writes() == self.writes(),
    ))]
    pub fn with_row_answers(self, admitted: RowAnswers) -> Self {
        let rows = match admitted {
            RowAnswers::Given => ScopeFilter::Database,
            RowAnswers::Refused => ScopeFilter::Denied,
        };
        Self { rows, row_writes: self.row_writes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.writes()))]
    pub fn may_write(&self) -> bool {
        match self.row_writes {
            RowWrites::Given => true,
            RowWrites::Refused => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Ok) == self.reader().reads()))]
    pub fn require_read(&self) -> Result<(), ProtectedRowUnreadable> {
        if self.rows.access().is_allowed() { Ok(()) } else { Err(ProtectedRowUnreadable) }
    }

    /// A decision without the read right rests only on support that its own writes replace.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (self.reader().reads() || (support is Written && self.writes())),
    ))]
    pub fn clear(&self, support: DecisionSupport) -> Result<(), ProtectedRowUnreadable> {
        match support {
            DecisionSupport::Written => if self.may_write() { Ok(()) } else { self.require_read() },
            DecisionSupport::Open => self.require_read(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.reader().reads() && self.writes())))]
    pub fn is_unrestricted(&self) -> bool { self.rows.access().is_allowed() && self.may_write() }
}
