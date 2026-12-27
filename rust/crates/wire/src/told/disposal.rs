//! What the owner of a database states when it orders its end (`rtdb.disposal.v1.DropStatement`).
//!
//! RTDB cannot check the reason and destroys data on the statement, so one that lacks a part is no statement.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::needed::{exact, present, Refused};

/// A statement over a drop, with the two databases that it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Statement {
    pub dropped: [u8; 16],
    pub listed: [u8; 16],
    /// The restore that hides the head and over which this was stated, by the digest of its order.
    pub restore: Option<[u8; 32]>,
    pub coverage: Coverage,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Coverage {
    Family { statement: [u8; 32], fence_version: Option<u64> },
    TargetOnly,
    EndedBranch { parent: [u8; 16] },
}

/// The fields of `DropStatement` as they came or as they go. No coverage is `None`.
#[derive(Clone, Copy)]
pub struct StatementForm<'a> {
    pub dropped: &'a [u8],
    pub listed: &'a [u8],
    pub restore: Option<&'a [u8]>,
    pub coverage: Option<CoverageForm<'a>>,
}

#[derive(Clone, Copy)]
pub enum CoverageForm<'a> {
    Family { statement: &'a [u8], fence_version: Option<u64> },
    TargetOnly,
    EndedBranch { parent: &'a [u8] },
}

#[cfg(verus_keep_ghost)]
verus! {

impl StatementForm<'_> {
    pub open spec fn says(self, statement: Statement) -> bool {
        &&& self.dropped@.len() == 16
        &&& self.dropped@ == statement.dropped@
        &&& self.listed@.len() == 16
        &&& self.listed@ == statement.listed@
        &&& match self.restore {
            Some(restore) => statement.restore matches Some(named) && restore@ == named@ && restore@.len() == 32,
            None => statement.restore is None,
        }
        &&& self.coverage matches Some(form) && form.says(statement.coverage)
    }
}

impl CoverageForm<'_> {
    pub open spec fn says(self, coverage: Coverage) -> bool {
        match self {
            Self::Family { statement, fence_version } => {
                &&& coverage matches Coverage::Family { statement: digest, fence_version: fence }
                    && statement@ == digest@ && fence_version == fence
                &&& statement@.len() == 32
            },
            Self::TargetOnly => coverage is TargetOnly,
            Self::EndedBranch { parent } => {
                &&& coverage matches Coverage::EndedBranch { parent: named } && parent@ == named@
                &&& parent@.len() == 16
            },
        }
    }
}

/// A form says one coverage at most.
pub proof fn one_coverage(form: CoverageForm<'_>, one: Coverage, other: Coverage)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    match (one, other) {
        (Coverage::Family { statement: a, .. }, Coverage::Family { statement: b, .. }) => { assert(a =~= b); },
        (Coverage::EndedBranch { parent: a }, Coverage::EndedBranch { parent: b }) => { assert(a =~= b); },
        _ => {},
    }
}

/// A form says one statement at most.
pub proof fn one_statement(form: StatementForm<'_>, one: Statement, other: Statement)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    assert(one.dropped =~= other.dropped);
    assert(one.listed =~= other.listed);
    if form.restore is Some {
        assert(one.restore->0 =~= other.restore->0);
    }
    one_coverage(form.coverage->0, one.coverage, other.coverage);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*statement)))]
pub fn statement_form(statement: &Statement) -> StatementForm<'_> {
    let coverage = match &statement.coverage {
        Coverage::Family { statement, fence_version } =>
            CoverageForm::Family { statement: statement.as_slice(), fence_version: *fence_version },
        Coverage::TargetOnly => CoverageForm::TargetOnly,
        Coverage::EndedBranch { parent } => CoverageForm::EndedBranch { parent: parent.as_slice() },
    };
    let restore = match &statement.restore {
        Some(restore) => Some(restore.as_slice()),
        None => None,
    };
    StatementForm { dropped: statement.dropped.as_slice(), listed: statement.listed.as_slice(), restore, coverage: Some(coverage) }
}

/// The statement that a drop's order carries. Silence is none, and neither is one that says not what it covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(statement) ==> form.says(statement),
    out is Err ==> forall|statement: Statement| !#[trigger] form.says(statement),
))]
pub fn statement_of(form: StatementForm<'_>) -> Result<Statement, Refused> {
    let dropped = exact::<16>("statement.dropped_database_id", form.dropped)?;
    let listed = exact::<16>("statement.listed_database_id", form.listed)?;
    let restore = match form.restore {
        Some(restore) => Some(exact::<32>("statement.hidden_restore_id", restore)?),
        None => None,
    };
    let coverage = match present("statement.coverage", form.coverage)? {
        CoverageForm::Family { statement, fence_version } => Coverage::Family {
            statement: exact::<32>("statement.family.statement_digest", statement)?,
            fence_version,
        },
        CoverageForm::TargetOnly => Coverage::TargetOnly,
        CoverageForm::EndedBranch { parent } =>
            Coverage::EndedBranch { parent: exact::<16>("statement.ended_branch.parent_database_id", parent)? },
    };
    Ok(Statement { dropped, listed, restore, coverage })
}
