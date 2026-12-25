//! Whether a prepared statement binds the arguments of a call, and which budget its plan is made in.
//!
//! `verification/verus/statement_choices` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rebinds {
    /// The statement writes, so it has no query.
    NoQuery,
    /// The call gives another number of arguments than the statement has parameters.
    OtherCount,
    Binds,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NoQuery <==> writes,
    out is Binds <==> !writes && given == parameters,
))]
pub(super) fn rebinds(writes: bool, given: usize, parameters: usize) -> Rebinds {
    if writes {
        Rebinds::NoQuery
    } else if given != parameters {
        Rebinds::OtherCount
    } else {
        Rebinds::Binds
    }
}

/// Whether a plan that failed in the statement's own budget is made again in the query's, and then kept by nobody. It is only
/// for a budget that ran out, and only where the query has another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ran_out && !one_budget)))]
pub(super) fn plans_in_the_query(ran_out: bool, one_budget: bool) -> bool { ran_out && !one_budget }

#[cfg(test)]
#[test]
fn a_statement_binds_only_a_query_with_all_its_arguments() {
    assert_eq!(rebinds(true, 1, 1), Rebinds::NoQuery);
    assert_eq!(rebinds(false, 1, 2), Rebinds::OtherCount);
    assert_eq!(rebinds(false, 2, 2), Rebinds::Binds);
    assert!(plans_in_the_query(true, false));
    assert!(!plans_in_the_query(true, true) && !plans_in_the_query(false, false));
}
