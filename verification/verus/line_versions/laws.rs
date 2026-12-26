use crate::production::{alike, both, joined, means_one_commit, section_error, shared_through, starts_at};
use vstd::prelude::*;

verus! {

/// The commit that a line numbers `version`.
spec fn commit(line: spec_fn(u64) -> int, version: u64) -> int { line(version) }

/// Through `cuts` two lines number the commits of their common `ancestors` as those do.
spec fn reads(line: spec_fn(u64) -> int, ancestors: Seq<spec_fn(u64) -> int>, cuts: Seq<u64>) -> bool {
    forall|i: int, version: u64| 0 <= i < cuts.len() && version <= cuts[i]
        ==> commit(line, version) == #[trigger] commit(ancestors[i], version)
}

/// LAW: a number means one commit on two lines exactly where the step says so. So a section loses each entry of a version
/// that was found on another line, and none of a version that only has its number.
fn a_number_means_one_commit_exactly_where_the_lines_share_it(
    cuts: &[(u64, u64)], version: u64, Ghost(one): Ghost<spec_fn(u64) -> int>, Ghost(other): Ghost<spec_fn(u64) -> int>,
    Ghost(ancestors): Ghost<Seq<spec_fn(u64) -> int>>,
)
    requires
        ancestors.len() == cuts@.len(),
        reads(one, ancestors, cuts@.map_values(|cut: (u64, u64)| cut.0)),
        reads(other, ancestors, cuts@.map_values(|cut: (u64, u64)| cut.1)),
        // A commit is on two lines only as a commit of an ancestor that both read.
        commit(one, version) == commit(other, version) ==> joined(cuts@, cuts@.len() as int, version),
{
    let shared = shared_through(cuts);
    let out = means_one_commit(shared, version);
    proof {
        assert(alike(shared, version) <==> joined(cuts@, cuts@.len() as int, version));
        if out {
            let i = choose|i: int| 0 <= i < cuts@.len() && #[trigger] both(cuts@[i], version);
            let ones = cuts@.map_values(|cut: (u64, u64)| cut.0);
            let others = cuts@.map_values(|cut: (u64, u64)| cut.1);
            assert(version <= ones[i] && version <= others[i]);
            assert(commit(one, version) == commit(ancestors[i], version));
            assert(commit(other, version) == commit(ancestors[i], version));
        }
    }
    assert(out == (commit(one, version) == commit(other, version)));
}

/// LAW: a line shares every version with itself.
fn a_line_shares_all_of_itself(cuts: &[(u64, u64)], own: usize, version: u64)
    requires own < cuts@.len(), cuts@[own as int] == (u64::MAX, u64::MAX),
{
    let shared = shared_through(cuts);
    let out = means_one_commit(shared, version);
    proof {
        assert(both(cuts@[own as int], version));
        assert(alike(shared, version));
    }
    assert(out);
}

fn a_cap_excludes_only_a_later_slice(slice: Option<i64>, cap: i64) {
    let start = starts_at(slice);
    assert((cap < start) <==> (slice matches Some(from) && cap < from));
}

fn a_failed_read_requires_a_punctured_key(punctured: bool, error: u64) {
    let decision = section_error(punctured, error);
    assert((decision is Ok) <==> punctured);
    assert(!punctured ==> decision == Err(error));
}

}
