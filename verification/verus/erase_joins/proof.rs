#[path = "../../../rust/crates/erasure/src/passes/erasure/joins.rs"]
mod production;

use vstd::prelude::*;

verus! {

/// One root of a database: its position and whether it holds a row the erase covers.
struct Root {
    position: u64,
    covered: bool,
}

/// Over the two facts a recorded walk states, an accepted birth root holds nothing the erase covers.
fn an_accepted_birth_is_clean(
    Ghost(owned): Ghost<Set<Root>>, Ghost(proved): Ghost<Set<Root>>, Ghost(root): Ghost<Root>, newest: Option<u64>, held: bool, at: u64,
)
    requires
        owned.contains(root),
        root.position == at,
        held == proved.contains(root),
        forall|r: Root| #[trigger] proved.contains(r) ==> !r.covered,
        forall|r: Root| #[trigger] owned.contains(r) && (newest matches Some(newest) ==> newest < r.position) ==> !r.covered,
{
    if production::starts_clean(true, newest, held, at) {
        assert(!root.covered);
    }
}

fn an_unwalked_owner_proves_nothing(newest: Option<u64>, held: bool, at: u64) {
    let accepted = production::starts_clean(false, newest, held, at);
    assert(!accepted);
}

}

fn main() {}
