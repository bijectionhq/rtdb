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

/// Both facts that [`an_accepted_birth_is_clean`] takes of a recorded walk hold of what [`production::collect`] returns.
/// The premises are facts about storage: an image that resolved the erase holds nothing it covers, and neither does a root
/// the owner publishes after the one the walk opened.
fn a_collected_walk_proves_clean_births(
    opened: production::OpenedRoot, listed: &[production::ListedRoot], Ghost(covered): Ghost<spec_fn((u64, [u8; 32])) -> bool>,
    Ghost(birth): Ghost<(u64, [u8; 32])>,
)
    requires
        opened.resolved ==> !covered((opened.at, opened.digest)),
        forall|i: int| 0 <= i < listed@.len() && (#[trigger] listed@[i]).resolved ==> !covered(production::named(listed@[i])),
        opened.resolved ==> forall|root: (u64, [u8; 32])| (opened.published ==> opened.at < root.0) ==> !#[trigger] covered(root),
{
    if let Some(walk) = production::collect(&opened, listed) {
        assert(walk.proven().contains(birth) ==> !covered(birth));
        assert((walk.newest_root() matches Some(newest) ==> newest < birth.0) ==> !covered(birth));
    }
}

fn an_unwalked_owner_proves_nothing(newest: Option<u64>, held: bool, at: u64) {
    let accepted = production::starts_clean(false, newest, held, at);
    assert(!accepted);
}

}

fn main() {}
