use crate::fork_catalog::{judge, sound, CatalogFacts, CutFacts};
use vstd::prelude::*;

verus! {

/// The successor of a lost fork child stands on the child's own root, whatever catalog that root named. It keeps the
/// child's exact cut only where neither a projected nor a shared catalog already holds it.
pub fn a_lost_child_leaves_a_sound_root(birth: CatalogFacts)
    requires sound(birth),
{
    let inherited = match birth.cut {
        CutFacts::Exact(point) => if birth.filtered.is_none() && birth.shared.is_none() { Some(point.position) } else { None },
        CutFacts::Loss { inherited, .. } => if birth.filtered.is_none() && birth.shared.is_none() { inherited } else { None },
        CutFacts::Head => None,
    };
    let successor = CatalogFacts { cut: CutFacts::Loss { of_parent: false, inherited }, ..birth };
    let judged = judge(successor);
    assert(judged is Ok);
}

}
