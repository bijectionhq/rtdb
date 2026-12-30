//! How the writer's durable point tags constrain a parked head's proof.

use vstd::prelude::*;

verus! {

fn encoded_point_selects_only_its_root(checkpoint: Option<&[u8]>, rooted: bool, same_digest: bool) {
    let encoded = crate::fence_evidence_w29_step::point_bytes(checkpoint);
    assert(encoded@.len() > 0);
    assert((rooted && same_digest && encoded@[0] == 1) <==> checkpoint is Some && rooted && same_digest);
}

fn a_different_tag_cannot_substitute_for_a_checkpoint(
    rooted: bool, digest: &[u8], root: &[u8], supplied: &[u8], checkpoint: impl FnOnce() -> Vec<u8>,
)
    requires call_requires(checkpoint, ()),
{
    let accepted = crate::fence_evidence_w29_step::head_matches(rooted, digest, root, supplied, checkpoint);
    if accepted {
        assert(rooted && digest@ == root@);
        let ghost bytes = choose|bytes: Vec<u8>| #[trigger] call_ensures(checkpoint, (), bytes)
            && supplied@ == seq![1u8] + bytes@;
        assert(supplied@.len() > 0 && supplied@[0] == 1);
    }
}

}
