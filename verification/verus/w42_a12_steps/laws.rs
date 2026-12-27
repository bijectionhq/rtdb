//! How the writer's durable point tags constrain a parked head's proof.

use vstd::prelude::*;

verus! {

proof fn encoded_point_selects_only_its_root(checkpoint: bool, rooted: bool, same_digest: bool)
    ensures candidate(rooted, same_digest, encoded_tag(checkpoint))
        <==> checkpoint && rooted && same_digest,
{
}

proof fn a_different_tag_cannot_substitute_for_a_checkpoint(tag: u8, rooted: bool, same_digest: bool)
    requires candidate(rooted, same_digest, tag),
    ensures tag != encoded_tag(false), tag == 1, rooted, same_digest,
{
}

}
