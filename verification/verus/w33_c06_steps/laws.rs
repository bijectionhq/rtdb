//! Composition laws for the roots of embedded images, the parts of an erase and the heads of a speculative decision.

use crate::{erasure_w33_step, images_step, speculation_w33_step};
use vstd::prelude::*;

verus! {

/// Two roots with the same plain text name the same log, tip, image and key.
proof fn a_root_has_one_reading(
    incarnation: Seq<u8>, sequence: Seq<u8>, version: Seq<u8>, ordinal: Seq<u8>, digest: Seq<u8>, key: Seq<u8>,
    incarnation2: Seq<u8>, sequence2: Seq<u8>, version2: Seq<u8>, ordinal2: Seq<u8>, digest2: Seq<u8>, key2: Seq<u8>,
)
    requires
        incarnation.len() == 16, sequence.len() == 8, version.len() == 8, ordinal.len() == 4, digest.len() == 32, key.len() == 32,
        incarnation2.len() == 16, sequence2.len() == 8, version2.len() == 8, ordinal2.len() == 4, digest2.len() == 32,
        key2.len() == 32,
        images_step::manifest(incarnation, sequence, version, ordinal, digest, key)
            == images_step::manifest(incarnation2, sequence2, version2, ordinal2, digest2, key2),
    ensures
        incarnation == incarnation2, sequence == sequence2, version == version2, ordinal == ordinal2, digest == digest2, key == key2,
{
    let one = images_step::manifest(incarnation, sequence, version, ordinal, digest, key);
    let other = images_step::manifest(incarnation2, sequence2, version2, ordinal2, digest2, key2);
    assert(incarnation =~= one.subrange(0, 16) && incarnation2 =~= other.subrange(0, 16));
    assert(sequence =~= one.subrange(16, 24) && sequence2 =~= other.subrange(16, 24));
    assert(version =~= one.subrange(24, 32) && version2 =~= other.subrange(24, 32));
    assert(ordinal =~= one.subrange(32, 36) && ordinal2 =~= other.subrange(32, 36));
    assert(digest =~= one.subrange(36, 68) && digest2 =~= other.subrange(36, 68));
    assert(key =~= one.subrange(68, 100) && key2 =~= other.subrange(68, 100));
}

/// A root that is written for a log is one that its reader takes.
proof fn a_written_root_is_read(
    incarnation: Seq<u8>, sequence: Seq<u8>, version: Seq<u8>, ordinal: Seq<u8>, digest: Seq<u8>, key: Seq<u8>,
)
    requires
        incarnation.len() == 16, sequence.len() == 8, version.len() == 8, ordinal.len() == 4, digest.len() == 32, key.len() == 32,
        images_step::marked(incarnation),
    ensures
        images_step::manifest(incarnation, sequence, version, ordinal, digest, key).len() == 100,
        images_step::marked(images_step::manifest(incarnation, sequence, version, ordinal, digest, key).subrange(0, 16)),
{
    let whole = images_step::manifest(incarnation, sequence, version, ordinal, digest, key);
    assert(incarnation =~= whole.subrange(0, 16));
}

/// A retirement that stopped after it removed some image had removed every root before.
proof fn no_image_goes_before_a_root<T>(roots: Seq<T>, images: Seq<T>, removed: int)
    requires roots.len() < removed <= roots.len() + images.len(),
    ensures (roots + images).take(removed).take(roots.len() as int) == roots,
{
    assert((roots + images).take(removed).take(roots.len() as int) =~= roots);
}

/// Of the names that a digest gives, none has another length.
proof fn a_short_name_is_the_birth(birth: bool, name: Seq<u8>)
    requires images_step::checkpoint_name(birth, name), name.len() < 64,
    ensures birth,
{
}

/// The entry of an end never makes a version cheaper, so counting it never names more versions than fit.
proof fn an_end_never_lowers_a_cost(version: u64, end: u64)
    ensures erasure_w33_step::version_cost(false, version, end) <= erasure_w33_step::version_cost(true, version, end),
{
}

/// A seed counts slices as the bound that it becomes, so the end of the seeding changes no charge.
proof fn a_seeded_bound_counts_as_a_standing_one(valid_time: bool)
    ensures
        erasure_w33_step::charged_by_slice(valid_time, false, true) == erasure_w33_step::charged_by_slice(valid_time, true, false),
{
}

/// More decisions since the snapshot never refuse what fewer admitted: their footprints judge it.
proof fn later_decisions_refuse_nothing_by_themselves(fewer: nat, more: nat, reads_predecessor: bool)
    requires fewer <= more, speculation_w33_step::history_carries(fewer, reads_predecessor, false),
    ensures speculation_w33_step::history_carries(more, reads_predecessor, false),
{
}

}
