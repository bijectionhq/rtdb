//! Composition across accounting, disclosure, lookup, stack growth and key framing.

use crate::{change_page_step, fresh_step, metrics_step, page_key_step, pool_need_step, walk_step};
use vstd::prelude::*;

verus! {

proof fn payload_cannot_undo_a_saturated_charge(held: usize, image: usize, payload: Option<usize>)
    requires held + image >= usize::MAX,
    ensures change_page_step::finished(change_page_step::charged(held, image), payload) == usize::MAX,
{
}

proof fn no_payload_leaves_the_image_charge(held: usize, image: usize)
    ensures change_page_step::finished(change_page_step::charged(held, image), None)
        == change_page_step::charged(held, image),
{
}

proof fn repeated_redaction_is_stable<W>(need: Option<pool_need_step::Fields<W>>)
    ensures pool_need_step::visible(pool_need_step::visible(need)) == pool_need_step::visible(need),
{
}

proof fn decoded_needs_lose_only_the_database<W, E>(fields: pool_need_step::Fields<W>)
    ensures pool_need_step::visible(pool_need_step::accepted::<pool_need_step::Fields<W>, E>(Ok(fields)))
        == Some((fields.0, None, fields.2, fields.3)),
{
}

proof fn a_present_slot_reuses_exactly_the_upgrade<T>(upgrade: Option<T>)
    ensures fresh_step::shared(fresh_step::found(Some(upgrade))) == upgrade,
{
}

proof fn neither_miss_shares_a_round<T>()
    ensures fresh_step::shared(fresh_step::found::<T>(None))
        == fresh_step::shared(fresh_step::observed::<T>(None)),
{
}

proof fn the_segment_covers_eight_red_zones()
    ensures walk_step::budget(256, 2).1 == 8 * walk_step::budget(256, 2).0,
        walk_step::budget(256, 2).0 > 0,
{
}

proof fn coordinates_recover_both_numbers(object: u32, page: u32, parts: ([u8; 4], [u8; 4]))
    requires page_key_step::coordinates(object, page, parts),
    ensures
        object == ((parts.0[0] * 256 + parts.0[1]) * 256 + parts.0[2]) * 256 + parts.0[3],
        page == ((parts.1[0] * 256 + parts.1[1]) * 256 + parts.1[2]) * 256 + parts.1[3],
{
}

proof fn a_funded_snapshot_has_room_for_its_row_count(count: usize, names: usize)
    requires metrics_step::bounded(8192 + count * metrics_step::per_database(0) + names * 3) is Some,
    ensures metrics_step::bounded(metrics_step::capacity(count as int)) is Some,
{
    assert(metrics_step::per_database(0) == 3072);
    assert(metrics_step::capacity(count as int) <= 8192 + count * 3072 + names * 3);
}

proof fn extending_a_snapshot_never_reduces_the_charge(bytes: usize, name: usize, total: usize)
    requires metrics_step::bounded(bytes + metrics_step::per_database(name as int)) == Some(total),
    ensures total >= bytes + 3072,
{
}

}
