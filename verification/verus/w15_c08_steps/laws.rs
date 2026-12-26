//! Laws that hold between the decisions of the five production callers.

use crate::{columnar_step, fields_step, followers_step, plaintext_cache_step, recorded_step};
use vstd::prelude::*;

verus! {

/// A process keeps a replica only while a reader could be served from it.
proof fn a_kept_replica_still_follows(current: bool, ended: bool)
    ensures followers_step::opened(current, ended) is Kept <==> current && followers_step::followed(Some(ended)),
{
}

/// A head and the replica that applied its end refuse the same reader.
proof fn a_live_head_has_a_following_replica(ended: bool, split: bool)
    ensures followers_step::standing(ended, split) is Live <==> followers_step::followed(Some(ended)),
{
}

/// Once the spilled files leave room, one more keeps the region within its limit.
proof fn a_cleared_region_holds_the_file(length: u64, limit: u64, retained: u64)
    requires length > 0, length <= plaintext_cache_step::left(limit, retained),
    ensures retained + length <= limit,
{
}

/// A lock covers no more than the pages that hold a byte of the mapping, so two sizes of whole pages are never both right.
proof fn a_mapping_has_one_extent(length: usize, page: int, first: int, second: int)
    requires
        page > 0,
        first % page == 0,
        second % page == 0,
        plaintext_cache_step::mapped(length) <= first < plaintext_cache_step::mapped(length) + page,
        plaintext_cache_step::mapped(length) <= second < plaintext_cache_step::mapped(length) + page,
    ensures first == second,
{
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(first, page);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(second, page);
    let (one, other) = (first / page, second / page);
    if one < other {
        assert(page * one + page <= page * other) by (nonlinear_arith)
            requires page > 0, one + 1 <= other;
    } else if other < one {
        assert(page * other + page <= page * one) by (nonlinear_arith)
            requires page > 0, other + 1 <= one;
    }
}

/// No reader gets anything of an entry whose lease ended, whatever it may have.
proof fn an_ended_lease_serves_nobody(admitted: bool)
    ensures plaintext_cache_step::held_as(false, admitted) is Ended,
{
}

/// Covering evidence cannot satisfy an exact ask, even if the caller accepts an absent covering seal.
fn disjoint_seal_kinds(form: fields_step::SealForm) {
    let exact = fields_step::seal_kind_admitted(true, form);
    let covering = fields_step::seal_kind_admitted(false, form);
    assert(!(exact && covering));
    assert(exact ==> form is Exact);
    assert(!covering <==> form is Exact);
    assert((!exact && !covering) <==> form == fields_step::SealForm::Exact(0));
}

/// An erased address is identified by table and receipt alone in either projection.
fn erased_disclosure(
    place: usize, id: usize, before: bool, ids_only: bool, of_table: bool,
    transition: Option<bool>, receipt: bool, event: bool,
) {
    let images = fields_step::images_asked(fields_step::Shown::ErasedAddress(place, id), before, ids_only);
    let allowed = fields_step::event_disclosed(of_table, transition, receipt, event, images);
    assert(allowed <==> (of_table && transition != Some(false) && receipt && event
        && place == 0 && id == 0 && !before));
}

/// No cut has two kinds of origin.
proof fn a_cut_has_one_origin(digest: usize, position: Option<u64>)
    ensures
        !(fields_step::anchors(fields_step::Origin::Record(digest), position)
            && fields_step::anchors(fields_step::Origin::Genesis, position)),
{
}

/// A name in the path of a feed never leaves its place in the path.
proof fn a_feed_name_is_one_component(name: Seq<u8>, i: int)
    requires fields_step::feed_named(name), 0 <= i < name.len(),
    ensures name[i] != 47, name[i] != 0,
{
    assert(fields_step::feed_byte(name[i]));
}

/// A record that keeps the primary arm and withholds none has no second arm.
proof fn a_whole_record_has_one_arm(primary: bool, withheld: bool)
    requires recorded_step::whole(primary, withheld),
    ensures !recorded_step::second(withheld, !primary),
{
}

/// Batches are counted one by one, and the sum is that of all of them.
proof fn batches_sum_in_turn(rows: usize, before: int, batch: usize, after: Option<usize>)
    requires columnar_step::summed(Some(rows), before), columnar_step::summed(after, rows + batch),
    ensures columnar_step::summed(after, before + batch),
{
}

}
