use crate::custody::{reader_takes, standing, still_published};
use crate::upload_claim::{Holder, named, proves, swaps_closed};
use vstd::prelude::*;

verus! {

/// Taking a claim implies that the same root cannot be discarded on its name alone.
fn a_custodian_blocks_name_release(owner: u128, reader: u128, birth: bool, pinned: bool, published: bool) {
    let transfer = reader_takes(birth, pinned, owner, reader, published);
    let status = standing(published && owner == reader, false, pinned, birth);
    assert(transfer ==> !(status is Unheld));
    assert(!birth && !pinned && transfer ==> owner == reader && (status is CheckPublication));
}

/// A live but provisional root prevents deletion and never releases an upload on its own.
fn a_provisional_reader_only_holds(owner: u128, reader: u128) {
    let transfer = reader_takes(false, false, owner, reader, false);
    let status = standing(false, true, false, false);
    assert(!transfer && (status is Hold));
}

/// A later epoch cannot discharge a missing name from the pass's older register.
fn a_new_epoch_requires_a_new_read(observed: u64, registered: u64, published: bool)
    requires observed > registered,
{
    let current = still_published(observed, registered, published);
    assert(!current);
}

/// Where no root is kept the bound is the last version there is. No claim of a writer reaches it, and a claim that names no
/// version of this history clears nothing at any bound.
fn a_claim_without_a_later_version_holds_the_erase(holder: Holder, reflected_at: u64, erase: u64, audit_failed: bool)
    requires
        !(holder is Job),
        named(holder) matches Some(version) ==> version < reflected_at,
{
    let clean = proves(holder, reflected_at, erase, audit_failed);
    assert(!clean);
}

/// A claim that clears the object of an erase clears it of every earlier one of the same issuer too.
fn an_earlier_erase_is_cleared_with_a_later_one(holder: Holder, earlier: u64, later: u64, first: u64, second: u64)
    requires earlier <= later, first <= second,
{
    if proves(holder, later, second, false) {
        let clean = proves(holder, earlier, first, false);
        assert(clean);
    }
}

/// Closing more generations opens no swap again.
fn a_closed_swap_stays_closed(expires: u64, through: u64, further: u64)
    requires through <= further,
{
    if swaps_closed(expires, Some(through)) {
        let closed = swaps_closed(expires, Some(further));
        assert(closed);
    }
}

}
