use crate::section_layout::*;
use vstd::prelude::*;

verus! {

// LAW SECTION-LAYOUT-1. Each event field begins at a complete word in the stored identity.
pub proof fn recover_fields(iid: Seq<u8>, system: Seq<u8>, tx: Seq<u8>, ordinal: Seq<u8>)
    requires iid.len() == 16, system.len() == 8, tx.len() == 8, ordinal.len() == 8,
    ensures
        version_record(iid, system, tx, ordinal).len() == 40,
        word_tail(version_record(iid, system, tx, ordinal), field_offset(0)) == Some(system + tx + ordinal),
        word_tail(version_record(iid, system, tx, ordinal), field_offset(1)) == Some(tx + ordinal),
        word_tail(version_record(iid, system, tx, ordinal), field_offset(2)) == Some(ordinal),
        word_tail(version_record(iid, system, tx, ordinal), field_offset(3)) is None,
{
    let record = version_record(iid, system, tx, ordinal);
    assert(record.skip(16) =~= system + tx + ordinal);
    assert(record.skip(24) =~= tx + ordinal);
    assert(record.skip(32) =~= ordinal);
}

// LAW SECTION-LAYOUT-2. An event keeps its ordinal even when its transaction contributes zero.
pub proof fn event_position(commit: int, tx: int, ordinal: int)
    ensures
        event_ordinal(commit, None) == commit,
        event_ordinal(commit, Some(ordinal)) == ordinal,
        transaction_number(tx) >= 0,
        transaction_number(tx) > 0 <==> tx > 0,
        tx > 0 ==> transaction_number(tx) == tx,
{}

// LAW SECTION-LAYOUT-3. A moving point contributes one precisely inside the unexpired slice.
pub proof fn moving_point(lo: int, hi: int, live: int, valid: int, clock: int, expiry: int)
    ensures ({
        let instant = moving_instant(live, valid, clock);
        unexpired_width(lo, hi, instant, instant + 1, clock, expiry)
            == if clock < expiry && lo <= valid + clock - live < hi { 1int } else { 0 }
    }),
{}

}
