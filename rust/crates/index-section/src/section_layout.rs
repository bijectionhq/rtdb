//! Word order and half-open intervals shared by the version and sliced-key codecs.
use vstd::prelude::*;

verus! {

// lean-link: section_layout = RTDB.Read.SectionLayout.transaction
pub open spec fn transaction_number(tx: int) -> int {
    if tx > 0 { tx } else { 0 }
}

// lean-link: section_layout = RTDB.Read.SectionLayout.ordinal
pub open spec fn event_ordinal(commit: int, position: Option<int>) -> int {
    match position { Some(n) => n, None => commit }
}

// lean-link: section_layout = RTDB.Read.SectionLayout.record
pub open spec fn version_record(iid: Seq<u8>, system: Seq<u8>, tx: Seq<u8>, ordinal: Seq<u8>) -> Seq<u8> {
    iid + system + tx + ordinal
}

// lean-link: section_layout = RTDB.Read.SectionLayout.appendVersion
pub open spec fn append_version(key: Seq<u8>, record: Seq<u8>) -> Seq<u8> {
    key + record
}

// lean-link: section_layout = RTDB.Read.SectionLayout.wordTail
pub open spec fn word_tail(data: Seq<u8>, offset: int) -> Option<Seq<u8>> {
    if 0 <= offset && offset + 8 <= data.len() { Some(data.skip(offset)) } else { None }
}

// lean-link: section_layout = RTDB.Read.SectionLayout.fieldOffset
pub open spec fn field_offset(index: int) -> int { 16 + 8 * index }

// lean-link: section_layout = RTDB.Read.SectionLayout.appendSlice
pub open spec fn append_slice(key: Seq<u8>, start: Seq<u8>, stop: Seq<u8>) -> Seq<u8> {
    key + start + stop
}

// lean-link: section_layout = RTDB.Read.SectionLayout.hasSlice
pub open spec fn has_slice(size: int) -> bool { size >= 16 }

// lean-link: section_layout = RTDB.Read.SectionLayout.hasVersionSlice
pub open spec fn has_version_slice(size: int) -> bool { size >= 56 }

// lean-link: section_layout = RTDB.Read.SectionLayout.validKey
pub open spec fn valid_prefix(data: Seq<u8>) -> Seq<u8> {
    if has_slice(data.len() as int) { data.take(data.len() - 16) } else { data }
}

// lean-link: section_layout = RTDB.Read.SectionLayout.entryKey
pub open spec fn entry_prefix(data: Seq<u8>) -> Option<Seq<u8>> {
    if has_version_slice(data.len() as int) { Some(data.take(data.len() - 56)) } else { None }
}

pub proof fn recover_key(key: Seq<u8>, record: Seq<u8>, start: Seq<u8>, stop: Seq<u8>)
    requires record.len() == 40, start.len() == 8, stop.len() == 8,
    ensures
        valid_prefix(append_slice(append_version(key, record), start, stop)) == append_version(key, record),
        entry_prefix(append_slice(append_version(key, record), start, stop)) == Some(key),
{
    let versioned = append_version(key, record);
    let entry = append_slice(versioned, start, stop);
    assert(entry.take(entry.len() - 16) =~= versioned);
    assert(entry.take(entry.len() - 56) =~= key);
}

// lean-link: section_layout = RTDB.Read.SectionLayout.width
pub open spec fn interval_width(lo: int, hi: int) -> int {
    if lo < hi { hi - lo } else { 0 }
}

// lean-link: section_layout = RTDB.Read.SectionLayout.movingInstant
pub open spec fn moving_instant(live: int, valid: int, clock: int) -> int {
    valid + (clock - live)
}

// lean-link: section_layout = RTDB.Read.SectionLayout.intersection
pub open spec fn overlap_width(lo: int, hi: int, left: int, right: int) -> int {
    interval_width(if lo > left { lo } else { left }, if hi < right { hi } else { right })
}

// lean-link: section_layout = RTDB.Read.SectionLayout.live
pub open spec fn unexpired_width(lo: int, hi: int, left: int, right: int, now: int, expiry: int) -> int {
    if now < expiry { overlap_width(lo, hi, left, right) } else { 0 }
}

}
