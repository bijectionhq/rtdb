//! The stored form of one page's summary: 57 bytes, little-endian.
//!
//! A read passes over pages by their summaries, so a wrong one hides rows. The reader takes exactly the bytes that a writer
//! puts for a sound summary. It refuses an unknown flag, bounds that are out of order, and a byte in a field that the flags
//! say is absent, so a summary has one stored form.
//! `verification/verus/zone_map_entry` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

/// Fixed serialized width of one [`PageZoneMap`] entry in `RTDBDIR3`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PAGE_ZONE_MAP_LEN: usize = 57;

/// The flag of a stated epoch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const EPOCH: u8 = 0x01;
/// The flag of a page without rows.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const EMPTY: u8 = 0x10;
/// The flag of a stated tag.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const TAG: u8 = 0x20;
/// The known flags that say nothing of another field.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const FREE: u8 = 0x5e;

/// Compact, erasure-safe per-page summary stored inside a sealed `PageDirectory`.
///
/// Guarantees zero false negatives: whenever a page contains at least one readable row
/// matching a filter, [`PageZoneMap::may_match`] is guaranteed to return `true`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PageZoneMap {
    /// 64-bit bloom/bitset of salted/hashed or interned label/place IDs present in this page.
    pub label_bloom_or_bitset: u64,
    /// 64-bit bloom/bitset of salted/hashed or interned erasure units referenced by rows in this page.
    pub erasure_unit_bloom: u64,
    /// If `Some(epoch)`, every row in this page is logically erased at or before `epoch`.
    pub all_erased_before_epoch: Option<u64>,
    /// Minimum `_valid_from` timestamp (microseconds) across rows in this page (`i64::MAX` when empty).
    pub min_valid_from: i64,
    /// Maximum `_valid_to` timestamp (microseconds) across rows in this page (`i64::MIN` when empty).
    pub max_valid_to: i64,
    /// Compact soundness flags (`FLAG_*`).
    pub flags: u8,
    /// Optional salted 128-bit digest of an erasure unit attached to every row on the page.
    pub single_unit_salted_tag: Option<[u8; 16]>,
}

/// Why a summary is none that a writer stores.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unsound {
    UnknownFlag,
    /// A flag says other than its field.
    Flags,
    /// The bounds are out of order.
    Inverted,
    /// An absent field has bytes.
    Unstated,
    Truncated,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a writer may store.
pub(super) open spec fn sound(page: PageZoneMap) -> bool {
    &&& page.flags < 128
    &&& (page.flags & 1u8 != 0) == (page.all_erased_before_epoch is Some)
    &&& (page.flags & 32u8 != 0) == (page.single_unit_salted_tag is Some)
    &&& page.flags & 16u8 == 0 ==> page.min_valid_from <= page.max_valid_to
}

/// The two summaries say the same.
pub(super) open spec fn same(a: PageZoneMap, b: PageZoneMap) -> bool {
    &&& a.label_bloom_or_bitset == b.label_bloom_or_bitset && a.erasure_unit_bloom == b.erasure_unit_bloom
    &&& a.all_erased_before_epoch == b.all_erased_before_epoch
    &&& a.min_valid_from == b.min_valid_from && a.max_valid_to == b.max_valid_to && a.flags == b.flags
    &&& (a.single_unit_salted_tag is Some) == (b.single_unit_salted_tag is Some)
    &&& a.single_unit_salted_tag is Some ==> a.single_unit_salted_tag->0@ == b.single_unit_salted_tag->0@
}

/// The fields as they are stored, an absent one as zeros.
pub(super) ghost struct Fields {
    pub labels: u64,
    pub units: u64,
    pub epoch: u64,
    pub first: u64,
    pub last: u64,
    pub flags: u8,
    pub tag: Seq<u8>,
}

pub(super) open spec fn laid(fields: Fields) -> Seq<u8> {
    spec_u64_to_le_bytes(fields.labels) + (spec_u64_to_le_bytes(fields.units) + (spec_u64_to_le_bytes(fields.epoch)
        + (spec_u64_to_le_bytes(fields.first) + (spec_u64_to_le_bytes(fields.last) + (seq![fields.flags] + fields.tag)))))
}

pub(super) open spec fn fields_of(page: PageZoneMap) -> Fields {
    Fields {
        labels: page.label_bloom_or_bitset, units: page.erasure_unit_bloom,
        epoch: match page.all_erased_before_epoch { Some(epoch) => epoch, None => 0 },
        first: page.min_valid_from as u64, last: page.max_valid_to as u64, flags: page.flags,
        tag: match page.single_unit_salted_tag { Some(tag) => tag@, None => Seq::new(16, |i: int| 0u8) },
    }
}

pub(super) open spec fn stored(page: PageZoneMap) -> Seq<u8> { laid(fields_of(page)) }

/// The flags of a summary, with those of its two optional fields as the fields are.
pub(super) open spec fn told(page: PageZoneMap) -> u8 {
    (page.flags & 0x5eu8) | (if page.all_erased_before_epoch is Some { 1u8 } else { 0u8 })
        | (if page.single_unit_salted_tag is Some { 32u8 } else { 0u8 })
}

/// Fields are known by their bytes.
pub(super) proof fn one_reading(a: Fields, b: Fields)
    requires a.tag.len() == 16, b.tag.len() == 16, laid(a) == laid(b),
    ensures a == b,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let (x, y) = (laid(a), laid(b));
    assert(spec_u64_to_le_bytes(a.labels) =~= x.subrange(0, 8));
    assert(spec_u64_to_le_bytes(b.labels) =~= y.subrange(0, 8));
    assert(spec_u64_to_le_bytes(a.units) =~= x.subrange(8, 16));
    assert(spec_u64_to_le_bytes(b.units) =~= y.subrange(8, 16));
    assert(spec_u64_to_le_bytes(a.epoch) =~= x.subrange(16, 24));
    assert(spec_u64_to_le_bytes(b.epoch) =~= y.subrange(16, 24));
    assert(spec_u64_to_le_bytes(a.first) =~= x.subrange(24, 32));
    assert(spec_u64_to_le_bytes(b.first) =~= y.subrange(24, 32));
    assert(spec_u64_to_le_bytes(a.last) =~= x.subrange(32, 40));
    assert(spec_u64_to_le_bytes(b.last) =~= y.subrange(32, 40));
    assert(x[40] == a.flags && y[40] == b.flags);
    assert(a.tag =~= x.subrange(41, 57));
    assert(b.tag =~= y.subrange(41, 57));
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.labels)) == a.labels);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.labels)) == b.labels);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.units)) == a.units);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.units)) == b.units);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.epoch)) == a.epoch);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.epoch)) == b.epoch);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.first)) == a.first);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.first)) == b.first);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.last)) == a.last);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.last)) == b.last);
}

/// An instant is known by its bits.
pub(super) proof fn an_instant_keeps_its_bits(n: i64)
    ensures (n as u64) as i64 == n,
{
    assert((n as u64) as i64 == n) by (bit_vector);
}

/// A sound summary is told with its own flags.
pub(super) proof fn sound_flags_are_told(page: PageZoneMap)
    requires sound(page),
    ensures told(page) == page.flags,
{
    let flags = page.flags;
    let epoch = if page.all_erased_before_epoch is Some { 1u8 } else { 0u8 };
    let tag = if page.single_unit_salted_tag is Some { 32u8 } else { 0u8 };
    assert(flags < 128 && epoch == (if flags & 1u8 != 0 { 1u8 } else { 0u8 }) && tag == (if flags & 32u8 != 0 { 32u8 } else { 0u8 })
        ==> (flags & 0x5eu8) | epoch | tag == flags) by (bit_vector);
}

}

/// Whether a writer may store `page`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> sound(*page),
    out matches Err(why) ==> (why is Inverted ==> page.min_valid_from > page.max_valid_to),
))]
pub(super) fn check(page: &PageZoneMap) -> Result<(), Unsound> {
    if page.flags >= 0x80 { return Err(Unsound::UnknownFlag); }
    if (page.flags & EPOCH != 0) != page.all_erased_before_epoch.is_some()
        || (page.flags & TAG != 0) != page.single_unit_salted_tag.is_some()
    {
        return Err(Unsound::Flags);
    }
    if page.flags & EMPTY == 0 && page.min_valid_from > page.max_valid_to { return Err(Unsound::Inverted); }
    Ok(())
}

/// Writes `page` behind what `out` holds. The flags of the two optional fields are written as the fields are.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + stored(PageZoneMap { flags: told(*page), ..*page }),
))]
pub(super) fn write_entry(out: &mut Vec<u8>, page: &PageZoneMap) {
    let epoch = match page.all_erased_before_epoch { Some(epoch) => epoch, None => 0 };
    let tag = match page.single_unit_salted_tag { Some(tag) => tag, None => [0u8; 16] };
    let epoch_flag = if page.all_erased_before_epoch.is_some() { EPOCH } else { 0 };
    let tag_flag = if page.single_unit_salted_tag.is_some() { TAG } else { 0 };
    let flags = (page.flags & FREE) | epoch_flag | tag_flag;
    field::put_u64(out, page.label_bloom_or_bitset);
    field::put_u64(out, page.erasure_unit_bloom);
    field::put_u64(out, epoch);
    field::put_u64(out, page.min_valid_from as u64);
    field::put_u64(out, page.max_valid_to as u64);
    field::put(out, &[flags]);
    field::put(out, tag.as_slice());
    #[cfg(verus_keep_ghost)]
    proof! {
        let written = fields_of(PageZoneMap { flags: told(*page), ..*page });
        assert(flags == told(*page));
        assert(tag@ =~= written.tag);
        assert(out@ =~= old(out)@ + laid(written));
    }
}

/// Whether every byte is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes@ == Seq::new(16, |i: int| 0u8))))]
fn is_blank(bytes: &[u8; 16]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= 16, forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == 0,
        decreases 16 - at,
    ))]
    while at < 16 {
        if bytes[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[at as int] != Seq::new(16, |i: int| 0u8)[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= Seq::new(16, |i: int| 0u8)); }
    true
}

/// The summary that `bytes` store. A refusal means that no sound summary has these bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(page) ==> sound(page) && bytes@ == stored(page),
    out is Err ==> forall|page: PageZoneMap| sound(page) ==> bytes@ != #[trigger] stored(page),
))]
pub(super) fn read_entry(bytes: &[u8; PAGE_ZONE_MAP_LEN]) -> Result<PageZoneMap, Unsound> {
    let mut rest: &[u8] = bytes.as_slice();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_labels = rest@; }
    let labels = match field::u64_le(&mut rest) { Some(labels) => labels, None => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_units = rest@; }
    let units = match field::u64_le(&mut rest) { Some(units) => units, None => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_epoch = rest@; }
    let epoch = match field::u64_le(&mut rest) { Some(epoch) => epoch, None => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_first = rest@; }
    let first = match field::u64_le(&mut rest) { Some(first) => first, None => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_last = rest@; }
    let last = match field::u64_le(&mut rest) { Some(last) => last, None => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_flags = rest@; }
    let flags = match field::array::<1>(&mut rest) { Some(flags) => flags[0], None => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_tag = rest@; }
    let tag = match field::array::<16>(&mut rest) { Some(tag) => tag, None => return Err(Unsound::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost read = Fields { labels, units, epoch, first, last, flags, tag: tag@ }; }
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_auto_spec_u64_to_from_le_bytes();
        assert((first as i64) as u64 == first && (last as i64) as u64 == last) by (bit_vector);
        assert(rest@.len() == 0);
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_labels.take(8))) == at_labels.take(8));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_units.take(8))) == at_units.take(8));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_epoch.take(8))) == at_epoch.take(8));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_first.take(8))) == at_first.take(8));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_last.take(8))) == at_last.take(8));
        assert(at_flags.take(1) =~= seq![flags]);
        assert(at_tag =~= tag@);
        assert(at_flags =~= seq![flags] + tag@);
        assert(at_last =~= spec_u64_to_le_bytes(last) + at_flags);
        assert(at_first =~= spec_u64_to_le_bytes(first) + at_last);
        assert(at_epoch =~= spec_u64_to_le_bytes(epoch) + at_first);
        assert(at_units =~= spec_u64_to_le_bytes(units) + at_epoch);
        assert(at_labels =~= spec_u64_to_le_bytes(labels) + at_units);
        assert(bytes@ == laid(read));
        assert forall|page: PageZoneMap| sound(page) && bytes@ == #[trigger] stored(page) implies read == fields_of(page) by {
            one_reading(read, fields_of(page));
        }
    }
    let stated_epoch = if flags & EPOCH != 0 {
        Some(epoch)
    } else if epoch == 0 {
        None
    } else {
        return Err(Unsound::Unstated);
    };
    let stated_tag = if flags & TAG != 0 {
        Some(tag)
    } else if is_blank(&tag) {
        None
    } else {
        return Err(Unsound::Unstated);
    };
    let page = PageZoneMap {
        label_bloom_or_bitset: labels, erasure_unit_bloom: units, all_erased_before_epoch: stated_epoch,
        min_valid_from: first as i64, max_valid_to: last as i64, flags, single_unit_salted_tag: stated_tag,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(fields_of(page).tag =~= tag@);
        assert(fields_of(page) == read);
    }
    match check(&page) {
        Ok(()) => Ok(page),
        Err(why) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: PageZoneMap| sound(other) implies bytes@ != #[trigger] stored(other) by {
                    if bytes@ == stored(other) {
                        assert(fields_of(other) == fields_of(page));
                        an_instant_keeps_its_bits(other.min_valid_from);
                        an_instant_keeps_its_bits(other.max_valid_to);
                        an_instant_keeps_its_bits(page.min_valid_from);
                        an_instant_keeps_its_bits(page.max_valid_to);
                        assert(sound(page));
                    }
                }
            }
            Err(why)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unsound {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::UnknownFlag => "Unknown PageZoneMap flags"@,
        Self::Flags => "PageZoneMap flags differ from its fields"@,
        Self::Inverted => "PageZoneMap valid-time bounds are inverted"@,
        Self::Unstated => "PageZoneMap has bytes in a field that its flags leave out"@,
        Self::Truncated => "Truncated PageZoneMap"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::UnknownFlag => "Unknown PageZoneMap flags",
            Self::Flags => "PageZoneMap flags differ from its fields",
            Self::Inverted => "PageZoneMap valid-time bounds are inverted",
            Self::Unstated => "PageZoneMap has bytes in a field that its flags leave out",
            Self::Truncated => "Truncated PageZoneMap",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn page(flags: u8, epoch: Option<u64>, tag: Option<[u8; 16]>) -> PageZoneMap {
        PageZoneMap {
            label_bloom_or_bitset: 0x0807_0605_0403_0201, erasure_unit_bloom: 9, all_erased_before_epoch: epoch,
            min_valid_from: -2, max_valid_to: 7, flags, single_unit_salted_tag: tag,
        }
    }

    fn written(page: &PageZoneMap) -> [u8; PAGE_ZONE_MAP_LEN] {
        let mut out = Vec::new();
        write_entry(&mut out, page);
        out.try_into().unwrap()
    }

    #[test]
    fn a_sound_summary_reads_back_from_its_bytes() {
        for page in [page(0, None, None), page(0x43, Some(5), None), page(0x20, None, Some([3; 16])), page(0x7f, Some(0), Some([0; 16]))] {
            assert_eq!(read_entry(&written(&page)), Ok(page));
        }
        let bytes = written(&page(0x21, Some(5), Some([3; 16])));
        let numbers: [&[u8]; 7] =
            [&[1, 2, 3, 4, 5, 6, 7, 8], &9u64.to_le_bytes(), &5u64.to_le_bytes(), &(-2i64).to_le_bytes(), &7i64.to_le_bytes(), &[0x21], &[3; 16]];
        assert_eq!(bytes.as_slice(), numbers.concat());
    }

    #[test]
    fn an_absent_field_has_no_bytes() {
        for (at, flags) in [(16, 0x20), (23, 0x20), (41, 0x01), (56, 0x01)] {
            let mut bytes = written(&page(flags, (flags & 1 != 0).then_some(1), (flags & 32 != 0).then_some([1; 16])));
            bytes[at] ^= 1;
            assert_eq!(read_entry(&bytes), Err(Unsound::Unstated), "{at}");
        }
    }

    #[test]
    fn a_summary_that_no_writer_makes_is_refused() {
        let mut bytes = written(&page(0, None, None));
        bytes[40] = 0x80;
        assert_eq!(read_entry(&bytes), Err(Unsound::UnknownFlag));
        let inverted = PageZoneMap { max_valid_to: -3, ..page(0, None, None) };
        assert_eq!(read_entry(&written(&inverted)), Err(Unsound::Inverted));
        assert_eq!(read_entry(&written(&PageZoneMap { flags: EMPTY, ..inverted })), Ok(PageZoneMap { flags: EMPTY, ..inverted }));
        assert_eq!(check(&page(EPOCH, None, None)), Err(Unsound::Flags));
        assert_eq!(check(&page(0, None, Some([1; 16]))), Err(Unsound::Flags));
    }
}
