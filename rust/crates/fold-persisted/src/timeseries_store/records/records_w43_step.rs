//! Header changes and the one-record rule for the instant series catalog.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Header {
    pub empty: bool,
    pub through: u64,
    pub floor: u64,
    pub erased: usize,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeaderEdit {
    Keep,
    Remove,
    Write,
}

/// Presence of the three optional scalars and lengths of the repeated fields on the wire.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Shape {
    pub floor: bool,
    pub erased_count: bool,
    pub through: bool,
    pub tables: usize,
    pub marks: usize,
    pub series: usize,
    pub events: usize,
    pub times: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn edit(before: Header, after: Header) -> HeaderEdit {
    if before == after { HeaderEdit::Keep }
    else if after.empty { HeaderEdit::Remove }
    else { HeaderEdit::Write }
}

pub(super) open spec fn records(s: Shape) -> int {
    let header = if s.floor || s.erased_count || s.through { 1int } else { 0int };
    header + s.tables + s.marks + s.series + s.events + s.times
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == edit(before, after)))]
pub(super) fn header_edit(before: Header, after: Header) -> HeaderEdit {
    if before.empty == after.empty && before.through == after.through
        && before.floor == after.floor && before.erased == after.erased
    {
        HeaderEdit::Keep
    } else if after.empty {
        HeaderEdit::Remove
    } else {
        HeaderEdit::Write
    }
}

/// Any combination of header scalars occupies one address.
/// The snapshot decoder checks completeness after assembly.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (records(s) == 1)))]
pub(super) fn single_record(s: Shape) -> bool {
    let header = s.floor || s.erased_count || s.through;
    matches!((header, s.tables, s.marks, s.series, s.events, s.times),
        (true, 0, 0, 0, 0, 0)
        | (false, 1, 0, 0, 0, 0)
        | (false, 0, 1, 0, 0, 0)
        | (false, 0, 0, 1, 0, 0)
        | (false, 0, 0, 0, 1, 0)
        | (false, 0, 0, 0, 0, 1)
    )
}

/// The wire decoder supplies the checked power-of-two rounding of the item count.
/// Small nonempty vectors start with four slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == {
        let slots = if count == 0 { 0int } else if count <= 4 { 4int }
            else { match rounded { Some(n) => n as int, None => usize::MAX as int } };
        if slots * width > usize::MAX { usize::MAX as int } else { slots * width }
    },
))]
pub(super) fn vector_charge(count: usize, rounded: Option<usize>, width: usize) -> usize {
    let slots = if count == 0 { 0 } else if count <= 4 { 4 } else {
        match rounded { Some(n) => n, None => usize::MAX }
    };
    slots.saturating_mul(width)
}

/// The wire already pays for the bytes. Prost reserves at least eight bytes
/// for a nonempty `Vec<u8>`, which moves with the unit into the ordered set.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if 0 < bytes && bytes < 8 { 8 - bytes } else { 0int },
))]
pub(super) fn unit_slack(bytes: usize) -> usize {
    if bytes == 0 { 0 } else { 8usize.saturating_sub(bytes) }
}

/// A push into spare capacity must not replace the scratch reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> before < after,
    out matches Some(extra) ==> extra > 0 && before + extra == after,
))]
pub(super) fn additional_bytes(before: usize, after: usize) -> Option<usize> {
    if after > before { Some(after - before) } else { None }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Payload {
    Table,
    Series,
    Event,
    Marks,
    Time,
    Other,
}

/// Length-delimited fields that expand a repeated top-level manifest field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Table <==> tag == 1,
    out is Series <==> tag == 2,
    out is Event <==> tag == 9,
    out is Marks <==> tag == 11,
    out is Time <==> tag == 12,
    out is Other <==> tag != 1 && tag != 2 && tag != 9 && tag != 11 && tag != 12,
))]
pub(super) fn payload(tag: u32) -> Payload {
    match tag {
        1 => Payload::Table,
        2 => Payload::Series,
        9 => Payload::Event,
        11 => Payload::Marks,
        12 => Payload::Time,
        _ => Payload::Other,
    }
}

/// A second block in a SeriesEntry must be refused before allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> seen && tag == 5,
    out matches Some(next) ==> next == (seen || tag == 5),
))]
pub(super) fn observe_block(seen: bool, tag: u32) -> Option<bool> {
    if tag != 5 { Some(seen) } else if seen { None } else { Some(true) }
}

/// A stored block needs the series and block entries both during assembly and in the index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == if 2 * (series + block) > usize::MAX { usize::MAX as int } else { 2 * (series + block) },
    out.1 as int == if series + block > usize::MAX { usize::MAX as int } else { series + block },
))]
pub(super) fn block_allocation(series: usize, block: usize) -> (usize, usize) {
    let width = series.saturating_add(block);
    (width.saturating_mul(2), width)
}

/// The index keeps the payload and vector growth.
/// Only the current record needs a second encoding and the decoder's four slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match entry {
        None => out == (raw, raw),
        Some((growth, width)) => {
            &&& out.0 as int == if raw + growth > usize::MAX { usize::MAX as int } else { raw + growth }
            &&& out.1 as int == if raw + 4 * width > usize::MAX { usize::MAX as int } else { raw + 4 * width }
        },
    },
))]
pub(super) fn record_charge(raw: usize, entry: Option<(usize, usize)>) -> (usize, usize) {
    match entry {
        None => (raw, raw),
        Some((growth, width)) => (raw.saturating_add(growth), raw.saturating_add(width.saturating_mul(4))),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Address {
    Header,
    Table,
    Block,
    Event,
    Time,
    Marks,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == match growth { Some(n) => n, None => 0usize },
        out.1 == width,
))]
pub(super) fn entry_allocation(growth: Option<usize>, width: usize) -> (usize, usize) {
    match growth {
        Some(extra) => (extra, width),
        None => (0, width),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let bytes = slack as int + match growth { Some(n) => n as int, None => 0int };
        if bytes == 0 { None } else if bytes > usize::MAX { Some(usize::MAX) } else { Some(bytes as usize) }
    },
))]
pub(super) fn repeated_charge(growth: Option<usize>, slack: usize) -> Option<usize> {
    let extra = match growth {
        Some(bytes) => bytes.saturating_add(slack),
        None => slack,
    };
    if extra == 0 { None } else { Some(extra) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 1,
))]
pub(super) fn single_block(count: usize) -> bool {
    count == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> prior is Some,
        out matches Some(pair) ==> pair == sizes,
))]
pub(super) fn first_payload(prior: Option<(usize, usize)>, sizes: (usize, usize)) -> Option<(usize, usize)> {
    match prior {
        None => Some(sizes),
        Some(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if current is Some { current } else { pending },
))]
pub(super) fn merge_time<T>(pending: Option<T>, current: Option<T>) -> Option<T> {
    match current {
        Some(value) => Some(value),
        None => pending,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match kind {
        Address::Header => 0u8, Address::Table => 1u8, Address::Block => 2u8,
        Address::Event => 3u8, Address::Time => 4u8, Address::Marks => 5u8,
    },
))]
pub(super) fn address_tag(kind: Address) -> u8 {
    match kind {
        Address::Header => 0,
        Address::Table => 1,
        Address::Block => 2,
        Address::Event => 3,
        Address::Time => 4,
        Address::Marks => 5,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires single ==> call_requires(round_trip, ()),
    ensures if single { call_ensures(round_trip, (), out) } else { !out },
))]
pub(super) fn canonical_record<F: FnOnce() -> bool>(single: bool, round_trip: F) -> bool {
    single && round_trip()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> tag == wanted,
))]
pub(super) fn path_matches(tag: u32, wanted: u32) -> bool {
    tag == wanted
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Header, HeaderEdit, Shape, header_edit, single_record};

    #[test]
    fn only_matching_fields_and_canonical_records_are_accepted() {
        assert!(super::path_matches(4, 4));
        assert!(!super::path_matches(3, 4));
        assert!(!super::canonical_record(false, || unreachable!()));
        assert!(!super::canonical_record(true, || false));
        assert!(super::canonical_record(true, || true));
    }

    #[test]
    fn time_replacement_survives_either_diff_order() {
        use super::merge_time;
        assert_eq!(merge_time(Some(7), None), Some(7));
        assert_eq!(merge_time(None, Some(7)), Some(7));
        assert_eq!(merge_time(Some(7), Some(9)), Some(9));
    }

    #[test]
    fn slack_is_charged_even_inside_spare_capacity() {
        use super::repeated_charge;
        assert_eq!(repeated_charge(None, 0), None);
        assert_eq!(repeated_charge(None, 7), Some(7));
        assert_eq!(repeated_charge(Some(usize::MAX), 1), Some(usize::MAX));
    }

    #[test]
    fn header_tracks_emptiness_and_erased_count_independently() {
        let live = Header { empty: false, through: 2, floor: 1, erased: 0 };
        let empty = Header { empty: true, ..live };
        assert!(matches!(header_edit(live, live), HeaderEdit::Keep));
        assert!(matches!(header_edit(live, empty), HeaderEdit::Remove));
        assert!(matches!(header_edit(empty, live), HeaderEdit::Write));
        assert!(matches!(header_edit(live, Header { erased: 1, ..live }), HeaderEdit::Write));
    }

    #[test]
    fn header_fields_share_one_address_but_payloads_do_not() {
        let empty = Shape {
            floor: false, erased_count: false, through: false,
            tables: 0, marks: 0, series: 0, events: 0, times: 0,
        };
        let header = Shape { floor: true, erased_count: true, through: true, ..empty };
        assert!(!single_record(empty));
        assert!(single_record(header));
        assert!(single_record(Shape { erased_count: true, ..empty }));
        assert!(!single_record(Shape { events: 1, ..header }));
        assert!(single_record(Shape { events: 1, ..empty }));
        assert!(!single_record(Shape { events: 2, ..empty }));
        assert!(!single_record(Shape { series: 1, times: 1, ..empty }));
    }
}
