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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Header, HeaderEdit, Shape, header_edit, single_record};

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
