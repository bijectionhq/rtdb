use rtdb_format::event::PageEvent;
use rtdb_value::{time::EventHeader, id::Iid, timestamp::Timestamp};

use crate::merge::row_heap;

pub(crate) fn row_key(
    header: EventHeader,
    source_precedence: usize,
    page_ordinal: usize,
    stream: usize,
) -> row_heap::Key {
    let (system_from, order) = header.precedence();
    (
        u128::from_be_bytes(header.iid.0),
        system_from.0,
        order,
        source_precedence,
        page_ordinal,
        stream,
    )
}

pub(crate) fn same_time_key(event: &PageEvent) -> (Iid, Timestamp) {
    (event.iid, event.system_from)
}
