use rtdb_format::event::{EncodedEvent, PageEvent};
use rtdb_value::{time::EventHeader, id::Iid, timestamp::Timestamp};

use super::super::row_heap;

pub(in crate::merge) fn row_key(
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

pub(in crate::merge) fn same_time_key(event: &PageEvent) -> (Iid, Option<Vec<u8>>, Timestamp) {
    (
        event.iid,
        event.entity_key().map(<[u8]>::to_vec),
        event.system_from,
    )
}
