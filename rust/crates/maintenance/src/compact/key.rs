use rtdb_format::event::PageEvent;
use rtdb_storage_encoding::{time::EventHeader, id::Iid};
use rtdb_value::timestamp::Timestamp;

use rtdb_storage_encoding::time::row_rank::RowRank;

pub(crate) fn row_key(
    header: EventHeader,
    source_precedence: usize,
    page_ordinal: usize,
    stream: usize,
) -> RowRank {
    header.rank((source_precedence, page_ordinal, stream))
}

pub(crate) fn same_time_key(event: &PageEvent) -> (Iid, Timestamp) {
    (event.iid, event.system_from)
}
