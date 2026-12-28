#![forbid(unsafe_code)]

//! The bounds of one data page, as the metadata of its file records them.

use rtdb_storage_encoding::id::Iid;
use rtdb_value::timestamp::Timestamp;

use crate::page_times::PageTimes;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyed_page_w41_step;

/// One data page's bounds; `None` where its statistics record none, so that it may hold any key or any IID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyedPage {
    pub page: usize,
    pub keys: Option<(Vec<u8>, Vec<u8>)>,
    pub iids: Option<(Iid, Iid)>,
    pub times: PageTimes,
    /// The instant from which none of its versions is current, as the file's date branch records it. Under a cap the version
    /// that closed one of them can be hidden, so there it says nothing.
    pub current_until: Option<Timestamp>,
    /// Whether one of its versions may have an `_id`. Deletes and erases have none.
    pub names_keys: bool,
}

impl KeyedPage {
    /// The one row that the page holds, where its bounds name one.
    pub fn only_row(&self) -> Option<Iid> {
        keyed_page_w41_step::sole(self.iids, self.iids.is_some_and(|(first, last)| first == last))
    }

    pub fn memory_bytes(&self) -> usize {
        let (min, max) = self.keys.as_ref().map_or((0, 0), |(min, max)| (min.capacity(), max.capacity()));
        keyed_page_w41_step::page_bytes(std::mem::size_of::<Self>(), min, max)
    }
}
