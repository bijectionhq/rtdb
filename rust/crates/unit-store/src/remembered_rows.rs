//! Register rows that this process need not read again.

use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_blob::Tag;
use rtdb_unit_contract::key::ObjectKey;

#[path = "remembered_rows_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod remembered_rows_step;

/// How many rows are remembered. At the bound all are forgotten, and each is only read again.
const REMEMBERED: usize = 1 << 14;

/// The bytes of rows, each under the tag that came with them. A replaced row has another tag, so its old bytes are never
/// given for it. Another process may have deleted a row, so a caller lists the rows first and asks only for those it found.
#[derive(Default)]
pub(crate) struct RememberedRows(parking_lot::Mutex<BTreeMap<ObjectKey, (Tag, Bytes)>>);

impl RememberedRows {
    pub(crate) fn add(&self, key: ObjectKey, tag: Tag, bytes: Bytes) {
        let mut rows = self.0.lock();
        if remembered_rows_step::forgets_all(rows.len(), rows.contains_key(&key), REMEMBERED) { rows.clear(); }
        rows.insert(key, (tag, bytes));
    }

    pub(crate) fn under(&self, key: &ObjectKey, tag: &Tag) -> Option<Bytes> {
        self.0.lock().get(key).filter(|(held, _)| held == tag).map(|(_, bytes)| bytes.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_is_given_only_under_the_tag_it_was_read_with_and_all_go_at_the_bound() {
        let rows = RememberedRows::default();
        let key = |at: usize| ObjectKey::new(format!("collection/log-retirement/{at}")).unwrap();
        let tag = |name: &str| Tag(name.into());
        rows.add(key(0), tag("a"), Bytes::from_static(b"first"));
        assert_eq!(rows.under(&key(0), &tag("a")), Some(Bytes::from_static(b"first")));
        assert_eq!(rows.under(&key(0), &tag("b")), None);
        rows.add(key(0), tag("b"), Bytes::from_static(b"second"));
        assert_eq!(rows.under(&key(0), &tag("a")), None);
        for at in 1..=REMEMBERED { rows.add(key(at), tag("a"), Bytes::new()); }
        assert_eq!(rows.under(&key(0), &tag("b")), None);
        assert!(rows.under(&key(REMEMBERED), &tag("a")).is_some());
    }
}
