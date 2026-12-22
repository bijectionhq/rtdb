//! Canonical fork inheritance selection shared by hosted and embedded databases.

use rtdb_value::place::{Selector, split_key};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use serde::{Deserialize, Serialize};

/// Maximum number of (table, selector, optional id range) entries accepted when admitting a filtered fork.
pub const MAX_FORK_FILTER_ENTRIES: usize = 64;

pub fn admit_fork_filter(filter: &ForkFilter) -> Result<()> {
    if filter.entries().len() > MAX_FORK_FILTER_ENTRIES {
        return Err(Anomaly::from_code(crate::errors::FORK_RANGE, format!("A fork filter admits at most {MAX_FORK_FILTER_ENTRIES} entries")));
    }
    Ok(())
}

/// One half-open range `[start, end)` of row ids in unsigned lexicographic order (`end: None` is unbounded above).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkIdRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl ForkIdRange {
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        let range = Self { start, end };
        range.check()?;
        Ok(range)
    }

    pub fn check(&self) -> Result<()> {
        if self.end.as_ref().is_some_and(|end| end <= &self.start) {
            return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "A fork id range's end must lie above its start"));
        }
        Ok(())
    }

    pub fn contains(&self, id: &[u8]) -> bool {
        self.start.as_slice() <= id && self.end.as_deref().is_none_or(|end| id < end)
    }

    /// Whether this range ends strictly below `next`'s start, leaving a gap: neither overlapping nor adjacent.
    fn precedes(&self, next: &Self) -> bool {
        self.end.as_ref().is_some_and(|end| end < &next.start)
    }
}

/// The rows of one table at the places a selector admits, with ids in an optional range (`None` is every id).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkFilterEntry {
    pub table: TableRef,
    pub selector: Selector,
    pub ids: Option<ForkIdRange>,
}

impl ForkFilterEntry {
    pub fn new(table: TableRef, selector: Selector, ids: Option<ForkIdRange>) -> Result<Self> {
        let entry = Self { table, selector, ids };
        entry.check()?;
        Ok(entry)
    }

    pub fn check(&self) -> Result<()> {
        if self.table.schema.is_empty() || self.table.table.is_empty() {
            return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "A fork filter entry must name a table"));
        }
        self.selector.check().map_err(|message| Anomaly::from_code(crate::errors::FORK_RANGE, message))?;
        self.ids.as_ref().map_or(Ok(()), ForkIdRange::check)
    }

    /// Whether every row of a place this entry selects is selected.
    fn selects_whole_places(&self) -> bool {
        self.ids.as_ref().is_none_or(|ids| ids.start.is_empty() && ids.end.is_none())
    }

    /// Whether the row of `table` at place `place` with id `id` is selected.
    pub fn admits(&self, table: &TableRef, place: &[u8], id: &[u8]) -> bool {
        self.table == *table && self.selector.admits(place) && self.ids.as_ref().is_none_or(|ids| ids.contains(id))
    }
}

/// Rows selected from the parent when preparing a filtered fork: a non-empty set of entries in canonical sorted order,
/// each naming a table, a place selector and an optional id range. Entries of one table with the same selector carry
/// sorted id ranges that neither overlap nor touch; entries of one table with different selectors admit no common place.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawForkFilter")]
pub struct ForkFilter {
    entries: Vec<ForkFilterEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawForkFilter {
    entries: Vec<ForkFilterEntry>,
}

impl TryFrom<RawForkFilter> for ForkFilter {
    type Error = Anomaly;

    fn try_from(raw: RawForkFilter) -> Result<Self> {
        let filter = Self { entries: raw.entries };
        filter.check()?;
        Ok(filter)
    }
}

impl ForkFilter {
    /// The filter of `entries` in canonical sorted order.
    pub fn new(mut entries: Vec<ForkFilterEntry>) -> Result<Self> {
        entries.sort_unstable();
        let filter = Self { entries };
        filter.check()?;
        Ok(filter)
    }

    /// The filter of every row of `table` at a member place of `family`.
    pub fn family(table: TableRef, family: &[u8]) -> Result<Self> {
        Self::new(vec![ForkFilterEntry::new(table, Selector::Family(family.to_vec()), None)?])
    }

    pub fn entries(&self) -> &[ForkFilterEntry] {
        &self.entries
    }

    pub fn check(&self) -> Result<()> {
        if self.entries.is_empty() {
            return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "A fork filter requires at least one entry"));
        }
        for entry in &self.entries {
            entry.check()?;
        }
        for pair in self.entries.windows(2) {
            if pair[0] >= pair[1] {
                return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "Fork filter entries must be sorted and distinct"));
            }
        }
        for (index, entry) in self.entries.iter().enumerate() {
            for other in self.entries[index + 1..].iter().take_while(|other| other.table == entry.table) {
                let disjoint = if other.selector == entry.selector {
                    entry.ids.as_ref().zip(other.ids.as_ref()).is_some_and(|(ids, next)| ids.precedes(next))
                } else {
                    !entry.selector.overlaps(&other.selector)
                };
                if !disjoint {
                    return Err(Anomaly::from_code(
                        crate::errors::FORK_RANGE,
                        "Fork filter entries of one table must select disjoint, non-adjacent rows",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Canonical bytes of a fork selection for its digest and opening: compact JSON of the sorted entries.
    pub fn split_bytes(&self) -> Result<Vec<u8>> {
        self.check()?;
        serde_json::to_vec(self).map_err(|error| Anomaly::from_code(crate::errors::SPLIT_FILTER, error.to_string()))
    }

    pub fn from_split_bytes(bytes: &[u8]) -> Result<Self> {
        let filter: Self = serde_json::from_slice(bytes)
            .map_err(|error| Anomaly::from_code(crate::errors::SPLIT_FILTER, error.to_string()))?;
        if filter.split_bytes()?.as_slice() != bytes {
            return Err(Anomaly::from_code(crate::errors::SPLIT_FILTER, "A split filter has a noncanonical encoding"));
        }
        Ok(filter)
    }

    /// Whether the row of `table` at storage key `key` ([`rtdb_value::place::row_key`]) is selected. A key that names
    /// no place is never selected.
    pub fn contains(&self, table: &TableRef, key: &[u8]) -> bool {
        let Some((place, id)) = split_key(key) else { return false };
        self.admits(table, place, id)
    }

    /// Rows, instant samples and their feed edits share one fork selection.
    pub fn admits(&self, table: &TableRef, place: &[u8], id: &[u8]) -> bool {
        self.entries.iter().any(|entry| entry.admits(table, place, id))
    }

    /// Whether the fork takes a summary over every row of `table` at `place`: a retained count or sum of rows that were
    /// erased or expired. It names no row, so it is taken only where the place is selected whole, and left out where no
    /// entry selects the place. Where an id range selects part of the place, neither is right: taking it would tell of rows
    /// the filter excludes, and leaving it out would make the child's retained count too low without saying so. The fork is
    /// refused there. The refusal names the table alone, which the filter itself names: whoever may fork the parent need
    /// not be able to read its places and groups.
    pub fn admits_summary(&self, table: &TableRef, place: &[u8]) -> Result<bool> {
        let mut selected = self.entries.iter().filter(|entry| entry.table == *table && entry.selector.admits(place)).peekable();
        if selected.peek().is_none() { return Ok(false); }
        if selected.any(ForkFilterEntry::selects_whole_places) { return Ok(true); }
        Err(Anomaly::from_code(crate::errors::FORK_RANGE, format!(
            "An index of {table} retains counts of erased or expired rows, which a fork filter cannot split by row id. Select whole places")))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::place::row_key;

    use super::*;

    fn table() -> TableRef { TableRef::new("app", "rows") }

    fn family(bytes: &[u8]) -> Selector { Selector::Family(bytes.to_vec()) }

    fn places(places: &[&[u8]]) -> Selector { Selector::Places(places.iter().map(|place| place.to_vec()).collect()) }

    fn entry(selector: Selector, ids: Option<(&[u8], Option<&[u8]>)>) -> ForkFilterEntry {
        let ids = ids.map(|(start, end)| ForkIdRange { start: start.to_vec(), end: end.map(<[u8]>::to_vec) });
        ForkFilterEntry { table: table(), selector, ids }
    }

    #[test]
    fn fork_filter_refuses_empty_overlapping_adjacent_and_malformed_entries() {
        assert_eq!(ForkFilter::new(Vec::new()).unwrap_err().code.name, "rtdb/fork-range");
        assert_eq!(ForkIdRange::new(b"b".to_vec(), Some(b"b".to_vec())).unwrap_err().code.name, "rtdb/fork-range");
        assert_eq!(ForkIdRange::new(b"c".to_vec(), Some(b"b".to_vec())).unwrap_err().code.name, "rtdb/fork-range");

        for invalid in [
            vec![entry(family(b"a"), None), entry(family(b"a"), None)],
            vec![entry(family(b"a"), None), entry(places(&[b"a\0x"]), None)],
            vec![entry(places(&[b"p", b"q"]), None), entry(places(&[b"q"]), None)],
            vec![entry(places(&[b"p"]), None), entry(places(&[b"p"]), Some((b"a", None)))],
            vec![entry(places(&[b"p"]), Some((b"a", Some(b"c")))), entry(places(&[b"p"]), Some((b"b", Some(b"d"))))],
            vec![entry(places(&[b"p"]), Some((b"a", Some(b"b")))), entry(places(&[b"p"]), Some((b"b", Some(b"c"))))],
            vec![entry(places(&[b"p"]), Some((b"a", None))), entry(places(&[b"p"]), Some((b"z", None)))],
            vec![entry(family(b"a\0"), None)],
            vec![entry(places(&[]), None)],
            vec![ForkFilterEntry { table: TableRef::new("app", ""), ..entry(family(b"a"), None) }],
        ] {
            assert_eq!(ForkFilter::new(invalid).unwrap_err().code.name, "rtdb/fork-range");
        }
    }

    #[test]
    fn fork_filter_selects_rows_by_table_place_and_id() {
        let filter = ForkFilter::new(vec![
            entry(family(b"acct"), None),
            entry(places(&[b"home"]), Some((b"a", Some(b"b")))),
            entry(places(&[b"home"]), Some((b"z", None))),
        ]).unwrap();
        assert!(filter.contains(&table(), &row_key(b"acct", b"x")));
        assert!(filter.contains(&table(), &row_key(b"acct\0eu", b"x")));
        assert!(!filter.contains(&table(), &row_key(b"accts", b"x")));
        assert!(filter.contains(&table(), &row_key(b"home", b"a")));
        assert!(filter.contains(&table(), &row_key(b"home", b"a\xff")));
        assert!(!filter.contains(&table(), &row_key(b"home", b"b")));
        assert!(filter.contains(&table(), &row_key(b"home", b"z\xff")));
        assert!(!filter.contains(&table(), &row_key(b"elsewhere", b"a")));
        assert!(!filter.contains(&TableRef::new("app", "other"), &row_key(b"acct", b"x")));
        assert!(!filter.contains(&table(), b"\xff\xff"));
        for (place, id) in [(b"acct".as_slice(), b"x"), (b"accts", b"x"), (b"home", b"a"), (b"home", b"b")] {
            assert_eq!(filter.admits(&table(), place, id), filter.contains(&table(), &row_key(place, id)));
        }
        let other = ForkFilter::new(vec![
            ForkFilterEntry { table: TableRef::new("app", "other"), ..entry(family(b"acct"), None) },
            entry(family(b"acct"), None),
        ]);
        assert!(other.is_ok(), "entries of two tables never overlap");
    }

    #[test]
    fn a_summary_of_a_place_is_taken_whole_left_out_or_refused() {
        let filter = ForkFilter::new(vec![
            entry(places(&[b"home"]), Some((b"b", Some(b"d")))), entry(places(&[b"open"]), Some((b"", None))),
            entry(family(b"acct"), None),
        ]).unwrap();
        assert!(filter.admits_summary(&table(), b"acct").unwrap());
        assert!(filter.admits_summary(&table(), b"open").unwrap(), "the range of every id");
        assert!(!filter.admits_summary(&table(), b"away").unwrap());
        assert!(!filter.admits_summary(&TableRef::new("app", "other"), b"home").unwrap());
        let refused = filter.admits_summary(&table(), b"home").unwrap_err();
        assert_eq!(refused.code, crate::errors::FORK_RANGE);
        assert!(!format!("{refused:?}").contains("home"), "the refusal names no place");
    }

    #[test]
    fn fork_filter_split_bytes_are_the_sorted_canonical_typed_form() {
        let filter = ForkFilter::new(vec![entry(family(b"b"), None), entry(places(&[b"a"]), Some((b"1", None)))]).unwrap();
        let canonical = filter.split_bytes().unwrap();
        assert_eq!(
            canonical,
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"places":[[97]]},"ids":{"start":[49],"end":null}},{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null}]}"#,
        );
        assert_eq!(ForkFilter::from_split_bytes(&canonical).unwrap(), filter);

        for invalid in [
            br#"{"ranges":[{"start":[97],"end":null}]}"#.as_slice(),
            br#"{"entries":[]}"#.as_slice(),
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]}}]}"#.as_slice(),
            br#"{"entries": [{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null}]}"#.as_slice(),
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null},{"table":{"schema":"app","table":"rows"},"selector":{"places":[[97]]},"ids":null}]}"#.as_slice(),
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null}],"extra":1}"#.as_slice(),
        ] {
            assert_eq!(ForkFilter::from_split_bytes(invalid).unwrap_err().code.name, "rtdb/split-filter");
        }
    }
}
