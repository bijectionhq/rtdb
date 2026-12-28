//! What a row ever showed in a few of its columns ([`ReadKey::Shown`]), for an erase that takes the row whole.
//!
//! One mark hides every version of the row, so the erase asks its older versions only for the labels under which they were
//! shown and for the place where they stood. The read goes through the whole history and holds one version of each answer.

use rtdb_schema_vocab::SystemColumn;
use rtdb_domain::typed_tables::unit_columns;

use super::{*, later::{self, Precedence, is_later}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
use step::Arrival;

/// The read of every different content that `columns` had in the versions of the row `iid` of `table` above its newest erase.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShownRead {
    pub table: TableRef,
    pub iid: Iid,
    pub columns: BTreeSet<String>,
}

/// The answer to a [`ShownRead`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Shown {
    /// The newest put of each content, newest first, with the columns of the read and the position that wrote it.
    pub versions: Vec<StoredEvent>,
    /// The units of every version that was read, since the answer tells something of each.
    pub units: BTreeSet<Vec<u8>>,
    /// The columns that some version of the row lacks, because no reader decodes its cell. The versions do not say which.
    pub lacks: BTreeSet<String>,
}

/// The versions of one row as its sources give them, in any order.
#[derive(Default)]
struct Newest {
    /// The newest erase of the row. Nothing at or below it counts.
    floor: Option<Precedence>,
    held: BTreeMap<Vec<u8>, (Precedence, StoredEvent)>,
    units: BTreeSet<Vec<u8>>,
}

impl Newest {
    fn take_units(&mut self, read: &ShownRead, cells: &mut StructFields<Value>) -> Result<usize> {
        let mut more = 0usize;
        for column in unit_columns(&read.table) {
            for unit in listed_units(&read.table, column, cells)? {
                let bytes = unit.len();
                more = step::charge(more, self.units.insert(unit), bytes, size_of::<Vec<u8>>());
            }
            if !read.columns.contains(*column) { let _ = cells.remove(*column); }
        }
        Ok(more)
    }

    /// Takes one version of the row of `read` and answers how many more bytes are held.
    fn take(&mut self, read: &ShownRead, mut event: StoredEvent) -> Result<usize> {
        let precedence = event.header().precedence();
        let mut cells = match step::arrival(self.floor, precedence, event.operation) {
            Arrival::Ignore => return Ok(0),
            Arrival::Erase(floor) => {
                self.floor = Some(floor);
                self.held.retain(|_, (held, _)| is_later(Some(floor), *held));
                return Ok(0);
            }
            Arrival::Put(cells) => cells,
        };
        let mut more = self.take_units(read, &mut cells)?;
        let content: Vec<Option<&Value>> = read.columns.iter().map(|column| cells.get(column.as_str())).collect();
        let content = bincode::serialize(&content).map_err(|error| {
            Anomaly::from_code(crate::errors::CORRUPT_PAGE, format!("A row of {} holds a cell without an encoding: {error}", read.table))
        })?;
        event.operation = StoredOperation::Put(cells);
        match self.held.get_mut(&content) {
            Some(held) => step::keep_newest(held, precedence, event),
            None => {
                more = step::charge(more, true, content.len(), event_bytes(&event)?);
                self.held.insert(content, (precedence, event));
            }
        }
        Ok(more)
    }

    fn into_shown(self) -> Shown {
        let mut versions: Vec<_> = self.held.into_values().collect();
        versions.sort_by_key(|(precedence, _)| std::cmp::Reverse(*precedence));
        Shown { versions: versions.into_iter().map(|(_, event)| event).collect(), units: self.units, lacks: BTreeSet::new() }
    }
}

impl Reader<'_> {
    /// Answers `read` from the row's whole history, and holds only the answer.
    pub(super) async fn shown(&self, read: &ShownRead, charge: &mut Charge<'_>) -> Result<Shown> {
        let units = unit_columns(&read.table).iter().map(|column| (*column).to_owned());
        let columns: BTreeSet<String> = read.columns.iter().cloned().chain(units).chain([SystemColumn::WrittenBasis.name().to_owned()]).collect();
        let columns: Vec<String> = columns.into_iter().collect();
        let mut newest = Newest::default();
        let mut aside = AsideCells::default();
        self.visit_judged(&read.table, EventSelection::Span(read.iid, read.iid), Some(&columns), None, None, Some(&mut aside), |_, row| {
            let Ok(event) = row else { return Ok(()) };
            charge.hold(newest.take(read, event)?)
        }).await?;
        Ok(Shown { lacks: aside.columns(), ..newest.into_shown() })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};
    use rtdb_value::time::Interval;

    use super::*;

    const ROW: Iid = Iid([0x42; 16]);

    fn version(at: u64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            origin: None, entity_key: None, iid: ROW, commit_position: 0, recency: None,
            position: Some(EventPosition { transaction: TxId(at as i64), ordinal: 0 }), system_from: Timestamp(at as i64),
            valid_time: Interval::ALL, operation,
        }
    }

    fn put(at: u64, label: &[u8]) -> StoredEvent {
        version(at, StoredOperation::Put(StructFields::from([("label".into(), Value::Binary(label.to_vec()))])))
    }

    fn shown(events: &[StoredEvent]) -> Vec<StoredEvent> {
        let read = ShownRead { table: TableRef::new("app", "rows"), iid: ROW, columns: ["label".to_owned()].into() };
        let mut newest = Newest::default();
        for event in events { newest.take(&read, event.clone()).unwrap(); }
        newest.into_shown().versions
    }

    #[test]
    fn a_long_history_is_answered_by_the_newest_version_of_each_content_in_any_order_of_its_sources() {
        let mut events: Vec<_> = (0..1_000).map(|at| put(at, if at % 3 == 0 { b"a" } else { b"b" })).collect();
        events.push(version(1_000, StoredOperation::DELETE));
        let expected = [put(999, b"a"), put(998, b"b")];
        assert_eq!(shown(&events), expected);
        events.reverse();
        assert_eq!(shown(&events), expected);
        events.rotate_left(400);
        assert_eq!(shown(&events), expected);
    }

    #[test]
    fn nothing_at_or_below_an_erase_of_the_row_is_shown() {
        let mut events = vec![put(1, b"gone"), version(2, StoredOperation::Erase), put(3, b"stands"), put(0, b"stands")];
        for _ in 0..events.len() {
            events.rotate_left(1);
            assert_eq!(shown(&events), [put(3, b"stands")]);
        }
    }

    #[test]
    fn an_erase_at_the_same_commit_keeps_only_later_ordinals_in_any_order() {
        let mut after = put(7, b"same");
        after.position.as_mut().unwrap().ordinal = 2;
        let mut erased = version(7, StoredOperation::Erase);
        erased.position.as_mut().unwrap().ordinal = 1;
        let mut tied = put(7, b"tied");
        tied.position = erased.position;
        let mut events = [put(7, b"same"), after.clone(), tied, erased, version(8, StoredOperation::Redacted)];
        for _ in 0..events.len() {
            events.rotate_left(1);
            assert_eq!(shown(&events), [after.clone()]);
        }
    }

    #[test]
    fn duplicate_content_updates_its_witness_without_a_second_charge() {
        let read = ShownRead { table: TableRef::new("app", "rows"), iid: ROW, columns: ["label".to_owned()].into() };
        let mut newest = Newest::default();
        assert!(newest.take(&read, put(1, b"a")).unwrap() > 0);
        assert_eq!(newest.take(&read, put(3, b"a")).unwrap(), 0);
        assert_eq!(newest.take(&read, put(2, b"a")).unwrap(), 0);
        assert_eq!(newest.into_shown().versions, [put(3, b"a")]);
        assert_eq!(step::charge(1, true, usize::MAX, 1), usize::MAX);
        assert_eq!(step::charge(1, true, 1, usize::MAX), usize::MAX);
        assert_eq!(step::charge(1, false, usize::MAX, usize::MAX), 1);
    }

    #[test]
    fn a_version_without_the_column_is_a_content_of_its_own() {
        let bare = version(1, StoredOperation::Put(StructFields::new()));
        assert_eq!(shown(&[bare.clone(), put(2, b"a")]), [put(2, b"a"), bare]);
    }
}
