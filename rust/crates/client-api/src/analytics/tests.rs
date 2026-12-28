use std::{collections::VecDeque, sync::{Arc, Mutex}};

use futures::{StreamExt, executor::block_on};
use rtdb_typed_model::filter::ValidSelect;
use rtdb_schema::errors::{READ_PAGE_BYTES, read_page_bytes_exceeded};
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::coord::Cut;
use rtdb_value::timestamp::Timestamp;

use super::*;

/// Answers from a script, and keeps what it was asked for.
struct Script {
    answers: Mutex<VecDeque<Result<Fetched, Anomaly>>>,
    asked: Mutex<Vec<(u32, Option<Keyset>)>>,
}

impl Script {
    fn of(answers: impl IntoIterator<Item = Result<Fetched, Anomaly>>) -> Self {
        Self { answers: Mutex::new(answers.into_iter().collect()), asked: Mutex::default() }
    }

    fn read(&self, page_rows: u32) -> Vec<Result<Version, Anomaly>> {
        let scan = ArrowScan { page_rows, ..scan() };
        block_on(read_arrow_stream(self, scan).map(|page| page.map(|page| page.cut.basis.version())).collect())
    }
}

#[async_trait]
impl AnalyticalReader for Script {
    async fn arrow_page(&self, _: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        self.asked.lock().unwrap().push((rows, after.cloned()));
        self.answers.lock().unwrap().pop_front().unwrap()
    }
}

fn scan() -> ArrowScan {
    let table = TableName { schema: "app".into(), name: "items".into() };
    let predicate = Predicate { table, partition_in: Default::default(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None };
    ArrowScan::of(Version(9), predicate, Projection::All)
}

fn key(byte: u8) -> Keyset { Keyset(vec![Value::Binary(vec![byte])]) }

fn fetched(at: u64, resume: Option<Keyset>) -> Result<Fetched, Anomaly> {
    let cut = crate::Cut { basis: Cut::new([7; 16], at), timestamp: Timestamp(4) };
    Ok(Fetched::Page { page: ArrowPage { cut, batches: Vec::new() }, resume })
}

fn too_large() -> Result<Fetched, Anomaly> { Ok(Fetched::TooLarge(read_page_bytes_exceeded(10))) }

#[test]
fn a_page_that_is_too_large_is_asked_for_again_at_the_same_cursor_with_half_its_rows() {
    let source = Script::of([fetched(9, Some(key(1))), too_large(), too_large(), fetched(9, Some(key(2))), fetched(9, None)]);
    assert_eq!(source.read(8), [Ok(Version(9)), Ok(Version(9)), Ok(Version(9))]);
    assert_eq!(*source.asked.lock().unwrap(), [(8, None), (8, Some(key(1))), (4, Some(key(1))), (2, Some(key(1))), (2, Some(key(2)))]);
}

#[test]
fn one_row_that_is_too_large_ends_the_stream() {
    let source = Script::of([too_large(), too_large()]);
    let read = source.read(2);
    assert!(matches!(read.as_slice(), [Err(anomaly)] if anomaly.code.name == READ_PAGE_BYTES.name), "{read:?}");
}

#[test]
fn another_cut_or_a_cursor_that_stands_still_ends_the_stream() {
    for answers in [vec![fetched(8, None)], vec![fetched(9, Some(key(1))), fetched(9, Some(key(1)))]] {
        let source = Script::of(answers);
        let read = source.read(0);
        assert!(read.last().is_some_and(Result::is_err), "{read:?}");
        assert!(source.answers.lock().unwrap().is_empty());
    }
}

#[test]
fn a_shared_source_can_be_read_through_its_pointer() {
    let source: Arc<dyn AnalyticalReader> = Arc::new(Script::of([fetched(9, None)]));
    assert_eq!(block_on(read_arrow_stream(&*source, scan()).count()), 1);
}

#[test]
fn a_cursor_of_a_scan_is_a_key_and_at_most_a_valid_time_and_keeps_its_shape() {
    let keyset = |values: &[Value]| Keyset(values.to_vec());
    let (one, two) = (Value::Binary(vec![1]), Value::Binary(vec![2]));
    let time = Value::Timestamp;
    for next in [vec![], vec![Value::Binary(vec![])], vec![Value::Id(vec![1])], vec![one.clone(), Value::Int64(0)], vec![one.clone(), time(0), time(0)]] {
        assert!(!advances(None, &keyset(&next)), "{next:?}");
    }
    let plain = keyset(&[one.clone()]);
    let timed = keyset(&[one.clone(), time(i64::MIN)]);
    assert!(advances(None, &plain) && advances(None, &timed));
    assert!(advances(Some(&plain), &keyset(&[two.clone()])));
    assert!(advances(Some(&timed), &keyset(&[one, time(0)])));
    assert!(!advances(Some(&keyset(&[two.clone()])), &plain));
    assert!(!advances(Some(&plain), &keyset(&[two.clone(), time(0)])));
    assert!(!advances(Some(&timed), &keyset(&[two])));
}

#[test]
fn only_a_limit_that_fewer_rows_can_meet_asks_again() {
    assert!(matches!(Fetched::refused(read_page_bytes_exceeded(10)), Ok(Fetched::TooLarge(_))));
    assert!(Fetched::refused(crate::invalid("no table")).is_err());
}
