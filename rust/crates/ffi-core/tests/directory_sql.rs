mod common;

fn abi() -> &'static rtdb_ffi_core::RtdbEmbeddedAbi { sql_abi().directory }

use common::*;
use rtdb_ffi_core::sql_abi;

fn select(database: u64, source: &str) -> u64 {
    let (mut cursor, mut error) = (0, 0);
    done(unsafe { (sql_abi().query)(database, given(source), &mut cursor, &mut error) }, error);
    cursor
}

#[test]
fn sql_reads_the_directory_through_its_arrow_cursors() {
    let directory = tempfile::tempdir().unwrap();
    let database = open(&directory.path().join("notes"));
    assert_eq!(database >> 56, 0xDD);
    seed(database, &[(1, "one"), (2, "two")]);
    let rows = select(database, "SELECT * FROM app.notes");
    assert_eq!(rows >> 56, 0xDD);
    assert_eq!(texts(&next(rows).unwrap().0), ["one", "two"]);
    assert!(next(rows).is_none());
    release(rows);
    let count = select(database, "select count(*) from app.notes;");
    let (rows, _) = next(count).unwrap();
    assert_eq!(rows.column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().value(0), 2);
    assert!(next(count).is_none());
    release(count);
    release(database);
}

#[test]
fn a_clause_that_cannot_be_executed_is_never_discarded() {
    let directory = tempfile::tempdir().unwrap();
    let database = open(&directory.path().join("notes"));
    for sql in [
        "SELECT * FROM app.notes WHERE false",
        "SELECT * FROM app.notes LIMIT 1",
        "SELECT count(text) FROM app.notes",
        "SELECT count(*) FILTER (WHERE false) FROM app.notes",
        "SELECT * FROM app.notes, app.others",
        "SELECT * FROM app.notes; SELECT * FROM app.others",
    ] {
        let (mut cursor, mut error) = (42, 0);
        let status = unsafe { (sql_abi().query)(database, given(sql), &mut cursor, &mut error) };
        assert_eq!((status, cursor), (REFUSED, 0), "{sql}");
        release(error);
    }
    release(database);
}
