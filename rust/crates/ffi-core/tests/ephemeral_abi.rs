//! SQL over a database that lives in memory, through the table.

mod common;

fn abi() -> &'static rtdb_ffi_core::RtdbAbi { unsafe { &*rtdb_ffi_core::ephemeral_abi() } }

use arrow_array::Array as _;
use common::*;

#[test]
fn an_ephemeral_database_runs_sql_and_closes() {
    let (mut database, mut session, mut statement, mut operation, mut cursor, mut error) = (0, 0, 0, 0, 0, 0);
    done(unsafe { (abi().database_open_ephemeral)(given("ephemeral"), 256 << 20, &mut database, &mut error) }, error);
    done(unsafe { (abi().session_open)(database, given("ephemeral"), given("rtdb-ffi-test"), &mut session, &mut error) }, error);
    done(unsafe { (abi().operation_new)(session, &mut operation, &mut error) }, error);
    done(unsafe { (abi().statement_new)(session, given("SELECT 1 AS one"), 0, &mut statement, &mut error) }, error);
    done(unsafe { (abi().statement_query)(statement, operation, &mut cursor, &mut error) }, error);
    let (rows, schema) = next(cursor).unwrap();
    assert_eq!((rows.len(), schema.field(0).name().as_str()), (1, "one"));
    assert!(next(cursor).is_none());

    let mut out = 0;
    let status = unsafe { (abi().write_open)(database, NOTHING, &mut out, &mut error) };
    refused(status, error, "wrong_handle");
    close(database);
    let status = unsafe { (abi().operation_new)(session, &mut out, &mut error) };
    refused(status, error, "rtdb.ffi/closed");
    for handle in [cursor, operation, statement, session, database] { release(handle); }
}

#[test]
fn a_database_without_memory_is_refused() {
    let (mut database, mut error) = (7, 0);
    let status = unsafe { (abi().database_open_ephemeral)(given("ephemeral"), 0, &mut database, &mut error) };
    assert_eq!(database, 0);
    refused(status, error, "rtdb.ffi/invalid-argument");
}
