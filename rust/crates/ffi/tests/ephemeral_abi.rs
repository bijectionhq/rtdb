//! C ABI v2 integration tests for `rtdb-ffi` (Pass O §3.1, §3.3, N25, N27): exercises the ephemeral in-memory entry
//! point (`database_open_ephemeral`) over `MemoryMedia::new(system_effects)`.

use rtdb_ffi::{RtdbAbi, RtdbSlice, rtdb_abi_v2};

fn checked(abi: &RtdbAbi, status: i32, error: u64) {
    if status != 0 {
        let mut bytes = RtdbSlice { data: std::ptr::null(), length: 0 };
        let mut diagnostic = 0;
        assert_eq!(unsafe { (abi.error_bytes)(error, &mut bytes, &mut diagnostic) }, 0);
        let decoded = rtdb_wire::error_codec::decode_error_bytes(unsafe {
            std::slice::from_raw_parts(bytes.data, bytes.length)
        }).unwrap();
        assert_eq!(unsafe { (abi.release)(error, &mut diagnostic) }, 0);
        panic!("{decoded}");
    }
    assert_eq!(error, 0);
}

#[test]
fn ephemeral_database_opens_runs_sql_and_closes_over_c_abi() {
    let abi: &RtdbAbi = unsafe { &*rtdb_abi_v2() };
    assert_eq!(abi.major, 2);
    assert_eq!(abi.size, std::mem::size_of::<RtdbAbi>());

    let db_name = b"ephemeral-db";
    let mut database: u64 = 0;
    let mut error: u64 = 0;
    let status = unsafe {
        (abi.database_open_ephemeral)(db_name.as_ptr(), db_name.len(), 256 << 20, &mut database, &mut error)
    };
    assert_eq!(status, 0, "database_open_ephemeral failed with error handle {error}");
    assert_ne!(database, 0);
    assert_eq!(error, 0);

    let app_name = b"rtdb-ffi-test";
    let user = b"test";
    let mut session: u64 = 0;
    let status = unsafe {
        (abi.session_open)(
            database,
            db_name.as_ptr(), db_name.len(),
            app_name.as_ptr(), app_name.len(),
            0, // Trust
            user.as_ptr(), user.len(),
            std::ptr::null(), 0,
            &mut session,
            &mut error,
        )
    };
    assert_eq!(status, 0, "session_open failed with error handle {error}");
    assert_ne!(session, 0);

    let sql = b"SELECT 1 AS one";
    let mut statement: u64 = 0;
    let status = unsafe {
        (abi.statement_new)(session, sql.as_ptr(), sql.len(), 0, &mut statement, &mut error)
    };
    assert_eq!(status, 0);

    let mut operation: u64 = 0;
    assert_eq!(unsafe { (abi.operation_new)(session, &mut operation, &mut error) }, 0);
    let mut cursor: u64 = 0;
    let status = unsafe { (abi.statement_query)(statement, operation, &mut cursor, &mut error) };
    assert_eq!(status, 0);
    assert_ne!(cursor, 0);

    assert_eq!(unsafe { (abi.close)(cursor, &mut error) }, 0);
    assert_eq!(unsafe { (abi.release)(cursor, &mut error) }, 0);
    assert_eq!(unsafe { (abi.release)(operation, &mut error) }, 0);
    assert_eq!(unsafe { (abi.close)(statement, &mut error) }, 0);
    assert_eq!(unsafe { (abi.release)(statement, &mut error) }, 0);
    assert_eq!(unsafe { (abi.close)(session, &mut error) }, 0);
    assert_eq!(unsafe { (abi.release)(session, &mut error) }, 0);
    checked(abi, unsafe { (abi.close)(database, &mut error) }, error);
    assert_eq!(unsafe { (abi.release)(database, &mut error) }, 0);
}

#[test]
fn ephemeral_database_refuses_zero_memory_budget_with_protobuf_error() {
    let abi: &RtdbAbi = unsafe { &*rtdb_abi_v2() };
    let db_name = b"ephemeral-db";
    let mut database: u64 = 0;
    let mut error: u64 = 0;
    let status = unsafe {
        (abi.database_open_ephemeral)(db_name.as_ptr(), db_name.len(), 0, &mut database, &mut error)
    };
    assert_eq!(status, 1);
    assert_eq!(database, 0);
    assert_ne!(error, 0);

    let mut slice = RtdbSlice { data: std::ptr::null(), length: 0 };
    let mut bytes_err: u64 = 0;
    assert_eq!(unsafe { (abi.error_bytes)(error, &mut slice, &mut bytes_err) }, 0);
    assert!(!slice.data.is_null());
    assert!(slice.length > 0);
    assert_eq!(unsafe { (abi.release)(error, &mut bytes_err) }, 0);
}
