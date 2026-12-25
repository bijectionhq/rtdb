use rtdb_value::ordered::StructFields;
use std::sync::{Arc, Barrier};
use arrow_array::{Array, Int64Array, RecordBatch, StructArray, ffi::from_ffi};
use arrow_schema::{DataType, Field, Schema};
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::MemoryBudget;
use super::*;

fn abi() -> &'static RtdbAbi {
    unsafe { &*rtdb_abi_v6() }
}

fn imported_row(arguments: &rtdb_session::UploadedSqlArguments, row: usize) -> Vec<rtdb_value::value::Value> {
    let batch = arguments.single_page().unwrap().as_record_batch();
    arguments.types().iter().zip(batch.schema_ref().fields().iter().zip(batch.columns()))
        .map(|(ty, (field, array))| rtdb_columnar::read_value_as(ty, field, array.as_ref(), row).unwrap())
        .collect()
}

#[track_caller]
fn ok(status: i32, error: u64) {
    if status != 0 {
        let message = match handles::get(error) { Ok(Handle::Error(error)) => error.error.to_string(), _ => "diagnostic unavailable".into() };
        let _ = handles::release(error);
        panic!("{message}");
    }
    assert_eq!(error, 0);
}

fn incorrect(status: i32, error: u64, code: &str) { incorrect_anomaly(status, error, code); }

fn incorrect_anomaly(status: i32, error: u64, code: &str) -> rtdb_value::error::Anomaly {
    let anomaly = diagnostic(status, error);
    assert_eq!(anomaly.category(), rtdb_value::error::AnomalyCategory::Incorrect);
    assert_eq!(anomaly.code.name, code);
    anomaly
}

fn diagnostic(status: i32, error: u64) -> rtdb_value::error::Anomaly {
    assert_eq!(status, 1);
    let Handle::Error(diagnostic) = handles::get(error).unwrap() else { panic!("expected diagnostic") };
    handles::release(error).unwrap();
    (*diagnostic.error).clone()
}

fn memory_exhausted(status: i32, error: u64) -> rtdb_value::error::Anomaly {
    use rtdb_value::error::{BusyKind, Kind};
    let anomaly = diagnostic(status, error);
    assert_eq!(anomaly.kind, Kind::Busy(BusyKind::ResourceExhausted));
    assert_eq!(anomaly.code.name, "rtdb/memory-budget-exceeded");
    anomaly
}

struct Native { database: u64, session: u64, retained: Vec<u64>, name: String, _identity: Option<CellIdentity> }

#[test]
fn abi_v6_table_reports_major_size_and_non_null_entries() {
    let table = abi();
    assert_eq!(table.major, 6);
    assert_eq!(table.size, std::mem::size_of::<RtdbAbi>());
    assert_eq!(rtdb_abi_v6(), table as *const RtdbAbi);
}

#[test]
fn a_node_reports_the_listeners_its_configuration_binds() {
    let native = Native::open();
    let mut error = 0;
    let port = |function: unsafe extern "C" fn(u64, *mut i32, *mut u64) -> i32| {
        let (mut port, mut error) = (0, 0);
        ok(unsafe { function(native.database, &mut port, &mut error) }, error);
        port
    };
    let pgwire = port(abi().database_pgwire_port);
    assert!(pgwire > 0, "a node serving pgwire reports where its clients reach it");
    let (mut host_bytes, mut length) = ([0u8; 64], 0usize);
    ok(unsafe { (abi().database_pgwire_client_host)(native.database, host_bytes.as_mut_ptr(), host_bytes.len(), &mut length, &mut error) }, error);
    let host: std::net::IpAddr = std::str::from_utf8(&host_bytes[..length]).unwrap().parse().unwrap();
    assert!(std::net::TcpStream::connect((host, pgwire as u16)).is_ok());
    let flight = port(abi().database_flight_sql_port);
    assert!(flight == -1 || std::net::TcpStream::connect((host, flight as u16)).is_ok());
    ok(unsafe { (abi().close)(native.database, &mut error) }, error);
    for read_port in [abi().database_pgwire_port, abi().database_flight_sql_port] {
        let mut closed_port = 0;
        let status = unsafe { read_port(native.database, &mut closed_port, &mut error) };
        incorrect(status, error, "rtdb.ffi/closed");
    }
    let status = unsafe { (abi().database_pgwire_client_host)(native.database, host_bytes.as_mut_ptr(), host_bytes.len(), &mut length, &mut error) };
    incorrect(status, error, "rtdb.ffi/closed");
}

#[test]
fn an_attached_database_takes_sql_writes_and_reads_them_back_until_its_region_closes() {
    let mut native = Native::open();
    let operation = native.operation();
    let insert = native.statement("INSERT INTO docs (_id, v) VALUES (1, 'one'), (2, 'two')");
    let mut affected = 0;
    let mut error = 0;
    ok(unsafe { (abi().statement_update)(insert, operation, &mut affected, &mut error) }, error);
    let count = native.statement("SELECT COUNT(*) AS n FROM docs");
    assert_eq!(native.query_value(count, operation), rtdb_value::value::Value::I64(2));
    let read = native.statement("SELECT v FROM docs WHERE _id = 2");
    assert_eq!(native.query_value(read, operation), rtdb_value::value::Value::Utf8("two".into()));

    let mut status = 0;
    ok(unsafe { (abi().database_catalog_status)(native.database, &mut status, &mut error) }, error);
    let mut view = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { (abi().bytes)(status, &mut view, &mut error) }, error);
    let status_text = String::from_utf8(unsafe { std::slice::from_raw_parts(view.data, view.length) }.to_vec()).unwrap();
    assert!(status_text.contains(&native.catalog()), "the status names the attached database by its catalog name: {status_text}");
    ok(unsafe { (abi().release)(status, &mut error) }, error);

    let mut session = 0;
    let other = b"not-attached";
    let app = b"ffi-test";
    let refused = unsafe {
        (abi().session_open)(
            native.database, other.as_ptr(), other.len(), app.as_ptr(), app.len(),
            0, std::ptr::null(), 0, std::ptr::null(), 0, &mut session, &mut error,
        )
    };
    let refusal = diagnostic(refused, error);
    assert_eq!(refusal.code, rtdb_auth::errors::DATABASE_NOT_GRANTED);
    assert_eq!(refusal.message.as_deref(), Some("The database is not available to this reader"));

    let empty_app = unsafe {
        (abi().session_open)(
            native.database, native.name.as_ptr(), native.name.len(), b"".as_ptr(), 0,
            0, std::ptr::null(), 0, std::ptr::null(), 0, &mut session, &mut error,
        )
    };
    incorrect(empty_app, error, "rtdb.ffi/invalid-argument");

    let empty_db = unsafe {
        (abi().session_open)(
            native.database, b"".as_ptr(), 0, app.as_ptr(), app.len(),
            0, std::ptr::null(), 0, std::ptr::null(), 0, &mut session, &mut error,
        )
    };
    incorrect(empty_db, error, "rtdb.ffi/invalid-argument");

    ok(unsafe { (abi().close)(native.database, &mut error) }, error);
    let mut fresh = 0;
    let closed = unsafe { (abi().operation_new)(native.session, &mut fresh, &mut error) };
    incorrect(closed, error, "rtdb.ffi/closed");
}

#[test]
fn a_database_attached_again_by_name_serves_what_it_was_written() {
    let name = {
        let mut native = Native::open();
        let operation = native.operation();
        let insert = native.statement("INSERT INTO docs (_id, v) VALUES (1, 'kept')");
        let (mut affected, mut error) = (0, 0);
        ok(unsafe { (abi().statement_update)(insert, operation, &mut affected, &mut error) }, error);
        native.name.clone()
    };
    let mut again = Native::attach(&name);
    let operation = again.operation();
    let read = again.statement("SELECT v FROM docs WHERE _id = 1");
    assert_eq!(again.query_value(read, operation), rtdb_value::value::Value::Utf8("kept".into()));
}

#[test]
fn structured_commit_keeps_the_abort_after_the_session_closes() {
    let mut native = Native::open_ephemeral();
    let operation = native.operation();
    let mut error = 0;
    let mut result = RtdbCommitResult::default();
    ok(unsafe { (abi().session_commit_result)(native.session, operation, 0, &mut result, &mut error) }, error);
    assert_eq!(result.kind, 0);
    assert_eq!(result.diagnostic, 0);

    let expiry = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() + 300;
    let rw = rtdb_wire::session::v1::TxnCharacteristics {
        access: Some(rtdb_wire::session::v1::txn_characteristics::Access::ReadWrite(
            rtdb_wire::session::v1::ReadWriteCharacteristics {
                key: Some(rtdb_wire::session::v1::ClientKey {
                    horizon_micros: i64::try_from(expiry).unwrap() * 1_000_000,
                    key_nonce: b"structured-commit".to_vec(),
                }),
            },
        )),
    }
    .encode_to_vec();
    let mut affected = 0;
    for (sql, kind) in [
        ("INSERT INTO docs (_id, v) VALUES (1, 'original')", 2),
        ("INSERT INTO docs (_id, v) VALUES (2, 'different')", 3),
    ] {
        ok(unsafe {
            (abi().session_configure)(native.session, operation, std::ptr::null(), 0, rw.as_ptr(), rw.len(), &mut error)
        }, error);
        let statement = native.statement(sql);
        ok(unsafe { (abi().statement_update)(statement, operation, &mut affected, &mut error) }, error);
        ok(unsafe { (abi().session_commit_result)(native.session, operation, 0, &mut result, &mut error) }, error);
        assert_eq!(result.kind, kind);
    }
    assert_ne!(result.diagnostic, 0);
    ok(unsafe { (abi().close)(native.database, &mut error) }, error);

    let mut slice = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { (abi().error_bytes)(result.diagnostic, &mut slice, &mut error) }, error);
    let decoded = rtdb_wire::error_codec::decode_error_bytes(unsafe {
        std::slice::from_raw_parts(slice.data, slice.length)
    }).unwrap();
    assert_eq!(decoded.kind, rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict));
    assert_eq!(decoded.code, decoded.kind.code(), "no code name crosses the ABI");
    ok(unsafe { (abi().release)(result.diagnostic, &mut error) }, error);
}

#[test]
fn a_principal_is_bound_to_its_region_and_a_session_retains_it() {
    let native = Native::open_ephemeral();
    let other = Native::open_ephemeral();
    let mut error = 0;
    let mut principal = 0;
    let user = b"rtdb";
    let app = b"ffi-test";
    ok(unsafe { (abi().database_authenticate)(native.database, 0, std::ptr::null(), 0, std::ptr::null(), 0, std::ptr::null(), 0, &mut principal, &mut error) }, error);
    let name = native.name.as_bytes();
    let mut session = 0;
    let status = unsafe { (abi().session_open_as)(other.database, name.as_ptr(), name.len(), app.as_ptr(), app.len(), principal, &mut session, &mut error) };
    incorrect(status, error, "rtdb.ffi/invalid-argument");
    assert_eq!(session, 0);
    ok(unsafe { (abi().session_open_as)(native.database, name.as_ptr(), name.len(), app.as_ptr(), app.len(), principal, &mut session, &mut error) }, error);
    ok(unsafe { (abi().release)(principal, &mut error) }, error);

    let mut identity = 0;
    ok(unsafe { (abi().session_user_id)(session, &mut identity, &mut error) }, error);
    let mut value = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { (abi().bytes)(identity, &mut value, &mut error) }, error);
    assert_eq!(unsafe { std::slice::from_raw_parts(value.data, value.length) }, user);
    ok(unsafe { (abi().release)(identity, &mut error) }, error);
    ok(unsafe { (abi().close)(session, &mut error) }, error);
    ok(unsafe { (abi().release)(session, &mut error) }, error);
}

#[test]
fn a_supplied_root_name_cannot_open_an_ffi_session_in_either_world() {
    let absent = Native::open_ephemeral();
    let present = Native::open_ephemeral();
    let name = present.name.as_bytes();
    let app = b"ffi-test";
    let user = b"rtdb";
    let wire_refusal = |status, error| {
        assert_eq!(status, 1);
        let mut bytes = RtdbSlice { data: std::ptr::null(), length: 0 };
        let mut inner_error = 0;
        ok(unsafe { (abi().error_bytes)(error, &mut bytes, &mut inner_error) }, inner_error);
        let data = unsafe { std::slice::from_raw_parts(bytes.data, bytes.length) }.to_vec();
        ok(unsafe { (abi().release)(error, &mut inner_error) }, inner_error);
        data
    };

    let mut replies = Vec::new();
    for world in [&absent, &present] {
        let region = Arc::clone(&handles::database(world.database).unwrap().0);
        let before = region.catalog_lookup_count();
        let (mut principal, mut error) = (0, 0);
        let status = unsafe {
            (abi().database_authenticate)(world.database, 1, user.as_ptr(), user.len(), std::ptr::null(), 0,
                std::ptr::null(), 0, &mut principal, &mut error)
        };
        assert_eq!(principal, 0);
        let authenticate = wire_refusal(status, error);

        let (mut session, mut error) = (0, 0);
        let status = unsafe {
            (abi().session_open)(world.database, name.as_ptr(), name.len(), app.as_ptr(), app.len(), 1,
                user.as_ptr(), user.len(), std::ptr::null(), 0, &mut session, &mut error)
        };
        assert_eq!(session, 0);
        replies.push((authenticate, wire_refusal(status, error)));
        assert_eq!(region.catalog_lookup_count(), before);
    }
    assert_eq!(replies[0], replies[1]);
    let refusal = rtdb_wire::error_codec::decode_error_bytes(&replies[0].0).unwrap();
    assert_eq!(refusal.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));

    let region = Arc::clone(&handles::database(present.database).unwrap().0);
    let before = region.catalog_lookup_count();
    let (mut session, mut error) = (0, 0);
    ok(unsafe {
        (abi().session_open)(present.database, name.as_ptr(), name.len(), app.as_ptr(), app.len(), 0,
            std::ptr::null(), 0, std::ptr::null(), 0, &mut session, &mut error)
    }, error);
    assert_eq!(region.catalog_lookup_count(), before + 1);
    ok(unsafe { (abi().close)(session, &mut error) }, error);
    ok(unsafe { (abi().release)(session, &mut error) }, error);
}

#[test]
fn typed_statement_schema_borrows_fields_by_position_and_exports_independent_metadata() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT ? AS a, ? AS b");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
    let uri = Field::new("same", DataType::Utf8, true).with_metadata([
        (rtdb_columnar::EXTENSION_NAME_KEY.into(), rtdb_columnar::ExtensionType::Uri.name().into()),
        (rtdb_columnar::EXTENSION_METADATA_KEY.into(), String::new()),
    ].into());
    let fields = Schema::new(vec![Field::new("same", DataType::Int64, false), uri.clone()]);
    let parameters = FFI_ArrowSchema::try_from(&fields).unwrap();
    let missing = FFI_ArrowSchema::try_from(&Schema::empty()).unwrap();
    let mut out = FFI_ArrowSchema::empty();
    let status = unsafe { (abi().statement_schema_with_parameters)(statement, operation, &missing, &mut out, &mut error) };
    incorrect(status, error, "rtdb.session/parameter-count-mismatch");
    assert!(missing.release.is_some());
    assert!(out.release.is_none());

    ok(unsafe { (abi().statement_schema_with_parameters)(statement, operation, &parameters, &mut out, &mut error) }, error);
    assert!(parameters.release.is_some());
    assert_eq!(Schema::try_from(&parameters).unwrap(), fields);
    drop(parameters);
    drop(native);

    let schema = Schema::try_from(&out).unwrap();
    assert_eq!(schema.field(0), &Field::new("a", DataType::Int64, false));
    assert_eq!(schema.field(1), &uri.with_name("b"));
}

#[test]
fn embedded_c_abi_preserves_window_binding_and_public_result_fields() {
    let mut native = Native::open_ephemeral();
    let operation = native.operation();
    let statement = native.statement("SELECT RANK() OVER (ORDER BY missing)");
    let mut error = 0;
    let status = unsafe { (abi().statement_prepare)(statement, operation, &mut error) };
    let anomaly = diagnostic(status, error);
    assert_eq!(anomaly.code.name, "rtdb.sql/sql-unsupported");
    assert_eq!(anomaly.message.as_deref(), Some("Window function rank"));

    native.set_sql(statement, "SELECT id, ROW_NUMBER() OVER (ORDER BY id + 1) AS rn FROM (VALUES (2), (1)) AS t(id) ORDER BY rn");
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
    let mut reported = FFI_ArrowSchema::empty();
    ok(unsafe { (abi().statement_schema)(statement, operation, 0, &mut reported, &mut error) }, error);
    let reported = Schema::try_from(&reported).unwrap();
    let fields = reported.fields().iter().map(|field| (field.name().as_str(), field.data_type())).collect::<Vec<_>>();
    assert_eq!(fields, [("id", &DataType::Int64), ("rn", &DataType::Int64)]);

    let cursor = native.query(statement, operation);
    let mut rows = Vec::new();
    loop {
        let mut array = FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        let mut present = 0;
        ok(unsafe { (abi().cursor_next)(cursor, &mut array, &mut schema, &mut present, &mut error) }, error);
        if present == 0 { break; }
        assert_eq!(Schema::try_from(&schema).unwrap(), reported);
        let batch = StructArray::from(unsafe { from_ffi(array, &schema) }.unwrap());
        let id = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let rn = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        rows.extend((0..batch.len()).map(|row| (id.value(row), rn.value(row))));
    }
    assert_eq!(rows, [(1, 1), (2, 2)]);
}

#[test]
fn error_bytes_round_trips_rtdb_error_v1_protobuf_without_sqlstate_or_transit() {
    let anomaly = Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.ffi/test-error",
            rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Overloaded(rtdb_value::error::Overload::Connections)),
        ),
        "échec",
    )
    .with_retry_after(std::time::Duration::from_millis(250));
    let original = handles::diagnostic(anomaly);
    assert_ne!(original, 1);
    let mut retained = 0;
    let mut error = 0;
    ok(unsafe { (abi().retain)(original, &mut retained, &mut error) }, error);
    handles::release(original).unwrap();
    let mut slice = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { (abi().error_bytes)(retained, &mut slice, &mut error) }, error);
    assert!(!slice.data.is_null());
    let decoded = rtdb_wire::error_codec::decode_error_bytes(unsafe {
        std::slice::from_raw_parts(slice.data, slice.length)
    }).unwrap();
    assert_eq!(decoded.code, decoded.kind.code(), "no code name crosses the ABI");
    assert_eq!(decoded.message.as_deref(), Some("échec"));
    assert_eq!(decoded.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Overloaded(rtdb_value::error::Overload::Connections)));
    assert_eq!(decoded.retry_after(), Some(std::time::Duration::from_millis(250)));
    handles::release(retained).unwrap();

    // Emergency handle 1 decodes cleanly as typed ResourceExhausted protobuf bytes.
    ok(unsafe { (abi().error_bytes)(1, &mut slice, &mut error) }, error);
    let emergency = rtdb_wire::error_codec::decode_error_bytes(unsafe {
        std::slice::from_raw_parts(slice.data, slice.length)
    }).unwrap();
    assert_eq!(emergency.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
}

#[test]
fn documents_other_than_a_node_are_refused_before_node_resources_open() {
    let document = |process: &str| format!("\
deployment:
  local:
    directory: /var/lib/rtdb
    trust: /var/lib/rtdb/trust.pem
    identity: {{certificate: /var/lib/rtdb/node.pem, privateKey: /var/lib/rtdb/node.key}}
    keepers: {{zones: [euw1-az1], quietMs: 1000}}
    domain: local
    keys: {{directory: /var/lib/rtdb/keys}}
process:
  {process}
");
    let node = document("node: {peer: '[::1]:0', cache: /var/lib/rtdb/cache, quotaBytes: 1024, maxRecordBytes: 64}");
    let name = b"refused";
    let attach = |config: &[u8]| {
        let (mut database, mut error) = (42, 0);
        let status = unsafe { (abi().database_attach)(config.as_ptr(), config.len(), name.as_ptr(), name.len(), 1 << 20, &mut database, &mut error) };
        assert_eq!((status, database), (1, 0));
        let Handle::Error(diagnostic) = handles::get(error).unwrap() else { panic!("expected diagnostic") };
        handles::release(error).unwrap();
        diagnostic
    };
    let limited = node.replace("maxRecordBytes: 64", "maxRecordBytes: 64, memoryLimitBytes: 1");
    let worker = document("worker: {peer: '[::1]:0'}");
    let refused: [(&[u8], &str); 4] = [
        (b"not a document", "configuration document"),
        (br#"["--peer", "127.0.0.1:0"]"#, "configuration document"),
        (limited.as_bytes(), "memoryLimitBytes"),
        (worker.as_bytes(), "node process"),
    ];
    for (config, says) in refused {
        let diagnostic = attach(config);
        assert_eq!(diagnostic.error.code.name, "rtdb.ffi/invalid-argument");
        assert!(diagnostic.error.message.as_deref().is_some_and(|message| message.contains(says)), "{says}");
    }
}

/// The cell the suite's regions join.
/// `RTDB_FFI_CELL` names a JSON array of node configuration documents, one per issued identity, each naming its own listeners.
/// Each open region holds one identity, so the array bounds how many regions can open concurrently.
/// Each node fixture enables insecure local root on loopback.
/// Attaching a fresh name creates a database whose birth grants tenant access to the local root account.
struct Cell { free: std::sync::Mutex<Vec<String>>, returned: std::sync::Condvar }

struct CellIdentity {
    cell: &'static Cell,
    configuration: String,
}

impl Drop for CellIdentity {
    fn drop(&mut self) {
        self.cell.free.lock().unwrap().push(std::mem::take(&mut self.configuration));
        self.cell.returned.notify_one();
    }
}

impl Cell {
    fn get() -> &'static Self {
        static CELL: std::sync::OnceLock<Cell> = std::sync::OnceLock::new();
        CELL.get_or_init(|| {
            let path = std::env::var("RTDB_FFI_CELL").expect("RTDB_FFI_CELL names the cell the ffi suite's regions join");
            let identities: Vec<String> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
            assert!(!identities.is_empty(), "the cell issues the suite at least one identity");
            Cell { free: std::sync::Mutex::new(identities), returned: std::sync::Condvar::new() }
        })
    }

    fn take(&'static self) -> CellIdentity {
        let free = self.free.lock().unwrap();
        let mut free = self.returned.wait_while(free, |free| free.is_empty()).unwrap();
        CellIdentity { cell: self, configuration: free.pop().unwrap() }
    }
}

/// A database name no earlier run of the suite used.
fn fresh_name() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let started = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("ffi-{started}-{}-{}", std::process::id(), NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

impl Native {
    fn open() -> Self { Self::attach(&fresh_name()) }

    fn open_ephemeral() -> Self {
        let name = fresh_name();
        let app = b"ffi-test";
        let (mut database, mut session, mut error) = (0, 0, 0);
        ok(unsafe {
            (abi().database_open_ephemeral)(name.as_ptr(), name.len(), 512 * 1024 * 1024, &mut database, &mut error)
        }, error);
        ok(unsafe {
            (abi().session_open)(database, name.as_ptr(), name.len(), app.as_ptr(), app.len(), 0, std::ptr::null(), 0,
                std::ptr::null(), 0, &mut session, &mut error)
        }, error);
        Self { database, session, retained: Vec::new(), name, _identity: None }
    }

    fn attach(name: &str) -> Self {
        let identity = Cell::get().take();
        let config = identity.configuration.as_bytes();
        let (mut database, mut error) = (0, 0);
        ok(unsafe { (abi().database_attach)(config.as_ptr(), config.len(), name.as_ptr(), name.len(), 512 * 1024 * 1024, &mut database, &mut error) }, error);
        let mut native = Self { database, session: 0, retained: Vec::new(), name: name.to_owned(), _identity: Some(identity) };
        let app = b"ffi-test";
        ok(unsafe { (abi().session_open)(database, name.as_ptr(), name.len(), app.as_ptr(), app.len(), 0, std::ptr::null(), 0, std::ptr::null(), 0, &mut native.session, &mut error) }, error);
        native
    }
    /// The catalog name the node attached this database under.
    fn catalog(&self) -> String { handles::database(self.database).unwrap().0.catalog(&self.name).unwrap().to_owned() }
    /// Reopens the same database as its tenant with an explicit configured grant.
    fn admit_session_rights(&mut self, rights: rtdb_auth::RightSet) {
        use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, ROOT_USERNAME};

        let session = handles::session(self.session).unwrap();
        let region = Arc::clone(&session.region);
        let memory = Arc::clone(region.memory());
        let principal = region.run(move || async move {
            let password = "ffi-fixture-owner";
            let authenticator = Authenticator::open(AuthConfig::UserList {
                users: [(ROOT_USERNAME.into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt(password)?, rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
                rules: vec![MethodRule::any(Method::Password)],
                grants: [(ROOT_USERNAME.into(), [("*".into(), PolicyGrant::rights(rights))].into())].into(),
            }, memory, rtdb_effects::system::monotonic(), None).await?;
            authenticator.verify_password(ROOT_USERNAME, password).await
        }).unwrap();
        let connection = region.server.node().session(self.catalog(), principal).unwrap();
        let session = crate::statement::SessionHandle::new(region, connection, &self.name, "ffi-test").unwrap();
        self.retained.push(self.session);
        self.session = handles::insert(Handle::Session(session)).unwrap();
    }
    fn operation(&mut self) -> u64 {
        let mut out = 0; let mut error = 0;
        ok(unsafe { (abi().operation_new)(self.session, &mut out, &mut error) }, error); self.retained.push(out); out
    }
    fn statement(&mut self, sql: &str) -> u64 {
        let mut out = 0; let mut error = 0;
        ok(unsafe { (abi().statement_new)(self.session, sql.as_ptr(), sql.len(), 0, &mut out, &mut error) }, error); self.retained.push(out); out
    }
    fn set_sql(&self, statement: u64, sql: &str) {
        let mut error = 0;
        ok(unsafe { (abi().statement_set_sql)(statement, sql.as_ptr(), sql.len(), &mut error) }, error);
    }
    fn memory_used(&self) -> usize {
        let mut used = 0;
        let mut error = 0;
        ok(unsafe { (abi().memory_used)(self.database, &mut used, &mut error) }, error);
        used
    }
    fn query(&mut self, statement: u64, operation: u64) -> u64 {
        let mut out = 0; let mut error = 0;
        ok(unsafe { (abi().statement_query)(statement, operation, &mut out, &mut error) }, error); self.retained.push(out); out
    }
    fn query_value(&mut self, statement: u64, operation: u64) -> rtdb_value::value::Value {
        let cursor = self.query(statement, operation);
        let mut array = FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        let mut present = 0;
        let mut error = 0;
        ok(unsafe { (abi().cursor_next)(cursor, &mut array, &mut schema, &mut present, &mut error) }, error);
        assert_eq!(present, 1);
        let rows = StructArray::from(unsafe { from_ffi(array, &schema) }.unwrap());
        assert_eq!(rows.len(), 1);
        let field = Field::try_from(schema.child(0)).unwrap();
        rtdb_columnar::read_value(&field, rows.column(0).as_ref(), 0).unwrap()
    }
}

#[test]
fn native_attach_returns_the_scope_of_the_open_database() {
    let name = fresh_name();
    let identity = Cell::get().take();
    let config = identity.configuration.as_bytes();
    let (mut database, mut scope, mut error) = (0, 0, 0);
    ok(unsafe {
        (abi().database_attach_scoped)(config.as_ptr(), config.len(), name.as_ptr(), name.len(), 512 * 1024 * 1024,
            &mut database, &mut scope, &mut error)
    }, error);
    let native = Native { database, session: 0, retained: vec![scope], name, _identity: Some(identity) };
    let mut view = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { (abi().bytes)(scope, &mut view, &mut error) }, error);
    let scope_json: serde_json::Value = serde_json::from_slice(unsafe { std::slice::from_raw_parts(view.data, view.length) }).unwrap();
    let id = scope_json["ref"]["database_id"].as_str().unwrap().replace('-', "");
    assert_eq!(native.catalog(), id);
    assert_eq!(scope_json["ref"]["writer_epoch"].as_u64(), Some(2));
    assert!(scope_json["pool"].as_str().is_some_and(|pool| !pool.is_empty()));
    assert!(scope_json["cell"].as_str().is_some_and(|cell| !cell.is_empty()));
    let mut from_handle = 0;
    ok(unsafe { (abi().database_serving_scope)(native.database, &mut from_handle, &mut error) }, error);
    let mut handle_view = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { (abi().bytes)(from_handle, &mut handle_view, &mut error) }, error);
    let same_scope: serde_json::Value = serde_json::from_slice(unsafe { std::slice::from_raw_parts(handle_view.data, handle_view.length) }).unwrap();
    assert_eq!(same_scope, scope_json);
    ok(unsafe { (abi().release)(from_handle, &mut error) }, error);
}
impl Drop for Native {
    fn drop(&mut self) {
        for handle in self.retained.drain(..).rev() { let _ = handles::release(handle); }
        let _ = handles::release(self.session); let _ = handles::release(self.database);
    }
}

#[test]
fn adbc_system_table_endpoints_keep_declared_schema_and_conformed_null_buffers() {
    use rtdb_auth::{Right, RightSet};

    let mut native = Native::open();
    let sql = "SELECT _valid_from,_valid_time FROM pg_catalog.pg_namespace LIMIT 1";
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let restricted = handles::statement(native.statement("SELECT * FROM xt.live_tables")).unwrap();
    let error = restricted.prepare(&token).unwrap_err();
    assert_eq!(error.kind, rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied));

    native.admit_session_rights(RightSet::only(Right::Read).with(Right::ReadProtected));
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let statement = handles::statement(native.statement(sql)).unwrap();
    statement.prepare(&token).unwrap();
    let prepared = statement.schema(false, &token).unwrap();
    assert!(!prepared.schema.field(0).is_nullable());
    let cursor = statement.query(&token).unwrap();
    assert_eq!(cursor.schema().as_ref(), &prepared.schema);
    let batch = cursor.deliver(Ok, std::convert::identity).unwrap().unwrap();
    assert!(Arc::ptr_eq(batch.declared_schema(), cursor.schema()));
    assert_eq!(batch.batch().column(0).null_count(), 1);
    assert!(batch.batch().schema().field(0).is_nullable());
    let (array, schema) = arrow::export_declared_batch(batch, session.region.memory()).unwrap();
    let exported = Schema::try_from(&schema).unwrap();
    assert_eq!(&exported, cursor.schema().as_ref());
    assert_eq!(array.child(0).null_count(), 1);
    assert!(cursor.deliver(Ok, std::convert::identity).unwrap().is_none());
    drop(array); drop(schema);
}

#[test]
fn a_c_cursor_whose_batch_was_lost_answers_its_error_and_never_the_end() {
    let mut native = Native::open_ephemeral();
    let operation = native.operation();
    let statement = handles::statement(native.statement("SELECT series.v FROM GENERATE_SERIES(1, 2049) AS series(v)")).unwrap();
    let token = handles::cancellation(operation, &statement.session).unwrap();
    let control = statement.query(&token).unwrap();
    assert!(control.deliver(Ok, std::convert::identity).unwrap().is_some());
    assert!(control.deliver(Ok, std::convert::identity).unwrap().is_some());

    let cursor = statement.query(&token).unwrap();
    let refused = cursor.deliver(
        |batch| {
            let _schema = arrow::export_schema(batch.declared_schema(), cursor.region.memory())?;
            let budget = rtdb_budget::memory::MemoryBudget::new(0);
            arrow::export_declared_array(batch, &budget)
        },
        |_| panic!("failed export reached publication"),
    );
    let lost = refused.err().unwrap().code;
    for _ in 0..2 {
        assert_eq!(cursor.deliver(Ok, std::convert::identity).err().unwrap().code, lost, "the first rows are missing, so this is no end");
    }
    assert!(!token.is_cancelled());
}

#[test]
fn c_cursor_close_orders_with_publication_of_prepared_arrow_owners() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = handles::statement(native.statement("SELECT 1 AS v")).unwrap();
    let token = handles::cancellation(operation, &statement.session).unwrap();
    let first = statement.query(&token).unwrap();
    let (array, schema) = first.deliver(
        |batch| arrow::export_declared_batch(batch, first.region.memory()),
        std::convert::identity,
    ).unwrap().unwrap();
    first.close();
    assert_eq!(array.len(), 1);
    assert_eq!(Schema::try_from(&schema).unwrap().field(0).name(), "v");
    drop((array, schema));

    let second = statement.query(&token).unwrap();
    let worker_cursor = Arc::clone(&second);
    let (ready, prepared) = std::sync::mpsc::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || worker_cursor.deliver(
        |batch| {
            let owners = arrow::export_declared_batch(batch, worker_cursor.region.memory())?;
            ready.send(()).unwrap();
            paused.recv().unwrap();
            Ok(owners)
        },
        |_| panic!("closed cursor published its prepared owners"),
    ));
    prepared.recv().unwrap();
    second.close();
    resume.send(()).unwrap();
    let error = worker.join().unwrap().unwrap_err();
    assert_eq!(error.code, super::cancelled().code);
    assert!(!token.is_cancelled());
}

#[test]
fn c_cursor_rechecks_the_producing_attachment_before_arrow_release() {
    for detached in [false, true] {
        let mut native = Native::open_ephemeral();
        let operation = native.operation();
        let statement = handles::statement(native.statement("SELECT 1 AS visible_value")).unwrap();
        let token = handles::cancellation(operation, &statement.session).unwrap();
        let cursor = statement.query(&token).unwrap();
        let batch = cursor.deliver(
            |batch| {
                let owners = arrow::export_declared_batch(batch, cursor.region.memory())?;
                if detached {
                    let node = cursor.region.server.node().clone();
                    let database = native.catalog();
                    cursor.region.run(move || async move { node.detach_local(database).await })?;
                }
                Ok(owners)
            },
            std::convert::identity,
        );
        if detached {
            assert!(batch.is_err());
        } else {
            let (array, schema) = batch.unwrap().unwrap();
            assert_eq!(array.len(), 1);
            assert_eq!(Schema::try_from(&schema).unwrap().field(0).name(), "visible_value");
        }

        let handle = handles::insert(Handle::Cursor(cursor)).unwrap();
        native.retained.push(handle);
        let mut schema = FFI_ArrowSchema::empty();
        let mut error = 0;
        let status = unsafe { (abi().cursor_schema)(handle, &mut schema, &mut error) };
        if detached {
            diagnostic(status, error);
            assert!(schema.release.is_none());
        } else {
            ok(status, error);
            assert_eq!(Schema::try_from(&schema).unwrap().field(0).name(), "visible_value");
        }
    }
}

#[test]
fn adbc_session_show_survives_failed_transaction_while_queries_and_pgwire_show_reject() {
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    {
        let mut connection = session.blocking_session().unwrap();
        connection.state_mut().set_parameter("application_name", Some("inspectable".into())).unwrap();
        connection.state_mut().begin().unwrap();
        connection.state_mut().fail_transaction();
    }
    let show = native.statement("SHOW application_name");
    let show = handles::statement(show).unwrap();
    show.prepare(&token).unwrap();
    let batch = show.query(&token).unwrap().deliver(Ok, std::convert::identity).unwrap().unwrap();
    assert_eq!(rtdb_columnar::read_value(batch.batch().schema().field(0), batch.batch().column(0).as_ref(), 0).unwrap(), rtdb_value::value::Value::Utf8("inspectable".into()));
    for sql in ["SELECT 1", "SHOW TIME ZONE", "SHOW SNAPSHOT_TOKEN"] {
        let statement = native.statement(sql);
        assert_eq!(handles::statement(statement).unwrap().query(&token).err().unwrap().code.name, "rtdb.session/tx-failed");
    }
    let error = {
        let session_handle = Arc::clone(&session);
        let token = token.clone();
        session.region.run(move || async move {
            let control = rtdb_session::StatementOptions::in_public()
                .parse_control("SHOW application_name", session_handle.region.memory())?.unwrap();
            session_handle.session().await?.execute_session_control(
                control.statement(), None, &token,
                rtdb_session::connection::ControlExecutionOptions { allow_failed_inspection: false },
            ).await.map(|_| ())
        })
    }.unwrap_err();
    assert_eq!(error.code.name, "rtdb.session/tx-failed");
    assert_eq!(session.blocking_session().unwrap().state().status(), rtdb_session::session::TransactionStatus::Failed);
}

#[test]
fn released_ids_are_rejected_and_retained_ids_are_independent() {
    let first = handles::diagnostic(invalid("first"));
    assert_ne!(first, 1);
    let second = handles::insert(handles::get(first).unwrap()).unwrap();
    handles::release(first).unwrap();
    assert!(handles::get(first).is_err());
    assert!(handles::release(first).is_err());
    assert!(matches!(handles::get(second), Ok(Handle::Error(_))));
    handles::release(second).unwrap();
    let third = handles::diagnostic(invalid("third"));
    assert!(third > second); handles::release(third).unwrap();
}

#[test]
fn ffi_batch_survives_statement_cursor_and_database_close() {
    for array_only in [false, true] {
        let mut native = Native::open_ephemeral();
        let statement = native.statement("SELECT 42 AS answer");
        let operation = native.operation();
        let cursor = native.query(statement, operation);
        let memory = Arc::clone(handles::database(native.database).unwrap().0.memory());
        let mut array = FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        let mut present = 0;
        let mut error = 0;
        if array_only {
            ok(unsafe { (abi().cursor_schema)(cursor, &mut schema, &mut error) }, error);
            ok(unsafe { (abi().cursor_next_array)(cursor, &mut array, &mut present, &mut error) }, error);
        } else {
            ok(unsafe { (abi().cursor_next)(cursor, &mut array, &mut schema, &mut present, &mut error) }, error);
        }
        assert_eq!(present, 1);
        ok(unsafe { (abi().close)(statement, &mut error) }, error);
        ok(unsafe { (abi().close)(cursor, &mut error) }, error);
        ok(unsafe { (abi().close)(native.database, &mut error) }, error);
        drop(native);
        let imported = unsafe { from_ffi(array, &schema) }.unwrap();
        let rows = StructArray::from(imported);
        let value = rtdb_columnar::read_value(&Field::try_from(schema.child(0)).unwrap(), rows.column(0).as_ref(), 0).unwrap();
        assert!(matches!(value, rtdb_value::value::Value::I32(42) | rtdb_value::value::Value::I64(42)));
        assert!(memory.used_bytes() > 0);
        drop(rows);
        drop(schema);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn adbc_unnamed_parameters_are_bound_by_ordinal_and_copied() {
    let memory = MemoryBudget::new(16 * 1024 * 1024);
    let producer = MemoryBudget::new(16 * 1024 * 1024);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("", DataType::Int64, false), Field::new("", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![3])), Arc::new(Int64Array::from(vec![7]))]).unwrap();
    let original = batch.column(0).to_data().buffers()[0].as_ptr();
    let (mut array, mut schema) = arrow::export_batch(FundedBatch::admit_raw(batch, &producer).unwrap(), &producer).unwrap();
    let values = unsafe { arrow::import_arguments(&mut array, &mut schema, &memory) }.unwrap();
    assert!(array.release.is_none()); assert!(schema.release.is_none());
    assert_eq!(producer.used_bytes(), 0);
    let page = values.arguments.single_page().unwrap();
    assert_ne!(page.as_record_batch().column(0).to_data().buffers()[0].as_ptr(), original);
    assert_eq!(imported_row(&values.arguments, 0), [rtdb_value::value::Value::I64(3), rtdb_value::value::Value::I64(7)]);
    assert!(page.as_record_batch().schema_ref().fields().iter().all(|field| field.name().is_empty()));
    drop(values); assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn retained_c_data_binding_owns_the_original_child_until_the_last_batch_clone_drops() {
    let memory = MemoryBudget::new(16 << 20);
    let producer = MemoryBudget::new(16 << 20);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![3, 7]))],
    ).unwrap();
    let original = batch.column(0).to_data().buffers()[0].as_ptr();
    let (mut array, mut schema) = arrow::export_batch(FundedBatch::admit_raw(batch, &producer).unwrap(), &producer).unwrap();
    let bound = unsafe { arrow::import_retained_arguments(&mut array, &mut schema, &memory) }.unwrap();
    assert!(array.release.is_none() && schema.release.is_none());
    let batch = bound.arguments.single_page().unwrap().clone();
    drop(bound);
    assert_eq!(batch.as_record_batch().column(0).to_data().buffers()[0].as_ptr(), original);
    assert!(producer.used_bytes() > 0);
    assert!(memory.used_bytes() > 0);
    std::thread::spawn(move || drop(batch)).join().unwrap();
    assert_eq!(producer.used_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn c_data_bind_preserves_empty_shapes_and_schema_metadata() {
    use arrow_array::RecordBatchOptions;
    use rtdb_value::logical::{LogicalType, ScalarType};

    let memory = MemoryBudget::new(1 << 20);
    let empty_rows = RecordBatch::new_empty(Arc::new(Schema::new_with_metadata(vec![
        Field::new("second", DataType::Int64, false),
        Field::new("first", DataType::Utf8, true).with_metadata([("units".into(), "text".into())].into()),
    ], [("source".into(), "empty rows".into())].into())));
    let empty_columns = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty().with_metadata([("source".into(), "empty columns".into())].into())),
        vec![], &RecordBatchOptions::new().with_row_count(Some(3)),
    ).unwrap();
    let types = [LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8).maybe()];

    for bind in [arrow::import_arguments, arrow::import_retained_arguments] {
        for (batch, types) in [(&empty_rows, types.as_slice()), (&empty_columns, &[][..])] {
            let mut schema = FFI_ArrowSchema::try_from(batch.schema_ref().as_ref()).unwrap();
            let mut array = FFI_ArrowArray::new(&StructArray::from(batch.clone()).into_data());
            let bound = unsafe { bind(&mut array, &mut schema, &memory) }.unwrap();
            assert!(array.release.is_none() && schema.release.is_none());
            assert_eq!(bound.arguments.types(), types);
            assert_eq!(bound.arguments.row_count(), batch.num_rows());
            assert_eq!(bound.arguments.single_page().unwrap().as_record_batch().schema_ref(), batch.schema_ref());
            drop(bound);
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}

#[test]
fn c_data_bind_applies_record_slice_before_validating_child_nullability() {
    use arrow_buffer::NullBuffer;
    use rtdb_value::value::Value;

    let member = Field::new("member", DataType::Int64, false);
    let validity = NullBuffer::from(vec![false, true]);
    let nested = StructArray::new(vec![member].into(), vec![Arc::new(Int64Array::from(vec![None, Some(42)]))], Some(validity.clone()));
    let field = Field::new("", nested.data_type().clone(), false);
    let schema = Schema::new(vec![field.clone()]);
    let records = StructArray::new(vec![field].into(), vec![Arc::new(nested)], Some(validity)).into_data();
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT ? AS value");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);

    for bind in [abi().statement_bind, abi().statement_bind_retained] {
        for (offset, null_count, expected_error) in [(1, 0, None), (0, 1, Some("The bound record batch may not contain null rows")),
            (2, 0, Some("Arrow record selection exceeds a child array"))] {
            let mut input = FFI_ArrowArray::new(&records);
            let mut declaration = FFI_ArrowSchema::try_from(&schema).unwrap();
            input.offset = offset;
            input.length = 1;
            input.null_count = null_count;
            let status = unsafe { bind(statement, &mut input, &mut declaration, &mut error) };
            assert!(input.release.is_none() && declaration.release.is_none());

            if let Some(message) = expected_error {
                let anomaly = incorrect_anomaly(status, error, "rtdb.ffi/invalid-argument");
                assert_eq!(anomaly.message.as_deref(), Some(message));
            } else {
                ok(status, error);
            }
            assert_eq!(native.query_value(statement, operation), Value::Struct(StructFields::from([("member".into(), Value::I64(42))])));
        }
    }
}

#[test]
fn c_data_bind_applies_independent_nested_struct_slices() {
    use arrow_array::{ArrayRef, ListArray, MapArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use rtdb_value::value::Value;

    let nested = StructArray::new(
        vec![Field::new("key", DataType::Int64, false), Field::new("value", DataType::Int64, false)].into(),
        vec![Arc::new(Int64Array::from(vec![10, 11])), Arc::new(Int64Array::from(vec![None, Some(42)]))],
        Some(NullBuffer::from(vec![false, true])),
    );
    let selected = nested.slice(1, 1);
    let item = Arc::new(Field::new("item", selected.data_type().clone(), false));
    let entries = Arc::new(Field::new("entries", selected.data_type().clone(), false));
    let offsets = OffsetBuffer::new(vec![0, 1].into());
    let list = ListArray::new(item, offsets.clone(), Arc::new(selected.clone()), None);
    let map = MapArray::new(entries, offsets, selected.clone(), None, false);
    let value = Value::Struct(StructFields::from([("key".into(), Value::I64(11)), ("value".into(), Value::I64(42))]));
    let cases: [(ArrayRef, Value, bool); 3] = [
        (Arc::new(selected), value.clone(), false),
        (Arc::new(list), Value::list(vec![value]), true),
        (Arc::new(map), Value::Map { entries: vec![(Value::I64(11), Value::I64(42))], sorted: false }, true),
    ];
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT ? AS value");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);

    for (column, expected, inside_container) in cases {
        let field = Field::new("", column.data_type().clone(), false);
        let schema = Schema::new(vec![field.clone()]);
        let records = StructArray::new(vec![field].into(), vec![column], None).into_data();
        for bind in [abi().statement_bind, abi().statement_bind_retained] {
            let mut input = FFI_ArrowArray::new(&records);
            let mut declaration = FFI_ArrowSchema::try_from(&schema).unwrap();
            let child = unsafe { &mut **input.children };
            let child = if inside_container { unsafe { &mut **child.children } } else { child };
            *child = FFI_ArrowArray::new(&nested.to_data());
            child.length = 1;
            child.offset = 1;
            child.null_count = 0;

            ok(unsafe { bind(statement, &mut input, &mut declaration, &mut error) }, error);
            assert!(input.release.is_none() && declaration.release.is_none());
            assert_eq!(native.query_value(statement, operation), expected);
        }
    }
}

#[test]
fn c_data_bind_applies_record_slice_to_fixed_size_list_components() {
    use arrow_array::FixedSizeListArray;
    use arrow_buffer::NullBuffer;

    let items = Arc::new(Int64Array::from(vec![None, None, Some(12), Some(13)]));
    let item = Arc::new(Field::new("item", DataType::Int64, false));
    let lists = FixedSizeListArray::new(item, 2, items, Some(NullBuffer::from(vec![false, true])));
    let field = Field::new("", lists.data_type().clone(), true);
    let schema = Schema::new(vec![field.clone()]);
    let records = StructArray::new(vec![field].into(), vec![Arc::new(lists)], None).into_data();
    let memory = MemoryBudget::new(1 << 20);

    for bind in [arrow::import_arguments, arrow::import_retained_arguments] {
        for independent_slice in [false, true] {
            let mut input = FFI_ArrowArray::new(&records);
            let mut declaration = FFI_ArrowSchema::try_from(&schema).unwrap();
            input.length = 1;
            if independent_slice {
                let child = unsafe { &mut **input.children };
                child.length = 1;
                child.offset = 1;
                child.null_count = 0;
            } else {
                input.offset = 1;
            }
            let bound = unsafe { bind(&mut input, &mut declaration, &memory) }.unwrap();
            let lists = bound.arguments.single_page().unwrap().as_record_batch().column(0)
                .as_any().downcast_ref::<FixedSizeListArray>().unwrap();

            assert!(input.release.is_none() && declaration.release.is_none());
            assert_eq!(lists.len(), 1);
            assert_eq!(lists.null_count(), 0);
            assert_eq!(lists.values().as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[12, 13]);
            drop(bound);
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}

#[test]
fn c_data_bind_releases_both_inputs_when_a_nested_cell_is_unreadable() {
    use arrow_array::{ArrayRef, StringArray};
    use rtdb_value::logical::{LogicalType, ScalarType};

    let memory = MemoryBudget::new(1 << 20);
    let uri = Arc::new(rtdb_columnar::to_field("uri", &LogicalType::Scalar(ScalarType::Uri)).unwrap());
    let column: ArrayRef = Arc::new(StringArray::from(vec!["bad uri"]));
    let nested = StructArray::new(vec![Arc::clone(&uri)].into(), vec![Arc::clone(&column)], None);
    let batch = RecordBatch::try_from_iter([("nested", Arc::new(nested) as ArrayRef)]).unwrap();
    let expected = rtdb_columnar::read_value(&uri, column.as_ref(), 0).unwrap_err().code;

    for bind in [arrow::import_arguments, arrow::import_retained_arguments] {
        let mut schema = FFI_ArrowSchema::try_from(batch.schema_ref().as_ref()).unwrap();
        let mut array = FFI_ArrowArray::new(&StructArray::from(batch.clone()).into_data());
        assert_eq!(unsafe { bind(&mut array, &mut schema, &memory) }.err().unwrap().code, expected);
        assert!(array.release.is_none() && schema.release.is_none());
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn admitted_argument_types_cannot_be_attached_to_different_decimal_metadata() {
    use rtdb_session::ReadableSqlArgumentSchema;

    let memory = MemoryBudget::new(1 << 20);
    let field = Field::new("value", DataType::Decimal128(3, 1), false);
    let parameters = rtdb_value::decimal_arrow::decimal_field_parameters(&field).unwrap().unwrap();
    let extended = rtdb_value::decimal_arrow::with_decimal_parameters(field.clone(),
        rtdb_value::decimal_arrow::DecimalParameters { scale: -129, ..parameters }).unwrap();
    let original = RecordBatch::new_empty(Arc::new(Schema::new(vec![field])));
    let other = RecordBatch::new_empty(Arc::new(Schema::new(vec![extended])));
    let admitted = ReadableSqlArgumentSchema::admit(original.schema(), original.columns(), &memory).unwrap();
    let other = FundedBatch::admit_raw(other, &memory).unwrap();
    let error = admitted.bind(other).unwrap_err();
    assert_eq!(error.code.name, "rtdb.tx/argument-schema");
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn adbc_unsigned_parameter_buffers_execute_as_signed_and_preserve_typed_nulls() {
    let mut native = Native::open();
    let operation = native.operation();
    let handle = native.statement("SELECT ? AS value");
    let statement = handles::statement(handle).unwrap();
    let token = handles::cancellation(operation, &statement.session).unwrap();
    statement.prepare(&token).unwrap();
    for value in [Some(7), None] {
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("", DataType::UInt64, true)])), vec![Arc::new(arrow_array::UInt64Array::from(vec![value]))]).unwrap();
        let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
        let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
        let imported = unsafe { arrow::import_arguments(&mut array, &mut schema, statement.session.region.memory()) }.unwrap();
        assert_eq!(imported.arguments.types(), &[rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::U64).maybe()]);
        statement.bind(imported).unwrap();
        let cursor = statement.query(&token).unwrap();
        assert_eq!(cursor.schema().field(0).data_type(), &DataType::Int64);
        let page = cursor.deliver(Ok, std::convert::identity).unwrap().unwrap();
        let expected = value.map(|_| rtdb_value::value::Value::I64(7)).unwrap_or(rtdb_value::value::Value::Null);
        assert_eq!(rtdb_columnar::read_value(page.batch().schema().field(0), page.batch().column(0).as_ref(), 0).unwrap(), expected);
    }
}

#[test]
fn adbc_unsigned_bulk_documents_admit_ids_before_submission() {
    let mut native = Native::open();
    let operation = native.operation();
    let handle = native.statement("SELECT 1");
    let statement = handles::statement(handle).unwrap();
    let token = handles::cancellation(operation, &statement.session).unwrap();
    statement.replace_source("unsigned_docs", true).unwrap();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("_id", DataType::UInt64, false), Field::new("v", DataType::UInt64, false)])), vec![Arc::new(arrow_array::UInt64Array::from(vec![7])), Arc::new(arrow_array::UInt64Array::from(vec![7]))]).unwrap();
    let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
    statement.bind(unsafe { arrow::import_arguments(&mut array, &mut schema, statement.session.region.memory()) }.unwrap()).unwrap();
    assert_eq!(statement.update(&token).unwrap(), 1);
    statement.replace_source("SELECT _id,v FROM unsigned_docs", false).unwrap();
    let cursor = statement.query(&token).unwrap();
    let page = cursor.deliver(Ok, std::convert::identity).unwrap().unwrap();
    for column in 0..2 { assert_eq!(rtdb_columnar::read_value(page.batch().schema().field(column), page.batch().column(column).as_ref(), 0).unwrap(), rtdb_value::value::Value::I64(7)); }
    let lost = RecordBatch::try_from_iter([("_id", Arc::new(arrow_array::UInt64Array::from(vec![u64::MAX])) as arrow_array::ArrayRef)]).unwrap();
    let mut schema = FFI_ArrowSchema::try_from(lost.schema().as_ref()).unwrap();
    let mut array = FFI_ArrowArray::new(&StructArray::from(lost).to_data());
    let refused = unsafe { arrow::import_arguments(&mut array, &mut schema, statement.session.region.memory()) }.err().unwrap();
    assert_eq!(refused.code, rtdb_columnar::errors::UNSIGNED_RANGE);
}

#[test]
fn adbc_embedded_vectors_stay_typed_from_bulk_ingest_through_bound_top_k() {
    use arrow_array::{FixedSizeListArray, Float32Array, Float64Array, StringArray};
    let mut native = Native::open();
    let handle = native.statement("SELECT 1");
    let operation = native.operation();
    let statement = handles::statement(handle).unwrap();
    let token = handles::cancellation(operation, &statement.session).unwrap();
    let bind = |batch: RecordBatch| {
        let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
        let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
        let mut error = 0;
        ok(unsafe { (abi().statement_bind)(handle, &mut array, &mut schema, &mut error) }, error);
        assert!(array.release.is_none() && schema.release.is_none());
    };
    statement.replace_source("vectors", true).unwrap();
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let nulls = arrow_buffer::NullBuffer::from(vec![true, true, false, true]);
    let values = Float32Array::from(vec![Some(0.0), Some(2.0), Some(3.0), Some(0.0), None, None, Some(4.0), Some(0.0)]);
    let vectors = FixedSizeListArray::try_new(Arc::clone(&item), 2, Arc::new(values), Some(nulls)).unwrap();
    let schema = Schema::new(vec![
        Field::new("_id", DataType::Int64, true),
        Field::new("embedding", vectors.data_type().clone(), true),
        Field::new("label", DataType::Utf8, true),
    ]);
    bind(RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4])), Arc::new(vectors),
        Arc::new(StringArray::from(vec![Some("old"), None, None, Some("new")]))]).unwrap());
    assert_eq!(statement.update(&token).unwrap(), 4);

    statement.replace_source("SELECT _id, COSINE_DISTANCE(embedding, ?) AS d, embedding, label FROM vectors ORDER BY d NULLS LAST, _id OFFSET 1 LIMIT 3", false).unwrap();
    statement.prepare(&token).unwrap();
    let query = FixedSizeListArray::try_new(item, 2, Arc::new(Float32Array::from(vec![1.0, 0.0])), None).unwrap();
    let schema = Schema::new(vec![Field::new("", query.data_type().clone(), false)]);
    bind(RecordBatch::try_new(Arc::new(schema), vec![Arc::new(query)]).unwrap());
    let page = statement.query(&token).unwrap().deliver(Ok, std::convert::identity).unwrap().unwrap();
    let batch = page.batch();
    let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let distances = batch.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    let vectors = batch.column(2).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    let labels = batch.column(3).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(ids.values().as_ref(), &[4, 1, 3]);
    assert_eq!(distances.iter().collect::<Vec<_>>(), [Some(0.0), Some(1.0), None]);
    assert_eq!(labels.iter().collect::<Vec<_>>(), [Some("new"), Some("old"), None]);
    let values = vectors.values().as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(&values.values()[..4], &[4.0, 0.0, 0.0, 2.0]);
    assert!(vectors.is_null(2));
}

#[test]
fn arrow_release_is_idempotent_and_retains_charge_through_imported_children() {
    let memory = MemoryBudget::new(1_000_000);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![9]))]).unwrap();
    let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
    let (mut array, mut schema) = arrow::export_batch(batch, &memory).unwrap();
    let release_array = array.release.unwrap(); let release_schema = schema.release.unwrap();
    unsafe { release_array(&mut array); release_array(&mut array); release_schema(&mut schema); release_schema(&mut schema); }
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn exact_c_data_pages_reuse_the_funded_declaration_and_export_under_a_tight_budget() {
    use rtdb_columnar::DeclaredSchema;

    for (array_only, headroom) in [(true, 4096), (false, 16 * 1024)] {
        let memory = MemoryBudget::new(4 << 20);
        let array = Arc::new(Int64Array::from(vec![42; 1 << 18]));
        let record = RecordBatch::try_from_iter([("v", array as arrow_array::ArrayRef)]).unwrap();
        let batch = FundedBatch::admit_raw(record, &memory).unwrap();
        let original = batch.as_record_batch().column(0).to_data().buffers()[0].as_ptr();
        let schema = batch.as_record_batch().schema_ref().as_ref();
        let schema_bytes = arrow::schema_bound(schema).unwrap();
        let declared = DeclaredSchema::with_reservation(schema.clone(), memory.reserve(schema_bytes).unwrap());
        let hold = memory.reserve(memory.available_bytes() - headroom).unwrap();
        let before = memory.used_bytes();

        let page = declared.conform(batch, &memory).unwrap();
        assert!(Arc::ptr_eq(page.declared_schema(), declared.schema()));
        assert_eq!(memory.used_bytes(), before);
        let (array, schema) = if array_only {
            (arrow::export_declared_array(page, &memory).unwrap(), None)
        } else {
            let (array, schema) = arrow::export_declared_batch(page, &memory).unwrap();
            (array, Some(schema))
        };
        assert_eq!(array.child(0).buffer(1), original);
        drop(declared);
        drop(schema);
        assert!(memory.used_bytes() > before);
        drop(array);
        drop(hold);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn detached_c_data_dictionary_retains_view_lengths_and_rebased_validity() {
    use arrow_array::{DictionaryArray, Int8Array, StringViewArray, types::Int8Type};
    use rtdb_columnar::DeclaredSchema;

    let memory = MemoryBudget::new(4 << 20);
    let text = "a long dictionary value stored outside its view";
    let len = 1 << 15;
    let mut values = vec![Some("tail"); len + 1];
    values[..3].copy_from_slice(&[Some("prefix"), Some(text), None]);
    let values = StringViewArray::from(values).slice(1, len);
    let dictionary = DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0, 1, 2]), Arc::new(values)).unwrap();
    let record = RecordBatch::try_from_iter([("v", Arc::new(dictionary) as arrow_array::ArrayRef)]).unwrap();
    let batch = FundedBatch::admit_raw(record, &memory).unwrap();
    let dictionary_data = batch.as_record_batch().column(0).to_data();
    let values_data = &dictionary_data.child_data()[0];
    let nulls = values_data.nulls().unwrap();
    assert_ne!(values_data.offset(), nulls.offset());
    let original_validity = nulls.buffer().as_ptr();
    let original_values = values_data.buffers()[1].as_ptr();
    drop(dictionary_data);
    let schema = batch.as_record_batch().schema_ref().as_ref();
    let declared = DeclaredSchema::with_reservation(schema.clone(), memory.reserve(arrow::schema_bound(schema).unwrap()).unwrap());
    let schema = Arc::downgrade(declared.schema());
    let page = declared.conform(batch, &memory).unwrap();
    let funded = memory.used_bytes();
    let root = arrow::export_declared_array(page, &memory).unwrap();
    assert!(memory.used_bytes() - funded >= len.div_ceil(8));
    let child = unsafe { FFI_ArrowArray::from_raw(*root.children) };
    let values = unsafe { FFI_ArrowArray::from_raw(child.dictionary) };
    drop(root);
    drop(child);
    drop(declared);

    assert!(schema.upgrade().is_some());
    assert!(memory.used_bytes() > 0);
    assert_ne!(values.buffer(0), original_validity);
    assert_eq!(values.buffer(2), original_values);
    let value_schema = FFI_ArrowSchema::try_from(&DataType::Utf8View).unwrap();
    let imported = StringViewArray::from(unsafe { from_ffi(values, &value_schema) }.unwrap());
    assert_eq!(imported.len(), len);
    assert_eq!(imported.iter().take(3).collect::<Vec<_>>(), [Some(text), None, Some("tail")]);
    drop(imported);
    assert!(schema.upgrade().is_none());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn decimal_c_data_uses_signed_parameters_and_retains_detached_schema_children() {
    for width in [32, 64, 128, 256] {
        for (precision, scale) in [(3, 1), (3, i32::MIN), (3, -129), (3, 128), (3, i32::MAX), (i32::MIN, 0), (-1, i32::MIN), (0, i32::MAX), (256, 1), (i32::MAX, i32::MAX)] {
            let memory = MemoryBudget::new(16 * 1024 * 1024);
            let ty = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Decimal { precision, scale, bit_width: width });
            let coefficient = arrow_buffer::i256::from_i128(-123).to_be_bytes();
            let value = rtdb_value::value::Value::Decimal(rtdb_value::decimal_text::DecimalValue::new(coefficient[32-usize::from(width/8)..].to_vec(), precision, scale, width).unwrap());
            let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![rtdb_columnar::to_field("value", &ty).unwrap()])), vec![rtdb_columnar::copy_array(&ty, std::slice::from_ref(&value)).unwrap()]).unwrap();
            let (mut array, mut schema) = arrow::export_batch(FundedBatch::admit_raw(batch, &memory).unwrap(), &memory).unwrap();
            let expected = if width == 128 { format!("d:{precision},{scale}") } else { format!("d:{precision},{scale},{width}") };
            assert_eq!(schema.child(0).format(), expected);
            assert!(!schema.child(0).metadata().unwrap().contains_key(rtdb_value::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY));
            assert!(!schema.child(0).metadata().unwrap().contains_key(rtdb_value::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY));
            let imported = unsafe { arrow::import_arguments(&mut array, &mut schema, &memory) }.unwrap();
            assert_eq!(imported.arguments.types(), &[ty.clone()]);
            assert_eq!(imported_row(&imported.arguments, 0), [value]);
            drop(imported); assert_eq!(memory.used_bytes(), 0);
            let schema = arrow::export_schema(&Schema::new(vec![rtdb_columnar::to_field("value", &ty).unwrap()]), &memory).unwrap();
            let mut child = unsafe { std::mem::replace(&mut **schema.children, FFI_ArrowSchema::empty()) };
            drop(schema); assert!(memory.used_bytes() > 0); assert_eq!(child.format(), expected);
            let release = child.release.unwrap(); unsafe { release(&mut child); release(&mut child); }
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}

#[test]
fn foreign_decimal_annotations_on_nested_dictionary_values_are_rejected_by_both_binds() {
    let memory = MemoryBudget::new(1 << 20);
    let dictionary = Field::new_dictionary("dict", DataType::Int8, DataType::Int64, true);
    let nested = DataType::Struct(vec![dictionary].into());
    let schema = Arc::new(Schema::new(vec![Field::new("nested", nested, true)]));
    let record = RecordBatch::new_empty(Arc::clone(&schema));
    for retain in [false, true] {
        let mut foreign = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
        let mut array = FFI_ArrowArray::new(&StructArray::from(record.clone()).into_data());
        let annotated = FFI_ArrowSchema::try_from(&DataType::Int64).unwrap().with_metadata([
            (rtdb_value::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY.to_owned(), "256".to_owned())
        ]).unwrap();
        unsafe { *foreign.child(0).child(0).dictionary = annotated; }
        let result = if retain {
            unsafe { arrow::import_retained_arguments(&mut array, &mut foreign, &memory) }
        } else {
            unsafe { arrow::import_arguments(&mut array, &mut foreign, &memory) }
        };
        let error = result.err().unwrap();
        assert!(error.to_string().contains("reserved decimal key"));
        assert!(array.release.is_none() && foreign.release.is_none());
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn foreign_decimal_scale_annotations_are_rejected_and_owned_inputs_released() {
    for key in [rtdb_value::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY, rtdb_value::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY] {
    let memory = MemoryBudget::new(1 << 20);
    let field = Field::new("value", DataType::Decimal128(3, 1), true).with_metadata(std::collections::HashMap::from([(key.to_owned(), i32::MAX.to_string())]));
    let batch = RecordBatch::new_empty(Arc::new(Schema::new(vec![field])));
    let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
    assert!(unsafe { arrow::import_arguments(&mut array, &mut schema, &memory) }.is_err());
    assert!(array.release.is_none()); assert!(schema.release.is_none()); assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn nested_decimal_c_data_restores_each_union_child_scale() {
    use rtdb_value::{decimal_text::DecimalValue, logical::{LogicalType, ScalarType}, value::Value};
    let memory = MemoryBudget::new(16 * 1024 * 1024);
    let decimal = |scale| LogicalType::Scalar(ScalarType::Decimal { precision: 3, scale, bit_width: 128 });
    let ty = LogicalType::list(LogicalType::from_legs([decimal(i32::MIN), decimal(i32::MAX)])).maybe();
    let value = Value::list([i32::MIN, i32::MAX].into_iter().map(|scale| Value::Decimal(DecimalValue::new((-123i128).to_be_bytes().to_vec(), 3, scale, 128).unwrap())).collect());
    let page = RecordBatch::try_new(Arc::new(Schema::new(vec![rtdb_columnar::to_field("values", &ty).unwrap()])), vec![rtdb_columnar::build_array(&ty, &[Value::Null, value.clone()]).unwrap()]).unwrap();
    let (mut array, mut schema) = arrow::export_batch(FundedBatch::admit_raw(page, &memory).unwrap(), &memory).unwrap();
    let imported = unsafe { arrow::import_arguments(&mut array, &mut schema, &memory) }.unwrap();
    assert_eq!(imported.arguments.types(), &[ty]);
    assert_eq!(imported.arguments.row_count(), 2);
    assert_eq!(imported_row(&imported.arguments, 0), [Value::Null]);
    assert_eq!(imported_row(&imported.arguments, 1), [value]);
    drop(imported); assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn cancelling_one_stream_preserves_the_session_and_sibling_stream() {
    let mut native = Native::open_ephemeral();
    let first = native.statement("SELECT 1 AS v"); let first_operation = native.operation(); let first = native.query(first, first_operation);
    let second = native.statement("SELECT 2 AS v"); let second_operation = native.operation(); let second = native.query(second, second_operation);
    let mut error = 0;
    ok(unsafe { (abi().cancel)(first_operation, &mut error) }, error);
    assert!(handles::cursor(first).unwrap().deliver(Ok, std::convert::identity).is_err());
    assert_eq!(handles::cursor(second).unwrap().deliver(Ok, std::convert::identity).unwrap().unwrap().batch().num_rows(), 1);
}

#[test]
fn cursor_cancel_and_close_interrupt_active_pulls_without_cancelling_the_operation() {
    use std::{sync::{Barrier, mpsc}, thread, time::Duration};
    let mut native = Native::open_ephemeral();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    for close in [false, true] {
        let statement = native.statement("SELECT COUNT(*) FROM GENERATE_SERIES(1, 2000000000) AS series(v) WHERE v % 2 = 0");
        let cursor = native.query(statement, operation);
        let value = handles::cursor(cursor).unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let started = Arc::clone(&barrier);
        let reader = Arc::clone(&value);
        let (result, received) = mpsc::channel();
        let worker = thread::spawn(move || {
            started.wait();
            result.send(reader.deliver(Ok, std::convert::identity).map(|_| ())).unwrap();
        });
        barrier.wait();
        assert!(matches!(received.recv_timeout(Duration::from_millis(50)), Err(mpsc::RecvTimeoutError::Timeout)));
        let (closed, joined) = mpsc::channel();
        let closer = thread::spawn(move || {
            if close { value.close(); } else {
                let mut error = 0;
                ok(unsafe { (abi().cancel)(cursor, &mut error) }, error);
            }
            closed.send(()).unwrap();
        });
        joined.recv_timeout(Duration::from_secs(60)).unwrap();
        let observed = received.recv_timeout(Duration::from_secs(60)).unwrap();
        assert!(matches!(&observed, Err(error) if error.category() == rtdb_value::error::AnomalyCategory::Interrupted), "{observed:?}");
        closer.join().unwrap(); worker.join().unwrap();
        assert!(!token.is_cancelled());
    }
    let statement = native.statement("SELECT 1");
    assert!(handles::statement(statement).unwrap().query(&token).unwrap().deliver(Ok, std::convert::identity).unwrap().is_some());
}

#[test]
fn adbc_set_query_rejection_has_no_side_effect_and_show_schema_requires_prepare() {
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let application_name = session.blocking_session().unwrap().state().settings().application_name().map(str::to_owned);
    let set = native.statement("SET application_name = 'changed'");
    let set = handles::statement(set).unwrap();
    assert!(matches!(set.query(&token), Err(error) if error.code.name == "rtdb.ffi/not-a-query"));
    assert_eq!(session.blocking_session().unwrap().state().settings().application_name(), application_name.as_deref());
    assert!(set.schema(true, &token).unwrap().schema.fields().is_empty());
    let show = native.statement("SHOW application_name");
    let show = handles::statement(show).unwrap();
    assert!(matches!(show.schema(false, &token), Err(error) if error.code.name == "rtdb.ffi/not-prepared"));
    show.prepare(&token).unwrap();
    assert_eq!(show.schema(false, &token).unwrap().schema.fields()[0].name(), "application_name");
    assert!(matches!(show.update(&token), Err(error) if error.code.name == "rtdb.ffi/not-an-update"));
}

#[test]
fn adbc_prepared_query_used_as_an_update_refuses_its_kind_even_if_cancelled() {
    let mut native = Native::open_ephemeral();
    let operation = native.operation();
    let statement = native.statement("SELECT 1");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
    ok(unsafe { (abi().cancel)(operation, &mut error) }, error);
    let mut affected = 0;
    let status = unsafe { (abi().statement_update)(statement, operation, &mut affected, &mut error) };
    incorrect(status, error, "rtdb.node/statement-kind");
    assert_eq!(affected, -1);
}

#[test]
fn a_cancelled_write_may_have_applied() {
    use rtdb_value::error::{Kind, InterruptedKind, OutcomeEffect};

    let mut native = Native::open();
    let operation = native.operation();
    let insert = native.statement("INSERT INTO docs (_id) VALUES (1)");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(insert, operation, &mut error) }, error);
    ok(unsafe { (abi().cancel)(operation, &mut error) }, error);
    let mut affected = 0;
    let status = unsafe { (abi().statement_update)(insert, operation, &mut affected, &mut error) };
    let cancelled = diagnostic(status, error);
    assert_eq!(cancelled.kind, Kind::Interrupted(InterruptedKind::Cancelled));
    assert_eq!(cancelled.effect(), OutcomeEffect::MayHaveApplied);
    assert_eq!(super::cancelled().effect(), OutcomeEffect::NotApplied);
}

#[test]
fn adbc_dml_accepts_multiple_bound_rows_while_query_and_set_require_one() {
    let mut native = Native::open();
    let operation = native.operation();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    ).unwrap();
    let mut error = 0;
    for (sql, query) in [
        ("SELECT CAST(? AS BIGINT) AS v", true),
        ("SET TIME ZONE ?", false),
        ("INSERT INTO docs (_id) VALUES (?)", false),
    ] {
        let statement = native.statement(sql);
        ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
        let mut schema = FFI_ArrowSchema::try_from(batch.schema_ref().as_ref()).unwrap();
        let mut array = FFI_ArrowArray::new(&StructArray::from(batch.clone()).into_data());
        ok(unsafe { (abi().statement_bind)(statement, &mut array, &mut schema, &mut error) }, error);
        if query {
            let mut cursor = 0;
            let status = unsafe { (abi().statement_query)(statement, operation, &mut cursor, &mut error) };
            incorrect(status, error, "rtdb.ffi/incorrect-arg-count");
            assert_eq!(cursor, 0);
        } else {
            let mut affected = 0;
            let status = unsafe { (abi().statement_update)(statement, operation, &mut affected, &mut error) };
            if sql.starts_with("SET") {
                incorrect(status, error, "rtdb.ffi/incorrect-arg-count");
            } else {
                ok(status, error);
                assert_eq!(affected, -1);
            }
        }
    }
    let count = native.statement("SELECT COUNT(*) AS n FROM docs");
    assert_eq!(native.query_value(count, operation), rtdb_value::value::Value::I64(2));
}

#[test]
fn adbc_rejected_replacement_keeps_preparation_and_bind_until_valid_sql_is_installed() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT ? AS value");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![17]))],
    ).unwrap();
    let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
    ok(unsafe { (abi().statement_bind)(statement, &mut array, &mut schema, &mut error) }, error);

    for (sql, code) in [
        ("SELECT 1; SELECT 'unterminated", "rtdb.sql/sql-error"),
        ("SHOW TIME ZONE; SELECT 1", "rtdb.sql/sql-error"),
        ("DISCARD ALL", "rtdb.ffi/not-a-query"),
    ] {
        let status = unsafe { (abi().statement_set_sql)(statement, sql.as_ptr(), sql.len(), &mut error) };
        incorrect(status, error, code);
    }
    for sql in ["BEGIN", "START TRANSACTION", "BEGIN READ ONLY", "COMMIT", "COMMIT SYNC", "ROLLBACK"] {
        let mut rejected = u64::MAX;
        let status = unsafe { (abi().statement_new)(native.session, sql.as_ptr(), sql.len(), 0, &mut rejected, &mut error) };
        assert_eq!(rejected, 0);
        incorrect(status, error, "rtdb.ffi/tx-control-as-sql");
        let status = unsafe { (abi().statement_set_sql)(statement, sql.as_ptr(), sql.len(), &mut error) };
        incorrect(status, error, "rtdb.ffi/tx-control-as-sql");
    }

    let mut parameters = FFI_ArrowSchema::empty();
    ok(unsafe { (abi().statement_schema)(statement, operation, 1, &mut parameters, &mut error) }, error);
    assert_eq!(Schema::try_from(&parameters).unwrap().fields().len(), 1);
    assert_eq!(native.query_value(statement, operation), rtdb_value::value::Value::I64(17));

    for (sql, start, end, report) in [
        ("SELEC 1", 0, 5, "expected SELECT, FROM, VALUES, RECORDS, or parenthesized query, found 'SELEC'"),
        ("SELECT 1 LIMIT ALL", 15, 18, "LIMIT requires an unsigned integer or parameter"),
        ("SELECT 1; SELEC 1", 10, 15, "expected SELECT, FROM, VALUES, RECORDS, or parenthesized query, found 'SELEC'"),
    ] {
        native.set_sql(statement, sql);
        let status = unsafe { (abi().statement_prepare)(statement, operation, &mut error) };
        let anomaly = incorrect_anomaly(status, error, "rtdb.sql/sql-error");
        let message = anomaly.message.as_deref().unwrap();
        assert!(message.ends_with(report), "{message}");
        assert_eq!(anomaly.context["position"], serde_json::json!(start + 1));
        assert_eq!(anomaly.context["span"], serde_json::json!({ "start": start, "end": end }));
    }

    native.set_sql(statement, "SELECT CAST(42 AS BIGINT) AS value");
    let mut schema = FFI_ArrowSchema::empty();
    let status = unsafe { (abi().statement_schema)(statement, operation, 0, &mut schema, &mut error) };
    incorrect(status, error, "rtdb.ffi/not-prepared");
    for _ in 0..2 {
        ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
        assert_eq!(native.query_value(statement, operation), rtdb_value::value::Value::I64(42));
    }
}

#[test]
fn adbc_set_and_show_round_trip_after_the_caller_releases_the_sql() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("");
    let mut error = 0;

    let sql = String::from("SET datestyle = 'ISO'");
    native.set_sql(statement, &sql);
    drop(sql);
    let mut schema = FFI_ArrowSchema::empty();
    ok(unsafe { (abi().statement_schema)(statement, operation, 0, &mut schema, &mut error) }, error);
    assert!(Schema::try_from(&schema).unwrap().fields().is_empty());
    drop(schema);
    let mut affected = 0;
    ok(unsafe { (abi().statement_update)(statement, operation, &mut affected, &mut error) }, error);
    assert_eq!(affected, -1);

    let sql = String::from("SHOW datestyle");
    native.set_sql(statement, &sql);
    drop(sql);
    let mut schema = FFI_ArrowSchema::empty();
    let status = unsafe { (abi().statement_schema)(statement, operation, 0, &mut schema, &mut error) };
    incorrect(status, error, "rtdb.ffi/not-prepared");
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
    ok(unsafe { (abi().statement_schema)(statement, operation, 0, &mut schema, &mut error) }, error);
    let schema = Schema::try_from(&schema).unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "datestyle");
    assert_eq!(native.query_value(statement, operation), rtdb_value::value::Value::Utf8("ISO".into()));
}

#[test]
fn adbc_prepared_schemas_admit_positional_fields_and_unknown_binding_types() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT COALESCE(?, CAST(42 AS BIGINT)) AS typed_value, ? AS unspecified_value");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);

    let session = handles::session(native.session).unwrap();
    let memory = session.region.memory();
    let baseline = native.memory_used();
    let headroom = memory.limit_bytes() - baseline;
    let type_bytes = 2 * std::mem::size_of::<rtdb_value::logical::LogicalType>();
    let parameter_bytes = 4096 + 16 * type_bytes;
    let pressure = memory.reserve(headroom - parameter_bytes + 1).unwrap();
    let mut parameters = FFI_ArrowSchema::empty();
    let status = unsafe { (abi().statement_schema)(statement, operation, 1, &mut parameters, &mut error) };
    memory_exhausted(status, error);
    assert!(parameters.release.is_none());
    assert_eq!(memory.limit_bytes() - native.memory_used(), parameter_bytes - 1);
    drop(pressure);

    ok(unsafe { (abi().statement_schema)(statement, operation, 1, &mut parameters, &mut error) }, error);
    let fields = Schema::try_from(&parameters).unwrap();
    assert_eq!(fields.fields().len(), 2);
    for field in fields.fields() {
        assert_eq!(field.name(), "");
        assert_eq!(field.data_type(), &DataType::Null);
        assert!(field.is_nullable());
    }
    assert_eq!(native.memory_used() - baseline, arrow::schema_bound(&fields).unwrap());
    drop(parameters);
    assert_eq!(native.memory_used(), baseline);

    let token = handles::cancellation(operation, &session).unwrap();
    let context = {
        let session_handle = Arc::clone(&session);
        let token = token.clone();
        let catalog = native.catalog();
        session.region.run(move || async move {
            let mut connection = session_handle.session().await?;
            connection.prepare_statement_read_for(&catalog, &token).await
        })
    }.unwrap();
    let context_bytes = native.memory_used() - baseline;
    drop(context);
    assert_eq!(native.memory_used(), baseline);

    let pressure = memory.reserve(headroom - context_bytes - type_bytes + 1).unwrap();
    let mut result = FFI_ArrowSchema::empty();
    let status = unsafe { (abi().statement_schema)(statement, operation, 0, &mut result, &mut error) };
    let diagnostic = memory_exhausted(status, error);
    let request = format!("Cannot reserve {type_bytes} bytes from budget");
    assert!(diagnostic.message.as_deref().is_some_and(|message| message.starts_with(&request)));
    assert!(result.release.is_none());
    assert_eq!(memory.limit_bytes() - native.memory_used(), context_bytes + type_bytes - 1);
    drop(pressure);

    ok(unsafe { (abi().statement_schema)(statement, operation, 0, &mut result, &mut error) }, error);
    let fields = Schema::try_from(&result).unwrap();
    assert_eq!(fields.fields().len(), 2);
    assert_eq!(fields.field(0).name(), "typed_value");
    assert_eq!(fields.field(0).data_type(), &DataType::Int64);
    assert_eq!(fields.field(1).name(), "unspecified_value");
    assert_eq!(fields.field(1).data_type(), &DataType::Null);
    let kept = native.memory_used() - baseline - arrow::schema_bound(&fields).unwrap();
    assert!(kept > 0, "the statement keeps the plan it bound");
    drop(result);
    assert_eq!(native.memory_used(), baseline + kept);
}

#[test]
fn adbc_prepared_dml_schema_returns_no_result_fields_without_a_read_context() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("INSERT INTO docs (_id) VALUES (?)");
    let mut error = 0;
    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
    ok(unsafe { (abi().cancel)(operation, &mut error) }, error);

    let mut result = FFI_ArrowSchema::empty();
    ok(unsafe { (abi().statement_schema)(statement, operation, 0, &mut result, &mut error) }, error);
    assert!(Schema::try_from(&result).unwrap().fields().is_empty());
    let mut parameters = FFI_ArrowSchema::empty();
    ok(unsafe { (abi().statement_schema)(statement, operation, 1, &mut parameters, &mut error) }, error);
    let schema = Schema::try_from(&parameters).unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "");
    assert_eq!(schema.field(0).data_type(), &DataType::Null);
    assert!(schema.field(0).is_nullable());
}

#[test]
fn adbc_statement_replacement_keeps_the_previous_lease_during_admission() {
    let mut native = Native::open();
    let operation = native.operation();
    let current_sql = "SHOW application_name";
    let replacement_sql = "SELECT 1";
    let statement = native.statement(current_sql);
    let memory = Arc::clone(handles::database(native.database).unwrap().0.memory());

    let calibration = MemoryBudget::new(1 << 20);
    let options = rtdb_session::StatementOptions::in_public();
    assert!(options.parse_control(replacement_sql, &calibration).unwrap().is_none());
    let lexical_peak = calibration.peak_bytes();
    assert_eq!(calibration.used_bytes(), 0);
    let control = options.parse_control(current_sql, &calibration).unwrap().unwrap();
    let control_bytes = calibration.used_bytes();
    drop(control);
    assert_eq!(calibration.used_bytes(), 0);
    let sql_bytes = replacement_sql.len() + 256;
    assert!(lexical_peak > sql_bytes);
    assert!(control_bytes > lexical_peak);

    let with_control = native.memory_used();
    let headroom = memory.limit_bytes() - with_control;
    assert!(headroom >= lexical_peak);
    let pressure = memory.reserve(headroom - lexical_peak + 1).unwrap();
    let under_pressure = native.memory_used();
    assert_eq!(memory.limit_bytes() - under_pressure, lexical_peak - 1);
    let mut error = 0;
    let status = unsafe { (abi().statement_set_sql)(statement, replacement_sql.as_ptr(), replacement_sql.len(), &mut error) };
    memory_exhausted(status, error);
    assert_eq!(native.memory_used(), under_pressure);
    drop(pressure);
    assert_eq!(native.memory_used(), with_control);

    ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
    let mut schema = FFI_ArrowSchema::empty();
    ok(unsafe { (abi().statement_schema)(statement, operation, 0, &mut schema, &mut error) }, error);
    assert_eq!(Schema::try_from(&schema).unwrap().field(0).name(), "application_name");
    drop(schema);
    assert_eq!(native.memory_used(), with_control);

    let pressure = memory.reserve(headroom - lexical_peak).unwrap();
    assert_eq!(memory.limit_bytes() - native.memory_used(), lexical_peak);
    native.set_sql(statement, replacement_sql);
    assert_eq!(native.memory_used(), memory.limit_bytes() - lexical_peak - control_bytes + sql_bytes);
    drop(pressure);
    assert_eq!(native.memory_used(), with_control - control_bytes + sql_bytes);
    ok(unsafe { (abi().close)(statement, &mut error) }, error);
    assert_eq!(native.memory_used(), with_control - control_bytes);

    let bulk_baseline = native.memory_used();
    let ignored_prefix = format!("SELECT '{}.public.items", "x".repeat(16_384));
    let mut bulk_bytes = None;
    for target in ["items", "public.items", ignored_prefix.as_str()] {
        let mut bulk = 0;
        ok(unsafe { (abi().statement_new)(native.session, target.as_ptr(), target.len(), 1, &mut bulk, &mut error) }, error);
        let retained = native.memory_used() - bulk_baseline;
        assert_eq!(*bulk_bytes.get_or_insert(retained), retained);
        ok(unsafe { (abi().close)(bulk, &mut error) }, error);
        assert_eq!(retained - (native.memory_used() - bulk_baseline), "public".len() + "items".len() + 256);
        ok(unsafe { (abi().release)(bulk, &mut error) }, error);
        assert_eq!(native.memory_used(), bulk_baseline);
    }
}

#[test]
fn show_latest_submitted_after_async_submit_does_not_await_a_future_token() {
    use rtdb_auth::{Right, RightSet};

    let mut native = Native::open();
    native.admit_session_rights(RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected));
    let session = handles::session(native.session).unwrap();
    let operation = native.operation();
    let update = native.statement("INSERT INTO docs (_id) VALUES (1)");
    let mut error = 0;
    let mut affected = 0;
    ok(unsafe { (abi().session_action)(native.session, operation, 0, &mut error) }, error);
    ok(unsafe { (abi().statement_update)(update, operation, &mut affected, &mut error) }, error);
    ok(unsafe { (abi().session_action)(native.session, operation, 6, &mut error) }, error);
    {
        let session_handle = Arc::clone(&session);
        let catalog = native.catalog();
        session.region.run(move || async move {
            let mut session = session_handle.session().await?;
            let future = rtdb_format::basis::encode_tx_basis(&rtdb_value::position::TxBasis { databases: std::collections::BTreeMap::from([(catalog, vec![rtdb_value::position::TxId(i64::MAX)])]) });
            session.state_mut().set_await_token(Some(future))
        }).unwrap();
    }
    let statement = native.statement("SHOW latest_submitted_tx");
    let statement = handles::statement(statement).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let cancellation = token.clone();
    let (sender, receiver) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || { let result = statement.query(&token).and_then(|cursor| cursor.deliver(Ok, std::convert::identity)).map(|batch| batch.unwrap().batch().num_rows()); let _ = sender.send(result); });
    let result = receiver.recv_timeout(std::time::Duration::from_secs(2));
    cancellation.cancel(); worker.join().unwrap();
    assert_eq!(result.unwrap().unwrap(), 1);
}

#[test]
fn concurrent_close_cancels_admitted_work_before_joining() {
    let native = Native::open();
    let region = Arc::clone(&handles::database(native.database).unwrap().0);
    let waiting = Arc::clone(&region); let barrier = Arc::new(Barrier::new(2)); let entered = Arc::clone(&barrier);
    let thread = std::thread::spawn(move || {
        let _admitted = waiting.enter().unwrap();
        let token = waiting.server.node().cancellation().child_token();
        entered.wait();
        waiting.run(move || async move { token.cancelled().await; Ok(()) }).unwrap();
    });
    barrier.wait(); region.close().unwrap(); thread.join().unwrap(); assert!(region.enter().is_err());
}

#[test]
fn adbc_set_reaches_a_bound_arrow_list_with_null_components() {
    let mut native = Native::open();
    let operation = native.operation();
    let handle = native.statement("SET TIME ZONE CASE WHEN CARDINALITY(?) = 3 THEN 'Europe/Paris' ELSE 'UTC' END");
    let statement = handles::statement(handle).unwrap();
    let token = handles::cancellation(operation, &statement.session).unwrap();
    statement.prepare(&token).unwrap();
    let values = arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Float64Type, _, _>([
        Some([Some(-0.0), None, Some(1.25)]),
    ]);
    let batch = RecordBatch::try_from_iter([("", Arc::new(values) as arrow_array::ArrayRef)]).unwrap();
    let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
    statement.bind(unsafe { arrow::import_arguments(&mut array, &mut schema, statement.session.region.memory()) }.unwrap()).unwrap();
    assert_eq!(statement.update(&token).unwrap(), -1);
    let show = native.statement("SHOW TIME ZONE");
    assert_eq!(native.query_value(show, operation), rtdb_value::value::Value::Utf8("Europe/Paris".into()));
}

#[test]
fn session_configure_applies_protobuf_settings_and_enforces_read_write_client_key() {
    let mut native = Native::open();
    let operation = native.operation();
    let mut error = 0;

    let settings = rtdb_wire::session::v1::Settings {
        timezone: Some("Europe/Paris".into()),
        application_name: Some("configured-app".into()),
        ..Default::default()
    }
    .encode_to_vec();
    let rw_keyed = rtdb_wire::session::v1::TxnCharacteristics {
        access: Some(rtdb_wire::session::v1::txn_characteristics::Access::ReadWrite(
            rtdb_wire::session::v1::ReadWriteCharacteristics {
                key: Some(rtdb_wire::session::v1::ClientKey {
                    horizon_micros: 1_900_000_000_000_000,
                    key_nonce: vec![1; 16],
                }),
            },
        )),
    }
    .encode_to_vec();
    ok(unsafe {
        (abi().session_configure)(
            native.session, operation,
            settings.as_ptr(), settings.len(),
            rw_keyed.as_ptr(), rw_keyed.len(),
            &mut error,
        )
    }, error);

    // Switching a keyed read-write transaction to READ ONLY is refused with TransactionCharacteristicsFixed.
    let ro = rtdb_wire::session::v1::TxnCharacteristics {
        access: Some(rtdb_wire::session::v1::txn_characteristics::Access::ReadOnly(
            rtdb_wire::session::v1::ReadOnlyCharacteristics {},
        )),
    }
    .encode_to_vec();
    let refused = unsafe {
        (abi().session_configure)(
            native.session, operation,
            std::ptr::null(), 0,
            ro.as_ptr(), ro.len(),
            &mut error,
        )
    };
    assert_eq!(refused, 1);
    let mut slice = RtdbSlice { data: std::ptr::null(), length: 0 };
    let mut read_error = 0;
    ok(unsafe { (abi().error_bytes)(error, &mut slice, &mut read_error) }, read_error);
    let decoded = rtdb_wire::error_codec::decode_error_bytes(unsafe {
        std::slice::from_raw_parts(slice.data, slice.length)
    }).unwrap();
    ok(unsafe { (abi().release)(error, &mut read_error) }, read_error);
    error = 0;
    assert_eq!(decoded.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::TransactionCharacteristicsFixed)
    );
    ok(unsafe { (abi().session_action)(native.session, operation, 7, &mut error) }, error);

    let mut info_handle = 0;
    ok(unsafe { (abi().session_driver_info)(native.session, &mut info_handle, &mut error) }, error);
    ok(unsafe { (abi().bytes)(info_handle, &mut slice, &mut error) }, error);
    let info: serde_json::Value = serde_json::from_slice(unsafe {
        std::slice::from_raw_parts(slice.data, slice.length)
    }).unwrap();
    assert_eq!(info["server_name"], "RTDB");
    ok(unsafe { (abi().release)(info_handle, &mut error) }, error);
}

#[test]
fn embedded_ffi_calls_succeed_from_a_constrained_host_thread_stack() {
    std::thread::Builder::new()
        .name("small-host-stack".into())
        .stack_size(512 * 1024)
        .spawn(|| {
            let identity = Cell::get().take();
            let config = identity.configuration.as_bytes();
            let name = fresh_name();
            let app = b"constrained-stack";
            let (mut database, mut error) = (0, 0);
            ok(unsafe {
                (abi().database_attach)(
                    config.as_ptr(), config.len(), name.as_ptr(), name.len(), 256 * 1024 * 1024,
                    &mut database, &mut error,
                )
            }, error);
            let mut native = Native { database, session: 0, retained: Vec::new(), name, _identity: Some(identity) };
            ok(unsafe {
                (abi().session_open)(
                    database, native.name.as_ptr(), native.name.len(), app.as_ptr(), app.len(),
                    0, std::ptr::null(), 0, std::ptr::null(), 0, &mut native.session, &mut error,
                )
            }, error);
            let session = native.session;
            let operation = native.operation();

            let insert_sql = b"INSERT INTO docs (_id, v) VALUES (1, 'ok')";
            let (mut insert_stmt, mut affected) = (0, 0i64);
            ok(unsafe { (abi().statement_new)(session, insert_sql.as_ptr(), insert_sql.len(), 0, &mut insert_stmt, &mut error) }, error);
            native.retained.push(insert_stmt);
            ok(unsafe { (abi().statement_update)(insert_stmt, operation, &mut affected, &mut error) }, error);
            ok(unsafe { (abi().close)(insert_stmt, &mut error) }, error);

            let sql = b"SELECT _id, v FROM docs";
            let (mut statement, mut cursor, mut present) = (0, 0, 0u32);
            let mut array = FFI_ArrowArray::empty();
            let mut schema = FFI_ArrowSchema::empty();
            ok(unsafe { (abi().statement_new)(session, sql.as_ptr(), sql.len(), 0, &mut statement, &mut error) }, error);
            native.retained.push(statement);
            ok(unsafe { (abi().statement_prepare)(statement, operation, &mut error) }, error);
            ok(unsafe { (abi().statement_query)(statement, operation, &mut cursor, &mut error) }, error);
            native.retained.push(cursor);
            ok(unsafe { (abi().cursor_next)(cursor, &mut array, &mut schema, &mut present, &mut error) }, error);
            assert_eq!(present, 1);
            let rows = StructArray::from(unsafe { from_ffi(array, &schema) }.unwrap());
            assert_eq!(rows.len(), 1);
            ok(unsafe { (abi().close)(cursor, &mut error) }, error);
            ok(unsafe { (abi().close)(statement, &mut error) }, error);
            ok(unsafe { (abi().close)(session, &mut error) }, error);
            ok(unsafe { (abi().close)(database, &mut error) }, error);
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn an_idle_cursor_that_must_go_answers_why_and_its_region_forgets_it() {
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let held = Arc::clone(&session.region.held);
    let sessions = held.judgements().len();

    let query = native.statement("SELECT 1");
    let cursor = handles::statement(query).unwrap().query(&token).unwrap();
    assert_eq!(held.judgements().len(), sessions + 1);
    let judged = Arc::clone(&held);
    session.region.run(move || async move { for judgement in judged.judgements() { judgement.await; } Ok(()) }).unwrap();
    assert!(cursor.deliver(Ok, std::convert::identity).unwrap().is_some(), "a read that no erase concerns goes on");

    cursor.refuse(rtdb_value::error::Anomaly::from_code(rtdb_session::errors::TX_FAILED, "The read must go"));
    for _ in 0..2 {
        assert_eq!(cursor.deliver(Ok, std::convert::identity).err().unwrap().code, rtdb_session::errors::TX_FAILED);
    }
    drop(cursor);
    assert_eq!(held.judgements().len(), sessions);
}
