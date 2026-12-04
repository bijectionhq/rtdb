use rtdb_types::StructFields;
use std::sync::{Arc, Barrier};
use arrow_array::{Array, Int64Array, RecordBatch, StructArray, ffi::from_ffi};
use arrow_schema::{DataType, Field, Schema};
use rtdb_columnar::{MemoryBudget, OwnedBatch};
use super::*;

fn ok(status: i32, error: u64) {
    if status != 0 {
        let message = match handles::get(error) { Ok(Handle::Error(error)) => error.error.to_string(), _ => "diagnostic unavailable".into() };
        let _ = handles::release(error);
        panic!("{message}");
    }
    assert_eq!(error, 0);
}

fn incorrect(status: i32, error: u64, code: &str) { incorrect_anomaly(status, error, code); }

fn incorrect_anomaly(status: i32, error: u64, code: &str) -> rtdb_types::Anomaly {
    assert_eq!(status, 1);
    let Handle::Error(diagnostic) = handles::get(error).unwrap() else { panic!("expected diagnostic") };
    handles::release(error).unwrap();
    assert_eq!(diagnostic.error.category, AnomalyCategory::Incorrect);
    assert_eq!(diagnostic.error.code, code);
    (*diagnostic.error).clone()
}

struct Native { database: u64, session: u64, retained: Vec<u64> }

#[test]
fn flush_all_validates_timeout_and_refuses_closed_handles() {
    let native = Native::open();
    let mut error = 0;
    for timeout in [0, -1] {
        let status = unsafe { rtdb_v1_database_flush_all(native.database, timeout, &mut error) };
        incorrect(status, error, "rtdb.ffi/invalid-argument");
    }
    ok(unsafe { rtdb_v1_close(native.database, &mut error) }, error);
    let status = unsafe { rtdb_v1_database_flush_all(native.database, 1_000_000, &mut error) };
    incorrect(status, error, "rtdb.ffi/closed");
}

#[test]
fn sync_all_validates_timeout_waits_on_an_open_node_and_refuses_closed_handles() {
    let native = Native::open();
    let mut error = 0;
    for timeout in [0, -1] {
        let status = unsafe { rtdb_v1_database_sync_all(native.database, timeout, &mut error) };
        incorrect(status, error, "rtdb.ffi/invalid-argument");
    }
    ok(unsafe { rtdb_v1_database_sync_all(native.database, 1_000_000_000, &mut error) }, error);
    ok(unsafe { rtdb_v1_close(native.database, &mut error) }, error);
    let status = unsafe { rtdb_v1_database_sync_all(native.database, 1_000_000, &mut error) };
    incorrect(status, error, "rtdb.ffi/closed");
}

#[test]
fn compact_waits_for_manual_output_to_become_visible() {
    let mut native = Native::open_yaml(b"server: null\nflightSql: null\ncompactor: {threads: 1, automatic: false}\n");
    let node = handles::database(native.database).unwrap().0.server.node().clone();
    let database = node.catalog().database("xtdb").unwrap();
    let table = rtdb_types::TableRef::new("public", "docs");
    let mut error = 0;
    for value in [1, 2] {
        let handle = native.statement(&format!("INSERT INTO docs (_id) VALUES ({value})"));
        let statement = handles::statement(handle).unwrap();
        let token = handles::cancellation(native.operation(), &statement.session).unwrap();
        statement.update(&token).unwrap();
        ok(unsafe { rtdb_v1_database_flush_all(native.database, 5_000_000_000, &mut error) }, error);
    }
    let before = database.trie_catalog();
    let before = before.current_tries(&table);
    assert_eq!(before.len(), 2);
    assert!(before.iter().all(|trie| trie.key.level() == 0));

    let name = b"xtdb";
    let status = unsafe { rtdb_v1_database_compact(native.database, name.as_ptr(), name.len(), 0, &mut error) };
    incorrect(status, error, "rtdb.ffi/invalid-argument");
    ok(unsafe { rtdb_v1_database_compact(native.database, name.as_ptr(), name.len(), 5_000_000_000, &mut error) }, error);
    let after = database.trie_catalog();
    let after = after.current_tries(&table);
    assert!(!after.is_empty() && after.iter().all(|trie| trie.key.level() > 0));
}

#[test]
fn pgwire_port_reports_the_bound_listener_or_its_absence() {
    let port = |native: &Native| { let mut port = 0; let mut error = 0; ok(unsafe { rtdb_v1_database_pgwire_port(native.database, &mut port, &mut error) }, error); port };
    assert_eq!(port(&Native::open()), -1);
    let listening = Native::open_yaml(b"server:\n  port: 0\nflightSql: null\nnodeId: ffi-port-test\n");
    let bound = port(&listening);
    assert!(bound > 0);
    assert!(std::net::TcpStream::connect(("127.0.0.1", bound as u16)).is_ok());
}

#[test]
fn pgwire_client_host_is_the_bound_address_or_localhost_for_a_wildcard() {
    let host = |native: &Native| {
        let (mut buffer, mut length, mut error) = ([0u8; 64], 0usize, 0);
        ok(unsafe { rtdb_v1_database_pgwire_client_host(native.database, buffer.as_mut_ptr(), buffer.len(), &mut length, &mut error) }, error);
        String::from_utf8(buffer[..length].to_vec()).unwrap()
    };
    assert_eq!(host(&Native::open()), "");
    assert_eq!(host(&Native::open_yaml(b"server:\n  port: 0\n  host: 127.0.0.1\nflightSql: null\nnodeId: ffi-host-test\n")), "127.0.0.1");
    assert_eq!(host(&Native::open_yaml(b"server:\n  port: 0\n  host: '*'\nflightSql: null\nnodeId: ffi-wildcard-host-test\n")), "localhost");
}

#[test]
fn flight_sql_port_reports_the_bound_listener_or_its_absence() {
    let port = |native: &Native| { let mut port = 0; let mut error = 0; ok(unsafe { rtdb_v1_database_flight_sql_port(native.database, &mut port, &mut error) }, error); port };
    assert_eq!(port(&Native::open()), -1);
    let listening = Native::open_yaml(b"server: null\nflightSql:\n  port: 0\nnodeId: ffi-flight-port-test\n");
    let bound = port(&listening);
    assert!(bound > 0);
    assert!(std::net::TcpStream::connect(("127.0.0.1", bound as u16)).is_ok());
}

#[test]
fn read_only_pgwire_and_healthz_ports_report_the_bound_listeners() {
    let ports = |native: &Native| {
        let (mut pgwire, mut healthz, mut error) = (0, 0, 0);
        ok(unsafe { rtdb_v1_database_read_only_pgwire_port(native.database, &mut pgwire, &mut error) }, error);
        ok(unsafe { rtdb_v1_database_healthz_port(native.database, &mut healthz, &mut error) }, error);
        (pgwire, healthz)
    };
    assert_eq!(ports(&Native::open()), (-1, -1));
    let listening = Native::open_yaml(b"server: { port: -1, readOnlyPort: 0, host: 127.0.0.1 }\nflightSql: null\nhealthz: { port: 0 }\n");
    let (pgwire, healthz) = ports(&listening);
    assert!(pgwire > 0);
    assert!(healthz > 0);
    let (mut host, mut length, mut error) = ([0; 64], 0, 0);
    ok(unsafe { rtdb_v1_database_read_only_pgwire_client_host(listening.database, host.as_mut_ptr(), host.len(), &mut length, &mut error) }, error);
    assert_eq!(&host[..length], b"127.0.0.1");
    ok(unsafe { rtdb_v1_close(listening.database, &mut error) }, error);
    let status = unsafe { rtdb_v1_database_healthz_port(listening.database, std::ptr::null_mut(), &mut error) };
    incorrect(status, error, "rtdb.ffi/closed");
}

#[test]
fn structured_commit_keeps_the_abort_after_the_session_closes() {
    let mut native = Native::open();
    let operation = native.operation();
    let mut error = 0;
    let mut result = RtdbCommitResult::default();
    ok(unsafe { rtdb_v1_session_commit_result(native.session, operation, 0, &mut result, &mut error) }, error);
    assert_eq!(result.kind, 0);
    assert_eq!(result.diagnostic, 0);

    let null = std::ptr::null();
    ok(unsafe { rtdb_v1_session_begin_write_only(native.session, operation, null, 0, std::ptr::null(), null, 0, 0, &mut error) }, error);
    let assertion = native.statement("ASSERT FALSE");
    let mut affected = 0;
    ok(unsafe { rtdb_v1_statement_update(assertion, operation, &mut affected, &mut error) }, error);
    ok(unsafe { rtdb_v1_session_commit_result(native.session, operation, 0, &mut result, &mut error) }, error);
    assert_eq!(result.kind, 3);
    assert_ne!(result.diagnostic, 0);
    ok(unsafe { rtdb_v1_close(native.database, &mut error) }, error);

    let mut code = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { rtdb_v1_error_field(result.diagnostic, 1, &mut code, &mut error) }, error);
    assert_eq!(unsafe { std::slice::from_raw_parts(code.data, code.length) }, b"xtdb/assert-failed");
    ok(unsafe { rtdb_v1_release(result.diagnostic, &mut error) }, error);
}

#[test]
fn a_principal_is_bound_to_its_region_and_a_session_retains_it() {
    let native = Native::open();
    let other = Native::open();
    let mut error = 0;
    let mut principal = 0;
    let user = b"embedded user";
    ok(unsafe { auth::rtdb_v1_database_authenticate(native.database, 1, user.as_ptr(), user.len(), std::ptr::null(), 0, &mut principal, &mut error) }, error);
    let name = b"xtdb";
    let mut session = 0;
    let status = unsafe { auth::rtdb_v1_session_open_as(other.database, name.as_ptr(), name.len(), principal, &mut session, &mut error) };
    incorrect(status, error, "rtdb.ffi/invalid-argument");
    assert_eq!(session, 0);
    ok(unsafe { auth::rtdb_v1_session_open_as(native.database, name.as_ptr(), name.len(), principal, &mut session, &mut error) }, error);
    ok(unsafe { rtdb_v1_release(principal, &mut error) }, error);

    let mut identity = 0;
    ok(unsafe { auth::rtdb_v1_session_user_id(session, &mut identity, &mut error) }, error);
    let mut value = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { rtdb_v1_bytes(identity, &mut value, &mut error) }, error);
    assert_eq!(unsafe { std::slice::from_raw_parts(value.data, value.length) }, user);
    ok(unsafe { rtdb_v1_release(identity, &mut error) }, error);
    ok(unsafe { rtdb_v1_close(session, &mut error) }, error);
    ok(unsafe { rtdb_v1_release(session, &mut error) }, error);
}

#[test]
fn typed_statement_schema_borrows_fields_by_position_and_exports_independent_metadata() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT ? AS a, ? AS b");
    let mut error = 0;
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
    let uri = Field::new("same", DataType::Utf8, true).with_metadata([
        (rtdb_columnar::EXTENSION_NAME_KEY.into(), "uri".into()),
        (rtdb_columnar::EXTENSION_METADATA_KEY.into(), String::new()),
    ].into());
    let fields = Schema::new(vec![Field::new("same", DataType::Int64, false), uri.clone()]);
    let parameters = FFI_ArrowSchema::try_from(&fields).unwrap();
    let missing = FFI_ArrowSchema::try_from(&Schema::empty()).unwrap();
    let mut out = FFI_ArrowSchema::empty();
    let status = unsafe { rtdb_v1_statement_schema_with_parameters(statement, operation, &missing, &mut out, &mut error) };
    incorrect(status, error, "xtdb/parameter-count-mismatch");
    assert!(missing.release.is_some());
    assert!(out.release.is_none());

    ok(unsafe { rtdb_v1_statement_schema_with_parameters(statement, operation, &parameters, &mut out, &mut error) }, error);
    assert!(parameters.release.is_some());
    assert_eq!(Schema::try_from(&parameters).unwrap(), fields);
    drop(parameters);
    drop(native);

    let schema = Schema::try_from(&out).unwrap();
    assert_eq!(schema.field(0), &Field::new("a", DataType::Int64, false));
    assert_eq!(schema.field(1), &uri.with_name("b"));
}

#[test]
fn diagnostic_slices_distinguish_absent_empty_and_present_messages_through_retain() {
    for message in [None, Some(String::new()), Some("échec".into())] {
        let original = handles::diagnostic(Anomaly::new_nullable(AnomalyCategory::Fault, "test/error", message.clone()));
        assert_ne!(original, 1);
        let mut retained = 0; let mut error = 0;
        ok(unsafe { rtdb_v1_retain(original, &mut retained, &mut error) }, error);
        handles::release(original).unwrap();
        let mut slice = RtdbSlice { data: std::ptr::null(), length: 0 };
        ok(unsafe { rtdb_v1_error_field(retained, 2, &mut slice, &mut error) }, error);
        assert_eq!(slice.data.is_null(), message.is_none());
        assert_eq!(slice.length, message.as_ref().map_or(0, String::len));
        if let Some(message) = &message { assert_eq!(unsafe { std::slice::from_raw_parts(slice.data, slice.length) }, message.as_bytes()); }
        for (field, expected) in [(0, b"fault".as_slice()), (1, b"test/error".as_slice())] {
            ok(unsafe { rtdb_v1_error_field(retained, field, &mut slice, &mut error) }, error);
            assert_eq!(unsafe { std::slice::from_raw_parts(slice.data, slice.length) }, expected);
        }
        ok(unsafe { rtdb_v1_error_field(retained, 3, &mut slice, &mut error) }, error);
        assert!(!slice.data.is_null());
        let decoded = rtdb_format::transit::decode_anomaly(unsafe { std::slice::from_raw_parts(slice.data, slice.length) }).unwrap();
        assert_eq!(decoded.message, message);
        handles::release(retained).unwrap();
    }
}

#[test]
fn database_properties_reject_unknown_and_oversized_inputs_before_node_configuration() {
    let yaml = b"not: [valid YAML";
    for properties in [r#"{"xtdb.vector.null-checks":"false"}"#,r#"{"java.util.Arrays.useLegacyMergeSort":true}"#] {
        let mut database = 42;let mut error = 0;
        assert_eq!(unsafe { rtdb_v1_database_open_with_properties(yaml.as_ptr(),yaml.len(),1 << 20,properties.as_ptr(),properties.len(),&mut database,&mut error) },1);
        assert_eq!(database,0);
        let Handle::Error(diagnostic) = handles::get(error).unwrap() else { panic!("expected diagnostic") };
        assert_eq!(diagnostic.error.code,"xtdb/invalid-node-config");
        assert!(diagnostic.error.message.as_deref().is_some_and(|message| message.contains("system propert")));
        handles::release(error).unwrap();
    }
    let mut database = 42;let mut error = 0;
    assert_eq!(unsafe { rtdb_v1_database_open_with_properties(yaml.as_ptr(),yaml.len(),1 << 20,std::ptr::null(),4097,&mut database,&mut error) },1);
    assert_eq!(database,0);
    let Handle::Error(diagnostic) = handles::get(error).unwrap() else { panic!("expected diagnostic") };
    assert!(diagnostic.error.message.as_deref().is_some_and(|message| message.contains("4096")));handles::release(error).unwrap();
}

impl Native {
    fn open() -> Self {
        Self::open_yaml(b"server: null\nflightSql: null\nnodeId: ffi-test\n")
    }
    fn open_yaml(yaml: &[u8]) -> Self {
        let mut database = 0; let mut session = 0; let mut error = 0;
        ok(unsafe { rtdb_v1_database_open(yaml.as_ptr(), yaml.len(), 512 * 1024 * 1024, &mut database, &mut error) }, error);
        ok(unsafe { rtdb_v1_session_open(database, b"xtdb".as_ptr(), 4, 0, std::ptr::null(), 0, std::ptr::null(), 0, &mut session, &mut error) }, error);
        Self { database, session, retained: Vec::new() }
    }
    fn operation(&mut self) -> u64 {
        let mut out = 0; let mut error = 0;
        ok(unsafe { rtdb_v1_operation_new(self.session, &mut out, &mut error) }, error); self.retained.push(out); out
    }
    fn statement(&mut self, sql: &str) -> u64 {
        let mut out = 0; let mut error = 0;
        ok(unsafe { rtdb_v1_statement_new(self.session, sql.as_ptr(), sql.len(), 0, &mut out, &mut error) }, error); self.retained.push(out); out
    }
    fn set_sql(&self, statement: u64, sql: &str) {
        let mut error = 0;
        ok(unsafe { rtdb_v1_statement_set_sql(statement, sql.as_ptr(), sql.len(), &mut error) }, error);
    }
    fn memory_used(&self) -> usize {
        let mut used = 0;
        let mut error = 0;
        ok(unsafe { rtdb_v1_memory_used(self.database, &mut used, &mut error) }, error);
        used
    }
    fn query(&mut self, statement: u64, operation: u64) -> u64 {
        let mut out = 0; let mut error = 0;
        ok(unsafe { rtdb_v1_statement_query(statement, operation, &mut out, &mut error) }, error); self.retained.push(out); out
    }
    fn query_value(&mut self, statement: u64, operation: u64) -> rtdb_types::Value {
        let cursor = self.query(statement, operation);
        let mut array = FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        let mut present = 0;
        let mut error = 0;
        ok(unsafe { rtdb_v1_cursor_next(cursor, &mut array, &mut schema, &mut present, &mut error) }, error);
        assert_eq!(present, 1);
        let rows = StructArray::from(unsafe { from_ffi(array, &schema) }.unwrap());
        assert_eq!(rows.len(), 1);
        let field = Field::try_from(schema.child(0)).unwrap();
        rtdb_columnar::read_value(&field, rows.column(0).as_ref(), 0).unwrap()
    }
}
impl Drop for Native {
    fn drop(&mut self) {
        for handle in self.retained.drain(..).rev() { let _ = handles::release(handle); }
        let _ = handles::release(self.session); let _ = handles::release(self.database);
    }
}

#[test]
fn adbc_virtual_endpoints_keep_declared_schema_and_conformed_null_buffers() {
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let statement = native.statement("SELECT _valid_from,_valid_time FROM pg_catalog.pg_namespace LIMIT 1");
    let statement = handles::statement(statement).unwrap();
    statement.prepare(&token).unwrap();
    let prepared = statement.schema(false, &token).unwrap();
    assert!(!prepared.schema.field(0).is_nullable());
    let cursor = statement.query(&token).unwrap();
    assert_eq!(cursor.schema().as_ref(), &prepared.schema);
    let batch = cursor.next().unwrap().unwrap();
    assert!(Arc::ptr_eq(batch.declared_schema(), cursor.schema()));
    assert_eq!(batch.batch().column(0).null_count(), 1);
    assert!(batch.batch().schema().field(0).is_nullable());
    let (array, schema) = arrow::export_declared_batch(batch, session.region.memory()).unwrap();
    let exported = Schema::try_from(&schema).unwrap();
    assert_eq!(&exported, cursor.schema().as_ref());
    assert_eq!(array.child(0).null_count(), 1);
    assert!(cursor.next().unwrap().is_none());
    drop(array); drop(schema);
}

#[test]
fn statement_captures_creation_catalog_for_prepare_schema_and_reexecution() {
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let insert = native.statement("INSERT INTO docs (_id, label) VALUES (1, 'first')");
    handles::statement(insert).unwrap().update(&token).unwrap();
    let prepared = native.statement("SELECT label FROM docs");
    let prepared = handles::statement(prepared).unwrap();
    prepared.prepare(&token).unwrap();
    let deferred = native.statement("SELECT label FROM docs");
    let deferred = handles::statement(deferred).unwrap();
    let dml = native.statement("INSERT INTO docs (_id, label) VALUES (3, 'third')");
    {
        let session_handle = Arc::clone(&session);
        let token = token.clone();
        session.region.run(move || async move {
            let mut state = session_handle.state.lock().await;
            state.execute_control(&rtdb_plan::ControlStatement::AttachDatabase { name: "other".into(), configuration_yaml: None, source: "ATTACH DATABASE other".into() }, &[], &token).await?;
            state.state_mut().set_database("other")
        }).unwrap();
    }
    let insert = native.statement("INSERT INTO docs (_id, label) VALUES (2, 'second')");
    handles::statement(insert).unwrap().update(&token).unwrap();
    handles::statement(dml).unwrap().update(&token).unwrap();
    for statement in [&prepared, &deferred] {
        statement.prepare(&token).unwrap();
        assert_eq!(statement.schema(false, &token).unwrap().schema.field(0).name(), "label");
        for _ in 0..2 {
            let cursor = statement.query(&token).unwrap();
            let batch = cursor.next().unwrap().unwrap();
            assert_eq!(batch.batch().num_rows(), 1);
            assert_eq!(rtdb_columnar::read_value(batch.batch().schema().field(0), batch.batch().column(0).as_ref(), 0).unwrap(), rtdb_types::Value::Utf8("first".into()));
            assert!(cursor.next().unwrap().is_none());
            drop(cursor);
            assert!(!token.is_cancelled());
        }
    }
    deferred.replace_source("SELECT label FROM docs", false).unwrap();
    let batch = deferred.query(&token).unwrap().next().unwrap().unwrap();
    assert_eq!(rtdb_columnar::read_value(batch.batch().schema().field(0), batch.batch().column(0).as_ref(), 0).unwrap(), rtdb_types::Value::Utf8("first".into()));
    let current = native.statement("SELECT label FROM docs");
    assert_eq!(handles::statement(current).unwrap().query(&token).unwrap().next().unwrap().unwrap().batch().num_rows(), 2);
    assert_eq!(session.state.blocking_lock().state().database(), "other");
}

#[test]
fn adbc_session_show_survives_failed_transaction_while_queries_and_pgwire_show_reject() {
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    {
        let mut connection = session.state.blocking_lock();
        connection.state_mut().set_parameter("application_name", Some("inspectable".into())).unwrap();
        connection.state_mut().begin().unwrap();
        connection.state_mut().fail_transaction();
    }
    let show = native.statement("SHOW application_name");
    let show = handles::statement(show).unwrap();
    show.prepare(&token).unwrap();
    let batch = show.query(&token).unwrap().next().unwrap().unwrap();
    assert_eq!(rtdb_columnar::read_value(batch.batch().schema().field(0), batch.batch().column(0).as_ref(), 0).unwrap(), rtdb_types::Value::Utf8("inspectable".into()));
    for sql in ["SELECT 1", "SHOW TIME ZONE", "SHOW SNAPSHOT_TOKEN"] {
        let statement = native.statement(sql);
        assert_eq!(handles::statement(statement).unwrap().query(&token).err().unwrap().code, "xtdb/tx-failed");
    }
    let error = {
        let session_handle = Arc::clone(&session);
        let token = token.clone();
        session.region.run(move || async move {
            session_handle.state.lock().await.execute_control_with(&rtdb_plan::ControlStatement::Show { name: "application_name".into() }, &[], &token, rtdb_node::ControlExecutionOptions { frontend: rtdb_node::ControlFrontend::PostgreSql, implicit_transaction: false }).await.map(|_| ())
        })
    }.unwrap_err();
    assert_eq!(error.code, "xtdb/tx-failed");
    assert_eq!(session.state.blocking_lock().state().status(), rtdb_node::TransactionStatus::Failed);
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
        let mut native = Native::open();
        let statement = native.statement("SELECT 42 AS answer");
        let operation = native.operation();
        let cursor = native.query(statement, operation);
        let memory = Arc::clone(handles::database(native.database).unwrap().0.memory());
        let mut array = FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        let mut present = 0;
        let mut error = 0;
        if array_only {
            ok(unsafe { rtdb_v1_cursor_schema(cursor, &mut schema, &mut error) }, error);
            ok(unsafe { rtdb_v1_cursor_next_array(cursor, &mut array, &mut present, &mut error) }, error);
        } else {
            ok(unsafe { rtdb_v1_cursor_next(cursor, &mut array, &mut schema, &mut present, &mut error) }, error);
        }
        assert_eq!(present, 1);
        ok(unsafe { rtdb_v1_close(statement, &mut error) }, error);
        ok(unsafe { rtdb_v1_close(cursor, &mut error) }, error);
        ok(unsafe { rtdb_v1_close(native.database, &mut error) }, error);
        drop(native);
        let imported = unsafe { from_ffi(array, &schema) }.unwrap();
        let rows = StructArray::from(imported);
        let value = rtdb_columnar::read_value(&Field::try_from(schema.child(0)).unwrap(), rows.column(0).as_ref(), 0).unwrap();
        assert!(matches!(value, rtdb_types::Value::I32(42) | rtdb_types::Value::I64(42)));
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
    let (mut array, mut schema) = arrow::export_batch(OwnedBatch::new(batch, &producer).unwrap(), &producer).unwrap();
    let values = unsafe { arrow::import_arguments(&mut array, &mut schema, &memory) }.unwrap();
    assert!(array.release.is_none()); assert!(schema.release.is_none());
    assert_eq!(producer.used_bytes(), 0);
    let page = values.arguments.single_arrow_page().unwrap();
    assert_ne!(page.batch().column(0).to_data().buffers()[0].as_ptr(), original);
    assert_eq!(&*values.arguments.rows().next().unwrap().unwrap(), &[rtdb_types::Value::I64(3), rtdb_types::Value::I64(7)]);
    assert_eq!(values.names, vec!["", ""]);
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
    let (mut array, mut schema) = arrow::export_batch(OwnedBatch::new(batch, &producer).unwrap(), &producer).unwrap();
    let bound = unsafe { arrow::import_retained_arguments(&mut array, &mut schema, &memory) }.unwrap();
    assert!(array.release.is_none() && schema.release.is_none());
    let batch = bound.arguments.single_arrow_page().unwrap().clone();
    drop(bound);
    assert_eq!(batch.batch().column(0).to_data().buffers()[0].as_ptr(), original);
    assert!(producer.used_bytes() > 0);
    assert!(memory.used_bytes() > 0);
    std::thread::spawn(move || drop(batch)).join().unwrap();
    assert_eq!(producer.used_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn c_data_bind_preserves_empty_shapes_and_schema_metadata() {
    use arrow_array::RecordBatchOptions;
    use rtdb_types::{LogicalType, ScalarType};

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
        for (batch, names, types) in [(&empty_rows, &["second", "first"][..], types.as_slice()), (&empty_columns, &[][..], &[][..])] {
            let mut schema = FFI_ArrowSchema::try_from(batch.schema_ref().as_ref()).unwrap();
            let mut array = FFI_ArrowArray::new(&StructArray::from(batch.clone()).into_data());
            let bound = unsafe { bind(&mut array, &mut schema, &memory) }.unwrap();
            assert!(array.release.is_none() && schema.release.is_none());
            assert_eq!(bound.names, names);
            assert_eq!(bound.arguments.types(), types);
            assert_eq!(bound.arguments.row_count(), batch.num_rows());
            assert_eq!(bound.arguments.single_arrow_page().unwrap().batch().schema_ref(), batch.schema_ref());
            drop(bound);
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}

#[test]
fn c_data_bind_applies_record_slice_before_validating_child_nullability() {
    use arrow_buffer::NullBuffer;
    use rtdb_types::Value;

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
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);

    for bind in [rtdb_v1_statement_bind, rtdb_v1_statement_bind_retained] {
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
    use rtdb_types::Value;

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
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);

    for (column, expected, inside_container) in cases {
        let field = Field::new("", column.data_type().clone(), false);
        let schema = Schema::new(vec![field.clone()]);
        let records = StructArray::new(vec![field].into(), vec![column], None).into_data();
        for bind in [rtdb_v1_statement_bind, rtdb_v1_statement_bind_retained] {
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
            let lists = bound.arguments.single_arrow_page().unwrap().batch().column(0)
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
    use rtdb_types::{LogicalType, ScalarType};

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
    use rtdb_tx::{ArrowArgumentTypes, SqlArguments};

    let memory = MemoryBudget::new(1 << 20);
    let field = Field::new("value", DataType::Decimal128(3, 1), false);
    let extended = rtdb_columnar::with_decimal_scale(field.clone(), -129).unwrap();
    let original = RecordBatch::new_empty(Arc::new(Schema::new(vec![field])));
    let other = RecordBatch::new_empty(Arc::new(Schema::new(vec![extended])));
    let admitted = ArrowArgumentTypes::for_readable_columns(original.schema(), original.columns(), &memory).unwrap();
    let other = OwnedBatch::new(other, &memory).unwrap();
    let error = SqlArguments::from_admitted_arrow_with_canonical_source(other, admitted).unwrap_err();
    assert_eq!(error.code, "rtdb.tx/argument-schema");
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
    for value in [Some(u64::MAX), None] {
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("", DataType::UInt64, true)])), vec![Arc::new(arrow_array::UInt64Array::from(vec![value]))]).unwrap();
        let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
        let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
        let imported = unsafe { arrow::import_arguments(&mut array, &mut schema, statement.session.region.memory()) }.unwrap();
        assert_eq!(imported.arguments.types(), &[rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::U64).maybe()]);
        statement.bind(imported).unwrap();
        let cursor = statement.query(&token).unwrap();
        assert_eq!(cursor.schema().field(0).data_type(), &DataType::Int64);
        let page = cursor.next().unwrap().unwrap();
        let expected = value.map(|_| rtdb_types::Value::I64(-1)).unwrap_or(rtdb_types::Value::Null);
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
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("_id", DataType::UInt64, false), Field::new("v", DataType::UInt64, false)])), vec![Arc::new(arrow_array::UInt64Array::from(vec![u64::MAX])), Arc::new(arrow_array::UInt64Array::from(vec![u64::MAX]))]).unwrap();
    let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
    statement.bind(unsafe { arrow::import_arguments(&mut array, &mut schema, statement.session.region.memory()) }.unwrap()).unwrap();
    assert_eq!(statement.update(&token).unwrap(), 1);
    statement.replace_source("SELECT _id,v FROM unsigned_docs", false).unwrap();
    let cursor = statement.query(&token).unwrap();
    let page = cursor.next().unwrap().unwrap();
    for column in 0..2 { assert_eq!(rtdb_columnar::read_value(page.batch().schema().field(column), page.batch().column(column).as_ref(), 0).unwrap(), rtdb_types::Value::I64(-1)); }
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
        ok(unsafe { rtdb_v1_statement_bind(handle, &mut array, &mut schema, &mut error) }, error);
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

    let mut error = 0;
    ok(unsafe { rtdb_v1_database_flush_all(native.database, 5_000_000_000, &mut error) }, error);
    statement.replace_source("SELECT _id, COSINE_DISTANCE(embedding, ?) AS d, embedding, label FROM vectors ORDER BY d NULLS LAST, _id OFFSET 1 LIMIT 3", false).unwrap();
    statement.prepare(&token).unwrap();
    let query = FixedSizeListArray::try_new(item, 2, Arc::new(Float32Array::from(vec![1.0, 0.0])), None).unwrap();
    let schema = Schema::new(vec![Field::new("", query.data_type().clone(), false)]);
    bind(RecordBatch::try_new(Arc::new(schema), vec![Arc::new(query)]).unwrap());
    let page = statement.query(&token).unwrap().next().unwrap().unwrap();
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
    let batch = OwnedBatch::new(batch, &memory).unwrap();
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
        let batch = OwnedBatch::new(record, &memory).unwrap();
        let original = batch.batch().column(0).to_data().buffers()[0].as_ptr();
        let schema = batch.batch().schema_ref().as_ref();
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
    let batch = OwnedBatch::new(record, &memory).unwrap();
    let dictionary_data = batch.batch().column(0).to_data();
    let values_data = &dictionary_data.child_data()[0];
    let nulls = values_data.nulls().unwrap();
    assert_ne!(values_data.offset(), nulls.offset());
    let original_validity = nulls.buffer().as_ptr();
    let original_values = values_data.buffers()[1].as_ptr();
    drop(dictionary_data);
    let schema = batch.batch().schema_ref().as_ref();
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
            let ty = rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Decimal { precision, scale, bit_width: width });
            let coefficient = arrow_buffer::i256::from_i128(-123).to_be_bytes();
            let value = rtdb_types::Value::Decimal(rtdb_types::DecimalValue::new(coefficient[32-usize::from(width/8)..].to_vec(), precision, scale, width).unwrap());
            let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![rtdb_columnar::to_field("value", &ty).unwrap()])), vec![rtdb_columnar::copy_array(&ty, std::slice::from_ref(&value)).unwrap()]).unwrap();
            let (mut array, mut schema) = arrow::export_batch(OwnedBatch::new(batch, &memory).unwrap(), &memory).unwrap();
            let expected = if width == 128 { format!("d:{precision},{scale}") } else { format!("d:{precision},{scale},{width}") };
            assert_eq!(schema.child(0).format(), expected);
            assert!(!schema.child(0).metadata().unwrap().contains_key(rtdb_columnar::INTERNAL_DECIMAL_SCALE_KEY));
            assert!(!schema.child(0).metadata().unwrap().contains_key(rtdb_columnar::INTERNAL_DECIMAL_PRECISION_KEY));
            let imported = unsafe { arrow::import_arguments(&mut array, &mut schema, &memory) }.unwrap();
            assert_eq!(imported.arguments.types(), &[ty.clone()]);
            assert_eq!(&*imported.arguments.rows().next().unwrap().unwrap(), &[value]);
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
            (rtdb_columnar::INTERNAL_DECIMAL_PRECISION_KEY.to_owned(), "256".to_owned())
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
    for key in [rtdb_columnar::INTERNAL_DECIMAL_SCALE_KEY, rtdb_columnar::INTERNAL_DECIMAL_PRECISION_KEY] {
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
    use rtdb_types::{DecimalValue, LogicalType, ScalarType, Value};
    let memory = MemoryBudget::new(16 * 1024 * 1024);
    let decimal = |scale| LogicalType::Scalar(ScalarType::Decimal { precision: 3, scale, bit_width: 128 });
    let ty = LogicalType::list(LogicalType::from_legs([decimal(i32::MIN), decimal(i32::MAX)])).maybe();
    let value = Value::list([i32::MIN, i32::MAX].into_iter().map(|scale| Value::Decimal(DecimalValue::new((-123i128).to_be_bytes().to_vec(), 3, scale, 128).unwrap())).collect());
    let page = RecordBatch::try_new(Arc::new(Schema::new(vec![rtdb_columnar::to_field("values", &ty).unwrap()])), vec![rtdb_columnar::build_array(&ty, &[Value::Null, value.clone()]).unwrap()]).unwrap();
    let (mut array, mut schema) = arrow::export_batch(OwnedBatch::new(page, &memory).unwrap(), &memory).unwrap();
    let imported = unsafe { arrow::import_arguments(&mut array, &mut schema, &memory) }.unwrap();
    assert_eq!(imported.arguments.types(), &[ty]);
    let mut rows = imported.arguments.rows();
    assert_eq!(&*rows.next().unwrap().unwrap(), &[Value::Null]);
    assert_eq!(&*rows.next().unwrap().unwrap(), &[value]);
    assert!(rows.next().is_none());
    drop(rows);
    drop(imported); assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn cancelling_one_stream_preserves_the_session_and_sibling_stream() {
    let mut native = Native::open();
    let first = native.statement("SELECT 1 AS v"); let first_operation = native.operation(); let first = native.query(first, first_operation);
    let second = native.statement("SELECT 2 AS v"); let second_operation = native.operation(); let second = native.query(second, second_operation);
    let mut error = 0;
    ok(unsafe { rtdb_v1_cancel(first_operation, &mut error) }, error);
    assert!(handles::cursor(first).unwrap().next().is_err());
    assert_eq!(handles::cursor(second).unwrap().next().unwrap().unwrap().batch().num_rows(), 1);
}

#[test]
fn cursor_cancel_and_close_interrupt_active_pulls_without_cancelling_the_operation() {
    use std::{sync::{Barrier, mpsc}, thread, time::Duration};
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    for close in [false, true] {
        let statement = native.statement("SELECT pg_sleep(10.0)");
        let cursor = native.query(statement, operation);
        let value = handles::cursor(cursor).unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let started = Arc::clone(&barrier);
        let reader = Arc::clone(&value);
        let (result, received) = mpsc::channel();
        let worker = thread::spawn(move || {
            started.wait();
            result.send(reader.next().map(|_| ())).unwrap();
        });
        barrier.wait();
        thread::sleep(Duration::from_millis(50));
        let (closed, joined) = mpsc::channel();
        let closer = thread::spawn(move || {
            if close { value.close(); } else {
                let mut error = 0;
                ok(unsafe { rtdb_v1_cancel(cursor, &mut error) }, error);
            }
            closed.send(()).unwrap();
        });
        joined.recv_timeout(Duration::from_secs(3)).unwrap();
        let observed = received.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(matches!(&observed, Err(error) if error.category == rtdb_types::AnomalyCategory::Interrupted), "{observed:?}");
        closer.join().unwrap(); worker.join().unwrap();
        assert!(!token.is_cancelled());
    }
    let statement = native.statement("SELECT 1");
    assert!(handles::statement(statement).unwrap().query(&token).unwrap().next().unwrap().is_some());
}

#[test]
fn adbc_set_query_rejection_has_no_side_effect_and_show_schema_requires_prepare() {
    let mut native = Native::open();
    let operation = native.operation();
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    let set = native.statement("SET application_name = 'changed'");
    let set = handles::statement(set).unwrap();
    assert!(matches!(set.query(&token), Err(error) if error.code == "xtdb/not-a-query"));
    assert_eq!(session.state.blocking_lock().state().parameter("application_name"), None);
    assert!(set.schema(true, &token).unwrap().schema.fields().is_empty());
    let show = native.statement("SHOW application_name");
    let show = handles::statement(show).unwrap();
    assert!(matches!(show.schema(false, &token), Err(error) if error.code == "xtdb.adbc/not-prepared"));
    show.prepare(&token).unwrap();
    assert_eq!(show.schema(false, &token).unwrap().schema.fields()[0].name(), "application_name");
    assert!(matches!(show.update(&token), Err(error) if error.code == "xtdb.adbc/not-an-update"));
}

#[test]
fn adbc_rejected_replacement_keeps_preparation_and_bind_until_valid_sql_is_installed() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT ? AS value");
    let mut error = 0;
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![17]))],
    ).unwrap();
    let mut schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).to_data());
    ok(unsafe { rtdb_v1_statement_bind(statement, &mut array, &mut schema, &mut error) }, error);

    for (sql, code) in [
        ("SELECT 1; SELECT 'unterminated", "xtdb/sql-error"),
        ("SHOW TIME ZONE; SELECT 1", "xtdb/sql-error"),
        ("DISCARD ALL", "xtdb/not-a-query"),
    ] {
        let status = unsafe { rtdb_v1_statement_set_sql(statement, sql.as_ptr(), sql.len(), &mut error) };
        incorrect(status, error, code);
    }
    for sql in ["BEGIN", "START TRANSACTION", "BEGIN READ ONLY", "COMMIT", "COMMIT SYNC", "ROLLBACK"] {
        let mut rejected = u64::MAX;
        let status = unsafe { rtdb_v1_statement_new(native.session, sql.as_ptr(), sql.len(), 0, &mut rejected, &mut error) };
        assert_eq!(rejected, 0);
        incorrect(status, error, "xtdb.adbc/tx-control-as-sql");
        let status = unsafe { rtdb_v1_statement_set_sql(statement, sql.as_ptr(), sql.len(), &mut error) };
        incorrect(status, error, "xtdb.adbc/tx-control-as-sql");
    }

    let mut parameters = FFI_ArrowSchema::empty();
    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 1, &mut parameters, &mut error) }, error);
    assert_eq!(Schema::try_from(&parameters).unwrap().fields().len(), 1);
    assert_eq!(native.query_value(statement, operation), rtdb_types::Value::I64(17));

    for (sql, report) in [
        ("SELEC 1", "line 1:0 mismatched input 'SELEC' expecting {'(', 'ASSERT', "),
        ("SELECT 1 LIMIT ALL", "line 1:15 mismatched input 'ALL' expecting {UNSIGNED_INTEGER, POSTGRES_PARAMETER_SPECIFICATION, '?'}"),
        ("SELECT 1; SELEC 1", "line 1:10 mismatched input 'SELEC' expecting <EOF>"),
    ] {
        native.set_sql(statement, sql);
        let status = unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) };
        let anomaly = incorrect_anomaly(status, error, "xtdb/sql-error");
        let message = anomaly.message.as_deref().unwrap();
        assert!(message.starts_with(&format!("Errors parsing SQL statement:\n  - {report}")), "{message}");
        assert!(anomaly.context.is_empty());
    }

    native.set_sql(statement, "SELECT CAST(42 AS BIGINT) AS value");
    let mut schema = FFI_ArrowSchema::empty();
    let status = unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut schema, &mut error) };
    incorrect(status, error, "xtdb.adbc/not-prepared");
    for _ in 0..2 {
        ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
        assert_eq!(native.query_value(statement, operation), rtdb_types::Value::I64(42));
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
    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut schema, &mut error) }, error);
    assert!(Schema::try_from(&schema).unwrap().fields().is_empty());
    drop(schema);
    let mut affected = 0;
    ok(unsafe { rtdb_v1_statement_update(statement, operation, &mut affected, &mut error) }, error);
    assert_eq!(affected, -1);

    let sql = String::from("SHOW datestyle");
    native.set_sql(statement, &sql);
    drop(sql);
    let mut schema = FFI_ArrowSchema::empty();
    let status = unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut schema, &mut error) };
    incorrect(status, error, "xtdb.adbc/not-prepared");
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut schema, &mut error) }, error);
    let schema = Schema::try_from(&schema).unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "datestyle");
    assert_eq!(native.query_value(statement, operation), rtdb_types::Value::Utf8("ISO".into()));
}

#[test]
fn adbc_prepared_schemas_admit_positional_fields_and_unknown_binding_types() {
    let mut native = Native::open_yaml(
        b"server: null\nflightSql: null\nnodeId: ffi-schema-budget\nindexer: {enabled: false}\ncompactor: {threads: 0}\ngarbageCollector: {enabled: false}\n",
    );
    let operation = native.operation();
    let statement = native.statement("SELECT COALESCE(?, CAST(42 AS BIGINT)) AS typed_value, ? AS unspecified_value");
    let mut error = 0;
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);

    let session = handles::session(native.session).unwrap();
    let memory = session.region.memory();
    let baseline = native.memory_used();
    let headroom = memory.limit_bytes() - baseline;
    let type_bytes = 2 * std::mem::size_of::<rtdb_types::LogicalType>();
    let parameter_bytes = 4096 + 16 * type_bytes;
    let pressure = memory.reserve(headroom - parameter_bytes + 1).unwrap();
    let mut parameters = FFI_ArrowSchema::empty();
    let status = unsafe { rtdb_v1_statement_schema(statement, operation, 1, &mut parameters, &mut error) };
    incorrect(status, error, "rtdb/memory-budget-exceeded");
    assert!(parameters.release.is_none());
    assert_eq!(memory.limit_bytes() - native.memory_used(), parameter_bytes - 1);
    drop(pressure);

    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 1, &mut parameters, &mut error) }, error);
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
        session.region.run(move || async move {
            let mut connection = session_handle.state.lock().await;
            connection.prepare_context_for("xtdb", &token).await
        })
    }.unwrap();
    let context_bytes = native.memory_used() - baseline;
    assert!(context_bytes > 0);
    drop(context);
    assert_eq!(native.memory_used(), baseline);

    let pressure = memory.reserve(headroom - context_bytes - type_bytes + 1).unwrap();
    let mut result = FFI_ArrowSchema::empty();
    let status = unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut result, &mut error) };
    let Handle::Error(diagnostic) = handles::get(error).unwrap() else { panic!("expected diagnostic") };
    let request = format!("Cannot reserve {type_bytes} bytes from budget");
    assert!(diagnostic.error.message.as_deref().is_some_and(|message| message.starts_with(&request)));
    incorrect(status, error, "rtdb/memory-budget-exceeded");
    assert!(result.release.is_none());
    assert_eq!(memory.limit_bytes() - native.memory_used(), context_bytes + type_bytes - 1);
    drop(pressure);

    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut result, &mut error) }, error);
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
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
    ok(unsafe { rtdb_v1_cancel(operation, &mut error) }, error);

    let mut result = FFI_ArrowSchema::empty();
    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut result, &mut error) }, error);
    assert!(Schema::try_from(&result).unwrap().fields().is_empty());
    let mut parameters = FFI_ArrowSchema::empty();
    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 1, &mut parameters, &mut error) }, error);
    let schema = Schema::try_from(&parameters).unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "");
    assert_eq!(schema.field(0).data_type(), &DataType::Null);
    assert!(schema.field(0).is_nullable());
}

#[test]
fn adbc_statement_replacement_keeps_the_previous_lease_during_admission() {
    let mut native = Native::open_yaml(
        b"server: null\nflightSql: null\nnodeId: ffi-source-budget\nindexer: {enabled: false}\ncompactor: {threads: 0}\ngarbageCollector: {enabled: false}\n",
    );
    let operation = native.operation();
    let current_sql = "SHOW application_name";
    let replacement_sql = "SELECT 1";
    let statement = native.statement(current_sql);
    let memory = Arc::clone(handles::database(native.database).unwrap().0.memory());

    let calibration = MemoryBudget::new(1 << 20);
    assert!(rtdb_sql::parse_admitted_control_in(replacement_sql, &Default::default(), &calibration).unwrap().is_none());
    let lexical_peak = calibration.peak_bytes();
    assert_eq!(calibration.used_bytes(), 0);
    let control = rtdb_sql::parse_admitted_control_in(current_sql, &Default::default(), &calibration).unwrap().unwrap();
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
    let status = unsafe { rtdb_v1_statement_set_sql(statement, replacement_sql.as_ptr(), replacement_sql.len(), &mut error) };
    incorrect(status, error, "rtdb/memory-budget-exceeded");
    assert_eq!(native.memory_used(), under_pressure);
    drop(pressure);
    assert_eq!(native.memory_used(), with_control);

    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
    let mut schema = FFI_ArrowSchema::empty();
    ok(unsafe { rtdb_v1_statement_schema(statement, operation, 0, &mut schema, &mut error) }, error);
    assert_eq!(Schema::try_from(&schema).unwrap().field(0).name(), "application_name");
    drop(schema);
    assert_eq!(native.memory_used(), with_control);

    let pressure = memory.reserve(headroom - lexical_peak).unwrap();
    assert_eq!(memory.limit_bytes() - native.memory_used(), lexical_peak);
    native.set_sql(statement, replacement_sql);
    assert_eq!(native.memory_used(), memory.limit_bytes() - lexical_peak - control_bytes + sql_bytes);
    drop(pressure);
    assert_eq!(native.memory_used(), with_control - control_bytes + sql_bytes);
    ok(unsafe { rtdb_v1_close(statement, &mut error) }, error);
    assert_eq!(native.memory_used(), with_control - control_bytes);

    let bulk_baseline = native.memory_used();
    let ignored_prefix = format!("SELECT '{}.public.items", "x".repeat(16_384));
    let mut bulk_bytes = None;
    for target in ["items", "public.items", ignored_prefix.as_str()] {
        let mut bulk = 0;
        ok(unsafe { rtdb_v1_statement_new(native.session, target.as_ptr(), target.len(), 1, &mut bulk, &mut error) }, error);
        let retained = native.memory_used() - bulk_baseline;
        assert_eq!(*bulk_bytes.get_or_insert(retained), retained);
        ok(unsafe { rtdb_v1_close(bulk, &mut error) }, error);
        assert_eq!(retained - (native.memory_used() - bulk_baseline), "public".len() + "items".len() + 256);
        ok(unsafe { rtdb_v1_release(bulk, &mut error) }, error);
        assert_eq!(native.memory_used(), bulk_baseline);
    }
}

#[test]
fn show_latest_submitted_after_async_submit_does_not_await_a_future_token() {
    let mut native = Native::open();
    let session = handles::session(native.session).unwrap();
    {
        let session_handle = Arc::clone(&session);
        session.region.run(move || async move {
            let mut session = session_handle.state.lock().await;
            session.state_mut().submit_tx(vec![rtdb_tx::TxOp::Sql { sql: "INSERT INTO docs (_id) VALUES (1)".into(), args: None }], Default::default()).await?;
            let future = rtdb_format::basis::encode_tx_basis(&rtdb_types::TxBasis { databases: std::collections::BTreeMap::from([("xtdb".into(), vec![rtdb_types::TxId(i64::MAX)])]) });
            session.state_mut().set_await_token(Some(future))
        }).unwrap();
    }
    let statement = native.statement("SHOW latest_submitted_tx");
    let statement = handles::statement(statement).unwrap();
    let operation = native.operation();
    let token = handles::cancellation(operation, &session).unwrap();
    let cancellation = token.clone();
    let (sender, receiver) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || { let result = statement.query(&token).and_then(|cursor| cursor.next()).map(|batch| batch.unwrap().batch().num_rows()); let _ = sender.send(result); });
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
fn metadata_schema_keeps_adbc_field_order_and_nullability() {
    let schema = metadata::objects_schema();
    assert_eq!(schema.fields()[0].name(), "catalog_name"); assert!(!schema.fields()[0].is_nullable());
    let DataType::List(item) = schema.fields()[1].data_type() else { panic!() };
    let DataType::Struct(fields) = item.data_type() else { panic!() };
    assert_eq!(fields[0].name(), "db_schema_name"); assert_eq!(fields[1].name(), "db_schema_tables");
}

#[test]
fn clojure_result_transit_omits_null_struct_fields_and_keeps_narrow_numbers() {
    let value = rtdb_types::Value::Struct(StructFields::from([("missing".into(), rtdb_types::Value::Null), ("small".into(), rtdb_types::Value::I8(5))]));
    let wire = transit::encode(&value).unwrap();
    let decoded = rtdb_pg_codec::from_transit(rtdb_format::transit::decode_json(&wire).unwrap()).unwrap();
    let rtdb_types::Value::Struct(fields) = decoded else { panic!() };
    assert!(!fields.contains_key("missing")); assert_eq!(fields["small"], rtdb_types::Value::I8(5));
}

#[test]
fn clojure_result_transit_encodes_doubles_without_precision_loss() {
    use rtdb_format::transit::{TransitValue as T, decode_json};
    use rtdb_types::Value;
    let value = 0.19736842105263158_f64;
    let wire = [b"[".as_slice(), &transit::encode_row(&Value::F64(value)).unwrap(), b",", &transit::encode_row(&Value::F64(-0.0)).unwrap(), b"]"].concat();
    let T::Array(values) = decode_json(&wire).unwrap() else { panic!("Expected rows") };
    let [T::Float(first), T::Float(second)] = values.as_slice() else { panic!("Expected double values") };
    assert_eq!(first.to_bits(), value.to_bits());
    assert_eq!(second.to_bits(), (-0.0_f64).to_bits());
}


#[test]
fn arrow_transit_rows_preserve_nested_types_and_null_omission() {
    use rtdb_types::Value;

    let row = Value::Struct(StructFields::from([
        ("^embedding".into(), Value::list(vec![Value::F32(0.2), Value::Null, Value::F64(-0.0)])),
        ("absent".into(), Value::Null),
        ("nested".into(), Value::Struct(StructFields::from([
            ("signed".into(), Value::I16(-3)),
            ("wire".into(), Value::Utf8("~start".into())),
        ]))),
    ]));
    let ty = row.logical_type();
    let record = rtdb_columnar::copy_array(&ty, std::slice::from_ref(&row)).unwrap();
    let record = record.as_any().downcast_ref::<StructArray>().unwrap();
    let batch = RecordBatch::from(record.clone());
    let expected = transit::encode_row(&row).unwrap();
    let mut direct = Vec::new();
    rtdb_format::transit::write_arrow_row_json(&mut direct, &batch, 0).unwrap();
    assert_eq!(direct, expected);
    direct.clear();
    rtdb_format::transit::write_arrow_batch_json(&mut direct, &batch, &MemoryBudget::new(0)).unwrap();
    assert_eq!(direct, [b"[".as_slice(), &expected, b"]"].concat());
}


#[test]
fn arrow_transit_rows_keep_the_last_value_of_a_duplicate_column_name() {
    use rtdb_types::Value;

    let field = |name| Field::new(name, DataType::Int64, true);
    let schema = Arc::new(Schema::new(vec![
        field("z"), field("a"), field("z"), Field::new("z", DataType::Int16, true),
    ]));
    let record = RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
        Arc::new(Int64Array::from(vec![Some(10), Some(20)])),
        Arc::new(Int64Array::from(vec![Some(3), Some(4)])),
        Arc::new(arrow_array::Int16Array::from(vec![Some(30), None])),
    ]).unwrap();
    let expected = |last, other| transit::encode_row(&Value::Struct(StructFields::from([
        ("z".into(), last), ("a".into(), other),
    ]))).unwrap();
    let first = expected(Value::I16(30), Value::I64(10));
    let second = expected(Value::Null, Value::I64(20));
    let mut output = Vec::new();
    let error = rtdb_format::transit::write_arrow_batch_json(&mut output, &record, &MemoryBudget::new(0)).unwrap_err();
    assert_eq!(error.code, "rtdb/memory-budget-exceeded");
    assert!(output.is_empty());

    let memory = MemoryBudget::new(1024);
    rtdb_format::transit::write_arrow_batch_json(&mut output, &record, &memory).unwrap();
    assert_eq!(output, [b"[".as_slice(), &first, b",", &second, b"]"].concat());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn arrow_transit_batches_preserve_empty_shapes_without_routing_scratch() {
    use arrow_array::RecordBatchOptions;
    use rtdb_format::transit::write_arrow_batch_json;

    let field = Field::new("x", DataType::Int64, true);
    let zero_rows = RecordBatch::new_empty(Arc::new(Schema::new(vec![field.clone(), field])));
    let zero_columns = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(2)),
    ).unwrap();
    let memory = MemoryBudget::new(0);
    let mut output = Vec::new();
    write_arrow_batch_json(&mut output, &zero_rows, &memory).unwrap();
    assert_eq!(output, b"[]");
    output.clear();
    write_arrow_batch_json(&mut output, &zero_columns, &memory).unwrap();
    assert_eq!(output, br#"[["~#rtdb/struct",["^ "]],["~#rtdb/struct",["^ "]]]"#);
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
    assert_eq!(native.query_value(show, operation), rtdb_types::Value::Utf8("Europe/Paris".into()));
}

#[test]
fn jvm_arrow_logical_query_reuses_schema_and_preserves_semantic_pages() {
    use arrow_array::Float32Array;

    let mut native = Native::open();
    let operation = native.operation();
    let memory = Arc::clone(handles::database(native.database).unwrap().0.memory());
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("parameter", DataType::Float32, false)])),
        vec![Arc::new(Float32Array::from(vec![-0.0]))]).unwrap();
    let (mut input, mut schema) = arrow::export_batch(OwnedBatch::new(batch, &memory).unwrap(), &memory).unwrap();
    let plan = b"[:project {:projections [{v ?parameter}]} [:literal-pages {:pages [[{:a 1}] [] [{:a 2} {:a 3}]]}]]";
    let (mut cursor, mut error) = (0, 0);
    ok(unsafe { rtdb_v1_session_query_ra_arrow(native.session, operation, plan.as_ptr(), plan.len(), &mut input, &mut schema, &mut cursor, &mut error) }, error);
    native.retained.push(cursor);
    assert!(input.release.is_none());
    assert!(schema.release.is_none());
    let mut result_schema = FFI_ArrowSchema::empty();
    ok(unsafe { rtdb_v1_cursor_schema(cursor, &mut result_schema, &mut error) }, error);
    assert_eq!(Field::try_from(result_schema.child(0)).unwrap().data_type(), &DataType::Float32);
    for expected in [1, 0, 2] {
        let mut array = FFI_ArrowArray::empty();
        let mut present = 0;
        ok(unsafe { rtdb_v1_cursor_next_array(cursor, &mut array, &mut present, &mut error) }, error);
        assert_eq!(present, 1);
        let rows = StructArray::from(unsafe { from_ffi(array, &result_schema) }.unwrap());
        assert_eq!(rows.len(), expected);
        let values = rows.column(0).as_any().downcast_ref::<Float32Array>().unwrap();
        assert!(values.values().iter().all(|value| value.to_bits() == (-0.0f32).to_bits()));
    }
    let mut present = 1;
    ok(unsafe { rtdb_v1_cursor_next_array(cursor, &mut input, &mut present, &mut error) }, error);
    assert_eq!(present, 0);
}

#[test]
fn jvm_row_bytes_borrow_the_owned_legacy_transit_encoding() {
    let mut native = Native::open();
    let operation = native.operation();
    let statement = native.statement("SELECT CAST(-0.25 AS REAL) AS number, CAST('2024-07-13' AS DATE) AS day");
    let mut error = 0;
    ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
    let cursor = native.query(statement, operation);
    let legacy_cursor = native.query(statement, operation);
    let (mut handle, mut legacy_handle) = (0, 0);
    let mut view = RtdbSlice { data: std::ptr::null(), length: 0 };
    ok(unsafe { rtdb_v1_cursor_next_row_bytes(cursor, &mut view, &mut handle, &mut error) }, error);
    native.retained.push(handle);
    ok(unsafe { rtdb_v1_cursor_next_transit(legacy_cursor, &mut legacy_handle, &mut error) }, error);
    native.retained.push(legacy_handle);
    let mut owned = view;
    let mut legacy = view;
    ok(unsafe { rtdb_v1_bytes(handle, &mut owned, &mut error) }, error);
    ok(unsafe { rtdb_v1_bytes(legacy_handle, &mut legacy, &mut error) }, error);
    assert_eq!((owned.data, owned.length), (view.data, view.length));
    ok(unsafe { rtdb_v1_close(cursor, &mut error) }, error);
    let actual = unsafe { bytes(view.data, view.length) }.unwrap();
    assert_eq!(actual, unsafe { bytes(legacy.data, legacy.length) }.unwrap());
    assert_eq!(actual, br#"[["~#rtdb/struct",["^ ","number",["~#f32",-0.25],"day",["~#time/date","2024-07-13"]]]]"#);
}

#[test]
fn jvm_read_settings_set_the_transaction_basis_and_await_token_directly() {
    let mut native = Native::open();
    let operation = native.operation();
    let token = rtdb_format::basis::encode_tx_basis(&rtdb_types::TxBasis::default());
    let mut error = 0;
    ok(unsafe { rtdb_v1_session_set_await_token(native.session, operation, token.as_ptr(), token.len(), &mut error) }, error);
    let session = handles::session(native.session).unwrap();
    assert_eq!(session.state.blocking_lock().state().effective_await_token(), Some(token.as_str()));
    ok(unsafe { rtdb_v1_session_action(native.session, operation, 2, &mut error) }, error);
    let zone = b"Europe/Paris";
    let snapshot = b"2025-01-01T12:03:04.123456789";
    let snapshot = RtdbReadTime { text: RtdbSlice { data: snapshot.as_ptr(), length: snapshot.len() }, seconds: 0, nanos: 0, kind: 1 };
    let clock = RtdbReadTime { text: RtdbSlice { data: std::ptr::null(), length: 0 }, seconds: -1, nanos: 999_999_999, kind: 2 };
    ok(unsafe { rtdb_v1_session_set_read_settings(native.session, operation, zone.as_ptr(), zone.len(), std::ptr::null(), 0,
        &snapshot, &clock, &mut error) }, error);
    let basis = {
        let session_handle = Arc::clone(&session);
        session.region.run(move || async move { session_handle.state.lock().await.state_mut().read_basis().await })
    }.unwrap();
    assert_eq!(basis.timezone, "Europe/Paris");
    assert_eq!(basis.current_time, rtdb_java_date::Instant::new(-1, 999_999_999).unwrap());
    assert_eq!(basis.snapshot_time, Some(Timestamp(1_735_729_384_123_456)));
    ok(unsafe { rtdb_v1_session_action(native.session, operation, 7, &mut error) }, error);
    ok(unsafe { rtdb_v1_session_set_await_token(native.session, operation, std::ptr::null(), 0, &mut error) }, error);
    assert!(session.state.blocking_lock().state().effective_await_token().is_none());
}

#[test]
fn jvm_adbc_metadata_distinguishes_null_and_empty_nested_lists() {
    use arrow_array::{Int32Array, ListArray, StringArray};

    let mut native = Native::open();
    let operation = native.operation();
    let insert = native.statement("INSERT INTO docs (_id, alpha, beta) VALUES (1, 2, 3)");
    let session = handles::session(native.session).unwrap();
    let token = handles::cancellation(operation, &session).unwrap();
    handles::statement(insert).unwrap().update(&token).unwrap();

    for (depth, pattern) in [(0, "%ta"), (0, "absent"), (1, "%"), (2, "%"), (3, "%")] {
        let request = format!(r#"{{"kind":2,"depth":{depth},"table":"docs","column":"{pattern}"}}"#);
        let (mut handle, mut error) = (0, 0);
        ok(unsafe { rtdb_v1_metadata(native.session, operation, request.as_ptr(), request.len(), &mut handle, &mut error) }, error);
        native.retained.push(handle);
        let batch = handles::cursor(handle).unwrap().next().unwrap().unwrap();
        let schemas = batch.batch().column(1).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(schemas.is_null(0), depth == 1);
        let schemas = schemas.value(0);
        let schemas = schemas.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(schemas.len(), usize::from(depth != 1 && pattern != "absent"));
        if schemas.is_empty() { continue; }
        let tables = schemas.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(tables.is_null(0), depth == 2);
        if depth == 2 { continue; }
        let tables = tables.value(0);
        let tables = tables.as_any().downcast_ref::<StructArray>().unwrap();
        let columns = tables.column(2).as_any().downcast_ref::<ListArray>().unwrap();
        assert!(tables.column(3).is_null(0));
        assert_eq!(columns.is_null(0), depth == 3);
        if depth == 0 {
            let columns = columns.value(0);
            let columns = columns.as_any().downcast_ref::<StructArray>().unwrap();
            assert_eq!(columns.len(), 1);
            assert_eq!(columns.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "beta");
            assert_eq!(columns.column(1).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 1);
            assert!(columns.column(2).is_null(0));
        }
    }
}

#[test]
fn embedded_ffi_calls_succeed_from_a_constrained_host_thread_stack() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_format::transit::{TransitValue as T, encode_msgpack};

    unsafe extern "C" fn host_clock(context: usize, seconds: *mut i64, nanos: *mut u32) -> i32 {
        let counter = unsafe { &*(context as *const AtomicI64) };
        let step = counter.fetch_add(1, Ordering::Relaxed);
        unsafe {
            *seconds = 1_700_000_000 + step;
            *nanos = 0;
        }
        0
    }

    std::thread::Builder::new()
        .name("small-host-stack".into())
        .stack_size(512 * 1024)
        .spawn(|| {
            let ticks = AtomicI64::new(0);
            let yaml = b"server: null\nflightSql: null\nnodeId: ffi-small-stack\n";
            let props = b"{}";
            let (mut database, mut session, mut operation, mut error) = (0, 0, 0, 0);
            ok(unsafe {
                rtdb_v1_database_open_with_log_clock(
                    yaml.as_ptr(), yaml.len(), 256 * 1024 * 1024,
                    props.as_ptr(), props.len(),
                    Some(host_clock), (&ticks as *const AtomicI64) as usize,
                    &mut database, &mut error,
                )
            }, error);
            ok(unsafe {
                rtdb_v1_session_open(database, b"xtdb".as_ptr(), 4, 0, std::ptr::null(), 0, std::ptr::null(), 0, &mut session, &mut error)
            }, error);
            ok(unsafe { rtdb_v1_operation_new(session, &mut operation, &mut error) }, error);

            let tx = T::Map(vec![(
                T::String("operations".into()),
                T::Array(vec![T::Map(vec![
                    (T::String("op".into()), T::String("put-docs".into())),
                    (T::String("table".into()), T::String("docs".into())),
                    (T::String("documents".into()), T::Array(vec![T::Map(vec![
                        (T::String("_id".into()), T::Integer(1)),
                        (T::String("v".into()), T::String("ok".into())),
                    ])])),
                ])]),
            )]);
            let payload = encode_msgpack(&tx).unwrap();
            let mut tx_bytes = 0;
            ok(unsafe { rtdb_v1_session_transact(session, operation, payload.as_ptr(), payload.len(), &mut tx_bytes, &mut error) }, error);
            ok(unsafe { rtdb_v1_release(tx_bytes, &mut error) }, error);
            assert!(ticks.load(Ordering::Relaxed) > 0);

            let sql = b"SELECT _id, v FROM docs";
            let (mut statement, mut cursor, mut row_bytes) = (0, 0, 0);
            let mut view = RtdbSlice { data: std::ptr::null(), length: 0 };
            ok(unsafe { rtdb_v1_statement_new(session, sql.as_ptr(), sql.len(), 0, &mut statement, &mut error) }, error);
            ok(unsafe { rtdb_v1_statement_prepare(statement, operation, &mut error) }, error);
            ok(unsafe { rtdb_v1_statement_query(statement, operation, &mut cursor, &mut error) }, error);
            ok(unsafe { rtdb_v1_cursor_next_row_bytes(cursor, &mut view, &mut row_bytes, &mut error) }, error);
            assert_ne!(row_bytes, 0);
            assert_eq!(unsafe { bytes(view.data, view.length) }.unwrap(), br#"[["~#rtdb/struct",["^ ","_id",1,"v","ok"]]]"#);
            ok(unsafe { rtdb_v1_release(row_bytes, &mut error) }, error);
            ok(unsafe { rtdb_v1_close(cursor, &mut error) }, error);
            ok(unsafe { rtdb_v1_release(cursor, &mut error) }, error);
            ok(unsafe { rtdb_v1_close(statement, &mut error) }, error);
            ok(unsafe { rtdb_v1_release(statement, &mut error) }, error);

            let memory = Arc::clone(handles::database(database).unwrap().0.memory());
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("parameter", DataType::Int64, false)])),
                vec![Arc::new(Int64Array::from(vec![7]))],
            ).unwrap();
            let (mut input, mut schema) = arrow::export_batch(OwnedBatch::new(batch, &memory).unwrap(), &memory).unwrap();
            let plan = b"[:project {:projections [{v ?parameter}]} [:literal-pages {:pages [[{:a 1}]]}]]";
            let mut ra_cursor = 0;
            ok(unsafe {
                rtdb_v1_session_query_ra_arrow(session, operation, plan.as_ptr(), plan.len(), &mut input, &mut schema, &mut ra_cursor, &mut error)
            }, error);
            assert!(input.release.is_none() && schema.release.is_none());
            let mut ra_schema = FFI_ArrowSchema::empty();
            ok(unsafe { rtdb_v1_cursor_schema(ra_cursor, &mut ra_schema, &mut error) }, error);
            let mut ra_array = FFI_ArrowArray::empty();
            let mut present = 0;
            ok(unsafe { rtdb_v1_cursor_next_array(ra_cursor, &mut ra_array, &mut present, &mut error) }, error);
            assert_eq!(present, 1);
            let rows = StructArray::from(unsafe { from_ffi(ra_array, &ra_schema) }.unwrap());
            assert_eq!(rows.len(), 1);
            assert_eq!(rows.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 7);
            drop(rows);
            drop(ra_schema);
            ok(unsafe { rtdb_v1_close(ra_cursor, &mut error) }, error);
            ok(unsafe { rtdb_v1_release(ra_cursor, &mut error) }, error);

            ok(unsafe { rtdb_v1_database_flush_all(database, 5_000_000_000, &mut error) }, error);
            ok(unsafe { rtdb_v1_database_sync_all(database, 5_000_000_000, &mut error) }, error);
            ok(unsafe { rtdb_v1_release(operation, &mut error) }, error);
            ok(unsafe { rtdb_v1_close(session, &mut error) }, error);
            ok(unsafe { rtdb_v1_release(session, &mut error) }, error);
            ok(unsafe { rtdb_v1_close(database, &mut error) }, error);
            ok(unsafe { rtdb_v1_release(database, &mut error) }, error);
        })
        .unwrap()
        .join()
        .unwrap();
}
