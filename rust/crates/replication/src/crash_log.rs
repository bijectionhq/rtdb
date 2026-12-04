//! The reference's `CrashLogger`: a document write that fails for a reason other than the caller's leaves `crashes/<node-id>/<instant>/`
//! in the database's object store before the failure stops ingestion: `crash.edn`, the transaction's `tx-ops.arrow`, the failed
//! table's `live-trie.binpb` and `live-table.arrow`, and, given the failed operation's [`CrashSite`], the transaction's own rows for the
//! table (`open-tx-table.arrow`, `open-tx-trie.binpb`) and the query relation (`query-rel.arrow`).

use std::fmt::Write as _;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_index::{LiveIndex, LiveTable};
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef, Timestamp, transit_value::{TransitValue, from_json_value}};
use rtdb_java_date::Instant;
use zeroize::Zeroizing;

use crate::NativeCheckpointAuthority;

/// The context the resolver attaches to a failed put, delete or erase, which is what the reference's `withCrashLog` wraps.
const DATA_KEYS: [&str; 3] = ["table", "tx-key", "tx-op-idx"];

pub(crate) fn applies(error: &Anomaly) -> bool {
    !error.is_caller_error() && DATA_KEYS.iter().all(|key| error.context.contains_key(*key))
}

/// What the reference writes next to `crash.edn`.
pub(crate) struct Slices<'a> {
    /// The failed transaction's operations as they arrived on the source log (an Arrow IPC stream).
    pub tx_ops: Option<&'a Bytes>,
    /// The live index when the write failed.
    pub live: &'a LiveIndex,
    /// The failed operation, when the failure came from a put, delete or erase; otherwise the table is read from the error's context.
    pub site: Option<CrashSite<'a>>,
}

/// What the reference's `withCrashLog` is given by the failed put, delete or erase.
pub(crate) struct CrashSite<'a> {
    pub table: TableRef,
    /// The reference's `msg`: `error putting documents`, `error deleting documents` or `error erasing documents`.
    pub message: &'static str,
    /// The failed transaction's own segment of the table: the reference's `OpenTx.Table`, or why it could not be read.
    pub open_tx: std::result::Result<&'a LiveTable, &'a Anomaly>,
    /// The reference's call sites never pass a query relation, so the resolver hands none over.
    pub query_rel: Option<&'a arrow_array::RecordBatch>,
}

/// A failure to write any part of the log is reported and swallowed, so that it never masks the error being logged.
/// `crash.edn` is written first; each other file is attempted even when an earlier one failed.
pub(crate) async fn write(
    store: &dyn ObjectStore,
    keys: Option<&NativeCheckpointAuthority>,
    node_id: &str,
    now: Timestamp,
    error: &Anomaly,
    slices: Slices<'_>,
    memory: &Arc<MemoryBudget>,
) {
    let Some(keys) = keys else {
        tracing::warn!(code = %error.code, "Crash log sealing authority is unavailable");
        return;
    };
    let directory = match directory(node_id, now) {
        Ok(directory) => directory,
        Err(failure) => { tracing::warn!(code = %error.code, %failure, "Crash log could not be named"); return; }
    };
    let archive = CrashArchive { store, keys, directory: &directory, memory };
    tracing::warn!("writing crash log: {directory}");
    let message = slices.site.as_ref().map_or("error indexing documents", |site| site.message);
    let mut complete = report(&directory, "crash.edn", put_edn(&archive, error, message).await);
    let table = match &slices.site { Some(site) => Some(site.table.clone()), None => context_table(error) };
    if let Some(table) = table
        && let Some(live) = slices.live.tables().get(&table)
    {
        complete &= report(&directory, "live-trie.binpb", put_trie(&archive, "live-trie.binpb", live).await);
        if live.row_count() > 0 {
            complete &= report(&directory, "live-table.arrow", put_rows(&archive, "live-table.arrow", live).await);
        }
        if let Some(site) = &slices.site {
            match site.open_tx {
                Ok(open_tx) => {
                    complete &= report(&directory, "open-tx-table.arrow", put_rows(&archive, "open-tx-table.arrow", open_tx).await);
                    complete &= report(&directory, "open-tx-trie.binpb", put_trie(&archive, "open-tx-trie.binpb", open_tx).await);
                }
                Err(failure) => {
                    tracing::warn!(code = %failure.code, "crash log {directory}/open-tx-table.arrow and open-tx-trie.binpb could not be written");
                    complete = false;
                }
            }
            if let Some(query_rel) = site.query_rel {
                complete &= report(&directory, "query-rel.arrow", put_batch(&archive, "query-rel.arrow", query_rel).await);
            }
        }
    }
    if let Some(tx_ops) = slices.tx_ops {
        complete &= report(&directory, "tx-ops.arrow", put_tx_ops(&archive, tx_ops).await);
    }
    if complete { tracing::warn!("crash log written: {directory}"); }
}

fn report(directory: &str, file: &str, outcome: Result<()>) -> bool {
    match outcome {
        Ok(()) => true,
        Err(failure) => { tracing::warn!("crash log {directory}/{file} could not be written: {failure}"); false }
    }
}

fn directory(node_id: &str, now: Timestamp) -> Result<String> {
    let seconds = Timestamp(now.0.div_euclid(1_000_000).saturating_mul(1_000_000));
    Ok(format!("crashes/{node_id}/{}", Instant::from(seconds).to_iso_string()?))
}

pub(crate) async fn seal_crash_payload(
    keys: &dyn rtdb_crypt::KeyService,
    generation: rtdb_crypt::ServiceGeneration,
    name: &ObjectKey,
    payload: &[u8],
) -> Result<rtdb_crypt::SealedRecord> {
    rtdb_crypt::seal_with_service(keys, generation, crash_context(name), payload).await
}

fn crash_context(name: &ObjectKey) -> rtdb_crypt::Context {
    rtdb_crypt::Context::Crash {
        object_digest: rtdb_crypt::stored_frame_digest(name.as_str().as_bytes()),
    }
}

struct Payload { bytes: Vec<u8>, _reservation: Arc<MemoryReservation> }
impl AsRef<[u8]> for Payload { fn as_ref(&self) -> &[u8] { &self.bytes } }

struct CrashArchive<'a> {
    store: &'a dyn ObjectStore,
    keys: &'a NativeCheckpointAuthority,
    directory: &'a str,
    memory: &'a Arc<MemoryBudget>,
}

impl CrashArchive<'_> {
    async fn put(&self, file: &str, bytes: Vec<u8>) -> Result<()> {
        let clear = Zeroizing::new(bytes);
        let key = ObjectKey::new(format!("{}/{file}", self.directory))?;
        let keys = self.keys.keys.as_ref();
        let bound = rtdb_crypt::sealed_record_size_bound(keys, clear.len()).ok_or_else(|| {
            Anomaly::fault("rtdb.crash-log/seal-bound", "The key service cannot bound the crash envelope")
        })?;
        let reservation = self.memory.reserve(bound.saturating_add(4096))?;
        let scratch = self.memory.reserve(clear.capacity().saturating_add(bound.saturating_mul(2)))?;
        let bytes = seal_crash_payload(keys, self.keys.generation, &key, &clear)
            .await?
            .into_bytes();
        drop(clear);
        drop(scratch);
        self.store.put(&key, Bytes::from_owner(Payload { bytes, _reservation: reservation })).await?;
        Ok(())
    }
}

async fn put_edn(archive: &CrashArchive<'_>, error: &Anomaly, message: &str) -> Result<()> {
    let _scratch = archive.memory.reserve(4096)?;
    archive.put("crash.edn", crash_edn(error, message)?.into_bytes()).await
}

/// The reference's `trie.asProto`: the table's in-memory trie with its logs compacted.
async fn put_trie(archive: &CrashArchive<'_>, file: &str, table: &LiveTable) -> Result<()> {
    let _scratch = archive.memory.reserve(usize::try_from(table.row_count()).unwrap_or(usize::MAX).saturating_mul(8).saturating_add(4096))?;
    let encoded = rtdb_format::memory_trie::encode(&table.trie().persisted(table)?)?;
    archive.put(file, encoded).await
}

/// The table's rows in the order they were written, in the layout of a block's data file; a table with no rows writes that layout alone.
async fn put_rows(archive: &CrashArchive<'_>, file: &str, table: &LiveTable) -> Result<()> {
    let pages = table.block_pages(archive.memory)?;
    if table.row_count() == 0 {
        return put_batch(archive, file, &arrow_array::RecordBatch::new_empty(Arc::clone(pages.schema()))).await;
    }
    let rows: Vec<u32> = (0..table.row_count()).collect();
    let page = pages.copy(&rows)?;
    put_batch(archive, file, page.batch()).await
}

async fn put_batch(archive: &CrashArchive<'_>, file: &str, batch: &arrow_array::RecordBatch) -> Result<()> {
    let encoded = {
        let _scratch = archive.memory.reserve(batch.get_array_memory_size().saturating_add(65_536))?;
        rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(batch))?
    };
    archive.put(file, encoded).await
}

/// The reference writes the transaction's `tx-ops` vector; a legacy envelope stream also carries the submit options, which are dropped.
async fn put_tx_ops(archive: &CrashArchive<'_>, stream: &Bytes) -> Result<()> {
    let encoded = {
        let _decoded = archive.memory.reserve(rtdb_format::ipc::stream_allocation_bound(stream)?.saturating_mul(2))?;
        let reader = rtdb_format::ipc::ArrowStream::from_bytes(stream.clone(), None)?;
        let schema = reader.schema();
        let pages = reader.collect::<Result<Vec<_>>>()?;
        let projection = |failure: &dyn std::fmt::Display| Anomaly::fault("rtdb.crash-log/tx-ops", failure.to_string());
        match schema.index_of("tx-ops") {
            Ok(column) if schema.fields().len() > 1 => {
                let pages = pages.iter().map(|page| page.project(&[column]).map_err(|failure| projection(&failure)))
                    .collect::<Result<Vec<_>>>()?;
                rtdb_format::ipc::write_file(&schema.project(&[column]).map_err(|failure| projection(&failure))?, &pages)?
            }
            _ => rtdb_format::ipc::write_file(&schema, &pages)?,
        }
    };
    archive.put("tx-ops.arrow", encoded).await
}

/// The failed table, from the `#xt/table` the resolver attached to the error.
fn context_table(error: &Anomaly) -> Option<TableRef> {
    let TransitValue::Tagged { tag, representation } = from_json_value(error.context.get("table")?).ok()? else { return None; };
    let TransitValue::Map(entries) = *representation else { return None; };
    if tag != "xt/table" { return None; }
    let field = |name: &str| entries.iter().find_map(|(key, value)| match (key, value) {
        (TransitValue::Keyword(key), TransitValue::String(value)) if key == name => Some(value.clone()),
        _ => None,
    });
    Some(TableRef::new(field("schema-name").unwrap_or_else(|| "public".into()), field("table-name")?))
}

/// The reference's map: the wrapped operation's data, its message, then the anomaly as `#xt/error`.
/// The anomaly is printed on one line, where the reference pretty-prints it.
fn crash_edn(error: &Anomaly, message: &str) -> Result<String> {
    let mut out = String::from("{");
    for key in DATA_KEYS {
        write_keyword(&mut out, key);
        out.push(' ');
        write_value(&mut out, &from_json_value(&error.context[key])?);
        out.push_str(", ");
    }
    out.push_str(":msg ");
    write_string(&mut out, message);
    out.push_str(", :ex #xt/error [");
    write_keyword(&mut out, category(error.category));
    out.push(' ');
    write_keyword(&mut out, &error.code);
    out.push(' ');
    match &error.message { Some(message) => write_string(&mut out, message), None => out.push_str("nil") }
    out.push_str(" {");
    for (index, (key, value)) in error.context.iter().enumerate() {
        if index > 0 { out.push_str(", "); }
        write_keyword(&mut out, key);
        out.push(' ');
        write_value(&mut out, &from_json_value(value)?);
    }
    out.push_str("}]}\n");
    Ok(out)
}

fn category(category: AnomalyCategory) -> &'static str {
    match category {
        AnomalyCategory::Incorrect => "incorrect", AnomalyCategory::Unsupported => "unsupported", AnomalyCategory::NotFound => "not-found",
        AnomalyCategory::Forbidden => "forbidden", AnomalyCategory::Conflict => "conflict", AnomalyCategory::Busy => "busy",
        AnomalyCategory::Unavailable => "unavailable", AnomalyCategory::Interrupted => "interrupted", AnomalyCategory::Fault => "fault",
    }
}

fn write_keyword(out: &mut String, name: &str) {
    out.push(':');
    out.push_str(name);
}

fn write_string(out: &mut String, text: &str) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""), '\\' => out.push_str("\\\\"), '\n' => out.push_str("\\n"), '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"), '\u{c}' => out.push_str("\\f"), '\u{8}' => out.push_str("\\b"),
            character => out.push(character),
        }
    }
    out.push('"');
}

fn write_float(out: &mut String, value: f64) {
    if value.is_nan() { out.push_str("##NaN") }
    else if value.is_infinite() { out.push_str(if value > 0.0 { "##Inf" } else { "##-Inf" }) }
    else { let _ = write!(out, "{value:?}"); }
}

fn write_value(out: &mut String, value: &TransitValue) {
    match value {
        TransitValue::Null => out.push_str("nil"),
        TransitValue::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        TransitValue::Integer(value) => { let _ = write!(out, "{value}"); }
        TransitValue::Float(value) => write_float(out, *value),
        TransitValue::Float32(value) => write_float(out, f64::from(*value)),
        TransitValue::String(value) => write_string(out, value),
        TransitValue::Keyword(value) => write_keyword(out, value),
        TransitValue::Symbol(value) => out.push_str(value),
        TransitValue::Bytes(value) => {
            out.push_str("#bytes \"");
            for byte in value { let _ = write!(out, "{byte:02x}"); }
            out.push('"');
        }
        TransitValue::Array(values) => {
            out.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 { out.push(' '); }
                write_value(out, value);
            }
            out.push(']');
        }
        TransitValue::Map(entries) => {
            out.push('{');
            for (index, (key, value)) in entries.iter().enumerate() {
                if index > 0 { out.push_str(", "); }
                write_value(out, key);
                out.push(' ');
                write_value(out, value);
            }
            out.push('}');
        }
        TransitValue::Tagged { tag, representation } => write_tagged(out, tag, representation),
    }
}

fn write_tagged(out: &mut String, tag: &str, representation: &TransitValue) {
    match (tag, representation) {
        ("xt/table", TransitValue::Map(entries)) => {
            let field = |name: &str| entries.iter().find_map(|(key, value)| match (key, value) {
                (TransitValue::Keyword(key), TransitValue::String(value)) if key == name => Some(value.as_str()),
                _ => None,
            });
            out.push_str("#xt/table ");
            match (field("schema-name"), field("table-name")) {
                (Some("public") | None, Some(table)) => out.push_str(table),
                (Some(schema), Some(table)) => { out.push_str(schema); out.push('/'); out.push_str(table); }
                _ => write_value(out, representation),
            }
        }
        _ => {
            let tag = match tag { "time/instant" => "xt/instant", "xtdb/tx-key" => "xt/tx-key", tag => tag };
            out.push('#');
            out.push_str(tag);
            out.push(' ');
            write_value(out, representation);
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn seal_crash_payload_binds_the_object_address_and_full_generation() {
        use rtdb_crypt::{KeyService, LocalKeyService, ServiceGeneration, open_in_generation};
        use rtdb_types::kernel::DatabaseId;

        let keys = LocalKeyService::default();
        let generation = ServiceGeneration {
            domain: DatabaseId([17; 32]),
            generation: 2,
        };
        let mut foreign = generation;
        foreign.domain.0[0] ^= 0x80;
        keys.create(generation).await.unwrap();
        keys.create(foreign).await.unwrap();
        let original = ObjectKey::new("crashes/example/first/tx-ops.arrow").unwrap();
        let other = ObjectKey::new("crashes/example/second/tx-ops.arrow").unwrap();
        let sealed = seal_crash_payload(&keys, generation, &original, b"transactions")
            .await
            .unwrap();
        let recovered = open_in_generation(
            &keys,
            generation,
            crash_context(&original),
            sealed.as_bytes(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.bytes.as_slice(), b"transactions");
        assert!(
            open_in_generation(&keys, generation, crash_context(&other), sealed.as_bytes())
                .await
                .is_err()
        );
        assert!(
            open_in_generation(&keys, foreign, crash_context(&original), sealed.as_bytes())
                .await
                .is_err()
        );
    }

    use super::*;
    use rtdb_storage::MemoryStore;
    use rtdb_types::{TableRef, transit_value::to_json_value};

    async fn archive_keys() -> NativeCheckpointAuthority {
        let keys: Arc<dyn rtdb_crypt::KeyService> = Arc::new(rtdb_crypt::LocalKeyService::default());
        let generation = rtdb_crypt::ServiceGeneration {
            domain: rtdb_types::kernel::DatabaseId([17; 32]),
            generation: 1,
        };
        keys.create(generation).await.unwrap();
        NativeCheckpointAuthority { keys, generation }
    }

    async fn read_archive(store: &MemoryStore, keys: &NativeCheckpointAuthority, name: &ObjectKey) -> Bytes {
        let encrypted = store.get(name).await.unwrap();
        let clear = rtdb_crypt::open_in_generation(keys.keys.as_ref(), keys.generation, crash_context(name), &encrypted)
            .await.unwrap();
        Bytes::from_owner(clear.bytes)
    }

    fn failed_put(category: AnomalyCategory) -> Anomaly {
        let tx_key = TransitValue::Tagged { tag: "xtdb/tx-key".into(), representation: Box::new(TransitValue::Map(vec![
            (TransitValue::Keyword("tx-id".into()), TransitValue::Integer(1)),
            (TransitValue::Keyword("system-time".into()), TransitValue::instant(Timestamp(0).into()).unwrap()),
        ])) };
        Anomaly::new(category, "rtdb.live/append", "Live append failed")
            .with_context("table", to_json_value(&TransitValue::table_ref(&TableRef::new("public", "foo"))).unwrap())
            .with_context("tx-key", to_json_value(&tx_key).unwrap())
            .with_context("tx-op-idx", 0.into())
    }

    #[test]
    fn only_document_writes_that_fail_for_reasons_other_than_the_callers_are_logged() {
        assert!(applies(&failed_put(AnomalyCategory::Fault)));
        assert!(applies(&failed_put(AnomalyCategory::Interrupted)));
        assert!(!applies(&failed_put(AnomalyCategory::Incorrect)));
        assert!(!applies(&Anomaly::fault("rtdb.live/append", "Live append failed")));
    }

    #[tokio::test]
    async fn a_failed_document_write_leaves_crash_edn_under_the_node_and_the_second_it_failed() {
        let store = MemoryStore::default();
        let keys = archive_keys().await;
        let memory = MemoryBudget::new(1 << 20);
        let live = LiveIndex::new(None, rtdb_trie::TrieConfig::default());
        write(&store, Some(&keys), "xtdb-foo-node", Timestamp(1_500_000), &failed_put(AnomalyCategory::Fault), Slices { tx_ops: None, live: &live, site: None }, &memory).await;
        assert!(store.get(&ObjectKey::new("crashes/xtdb-foo-node/1970-01-01T00:00:01Z/live-trie.binpb").unwrap()).await.is_err(),
            "a table the live index does not hold has no live trie to write");
        let name = ObjectKey::new("crashes/xtdb-foo-node/1970-01-01T00:00:01Z/crash.edn").unwrap();
        let encrypted = store.get(&name).await.unwrap();
        let message = b"error indexing documents";
        assert!(!encrypted.windows(message.len()).any(|window| window == message));
        let edn = read_archive(&store, &keys, &name).await;
        let tx_key = "#xt/tx-key {:tx-id 1, :system-time #xt/instant \"1970-01-01T00:00:00Z\"}";
        assert_eq!(std::str::from_utf8(&edn).unwrap(), format!(
            "{{:table #xt/table foo, :tx-key {tx_key}, :tx-op-idx 0, :msg \"error indexing documents\", \
             :ex #xt/error [:fault :rtdb.live/append \"Live append failed\" {{:table #xt/table foo, :tx-key {tx_key}, :tx-op-idx 0}}]}}\n"));
    }

    #[tokio::test]
    async fn seal_crash_log_refuses_to_persist_diagnostics_without_key_authority() {
        let store = MemoryStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let live = LiveIndex::new(None, rtdb_trie::TrieConfig::default());
        let error = failed_put(AnomalyCategory::Fault);
        write(&store, None, "node", Timestamp(1_500_000), &error, Slices { tx_ops: None, live: &live, site: None }, &memory).await;
        let name = ObjectKey::new("crashes/node/1970-01-01T00:00:01Z/crash.edn").unwrap();
        assert!(store.get(&name).await.is_err());
    }

    #[tokio::test]
    async fn the_crash_log_holds_the_transactions_operations_and_the_failed_tables_live_rows_and_trie() {
        use rtdb_format::data::{StoredEvent, StoredOperation};
        use rtdb_index::{IndexBatch, StagedWrite, TableWrite};
        use rtdb_types::{EntityId, Interval, StructFields, TransactionKey, TxId, Value};

        let store = MemoryStore::default();
        let keys = archive_keys().await;
        let memory = MemoryBudget::new(1 << 24);
        let table = TableRef::new("public", "foo");
        let mut live = LiveIndex::new(None, rtdb_trie::TrieConfig::default());
        for id in 0..2i64 {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_types::LineageKeys::for_tests().table(&table).of(&EntityId::Integer(id)),
                system_from: Timestamp(id), valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None };
            let write = TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap()));
            let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id) };
            let staged = StagedWrite::new(key, live.latest_completed_tx(), std::collections::BTreeMap::from([(table.clone(), write)])).unwrap();
            live = live.apply(&staged).unwrap();
        }
        let operations = arrow_array::RecordBatch::try_from_iter([
            ("tx-ops", Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef),
            ("default-tz", Arc::new(arrow_array::StringArray::from(vec!["UTC", "UTC", "UTC"])) as arrow_array::ArrayRef),
        ]).unwrap();
        let stream = Bytes::from(rtdb_format::ipc::write_stream(operations.schema_ref(), std::slice::from_ref(&operations)).unwrap());

        write(&store, Some(&keys), "node", Timestamp(1_500_000), &failed_put(AnomalyCategory::Fault), Slices { tx_ops: Some(&stream), live: &live, site: None }, &memory).await;

        let file = |name: &str| ObjectKey::new(format!("crashes/node/1970-01-01T00:00:01Z/{name}")).unwrap();
        assert!(store.get(&file("crash.edn")).await.is_ok());
        let arrow = |bytes: Bytes| rtdb_format::ipc::ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
        let mut tx_ops = arrow(read_archive(&store, &keys, &file("tx-ops.arrow")).await);
        assert_eq!(tx_ops.schema().fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["tx-ops"]);
        assert_eq!(tx_ops.read_page(0).unwrap().num_rows(), 3);
        let mut rows = arrow(read_archive(&store, &keys, &file("live-table.arrow")).await);
        assert_eq!(rows.read_page(0).unwrap().num_rows(), 2);
        let trie = rtdb_format::memory_trie::decode(&read_archive(&store, &keys, &file("live-trie.binpb")).await).unwrap();
        assert_eq!(trie, live.tables()[&table].trie().persisted(live.tables()[&table].as_ref()).unwrap());
        assert!(store.get(&file("open-tx-table.arrow")).await.is_err(), "without the failed operation there is no open transaction to write");
    }

    #[tokio::test]
    async fn the_failed_operation_adds_the_open_transactions_rows_and_trie_and_the_query_relation() {
        use rtdb_format::data::{StoredEvent, StoredOperation};
        use rtdb_index::{IndexBatch, LiveTable, TableWrite};
        use rtdb_types::{EntityId, Interval, StructFields, Value};

        let store = MemoryStore::default();
        let keys = archive_keys().await;
        let memory = MemoryBudget::new(1 << 24);
        let table = TableRef::new("public", "foo");
        let rows = |ids: std::ops::Range<i64>, system_time: Timestamp| {
            let events = ids.map(|id| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_types::LineageKeys::for_tests().table(&table).of(&EntityId::Integer(id)),
                system_from: system_time, valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None })
                .collect::<Vec<_>>();
            TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap()))
        };
        let live = LiveIndex::new(None, rtdb_trie::TrieConfig::default());
        let open_tx = LiveTable::new(table.clone(), rtdb_trie::TrieConfig::default()).append(&rows(0..3, Timestamp(5)), Timestamp(5)).unwrap();
        let query_rel = arrow_array::RecordBatch::try_from_iter([
            ("_id", Arc::new(arrow_array::Int64Array::from(vec![7, 8])) as arrow_array::ArrayRef),
        ]).unwrap();
        let site = CrashSite { table: TableRef::new("public", "foo"), message: "error putting documents", open_tx: Ok(&open_tx), query_rel: Some(&query_rel) };
        let live = live.apply(&rtdb_index::StagedWrite::new(rtdb_types::TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(0) },
            None, std::collections::BTreeMap::from([(table.clone(), rows(10..11, Timestamp(0)))])).unwrap()).unwrap();

        write(&store, Some(&keys), "node", Timestamp(1_500_000), &failed_put(AnomalyCategory::Fault), Slices { tx_ops: None, live: &live, site: Some(site) }, &memory).await;

        let file = |name: &str| ObjectKey::new(format!("crashes/node/1970-01-01T00:00:01Z/{name}")).unwrap();
        let edn = read_archive(&store, &keys, &file("crash.edn")).await;
        assert!(std::str::from_utf8(&edn).unwrap().contains(":msg \"error putting documents\""));
        let arrow = |bytes: Bytes| rtdb_format::ipc::ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
        assert_eq!(arrow(read_archive(&store, &keys, &file("live-table.arrow")).await).read_page(0).unwrap().num_rows(), 1);
        assert_eq!(arrow(read_archive(&store, &keys, &file("open-tx-table.arrow")).await).read_page(0).unwrap().num_rows(), 3);
        let trie = rtdb_format::memory_trie::decode(&read_archive(&store, &keys, &file("open-tx-trie.binpb")).await).unwrap();
        assert_eq!(trie, open_tx.trie().persisted(&open_tx).unwrap());
        assert_eq!(arrow(read_archive(&store, &keys, &file("query-rel.arrow")).await).read_page(0).unwrap().num_rows(), 2);
    }

    #[tokio::test]
    async fn an_open_transaction_that_has_not_written_the_table_writes_its_empty_rows_and_trie() {
        use rtdb_index::{IndexBatch, TableWrite};
        use rtdb_types::{EntityId, Interval, StructFields, Value};
        use rtdb_format::data::{StoredEvent, StoredOperation};

        let store = MemoryStore::default();
        let keys = archive_keys().await;
        let memory = MemoryBudget::new(1 << 24);
        let table = TableRef::new("public", "foo");
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_types::LineageKeys::for_tests().table(&table).of(&EntityId::Integer(1)),
            system_from: Timestamp(0), valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1))])), recency: None };
        let table_write = TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap()));
        let live = LiveIndex::new(None, rtdb_trie::TrieConfig::default()).apply(&rtdb_index::StagedWrite::new(
            rtdb_types::TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(0) }, None,
            std::collections::BTreeMap::from([(table.clone(), table_write)])).unwrap()).unwrap();
        let open_tx = LiveTable::new(table.clone(), rtdb_trie::TrieConfig::default());
        let site = CrashSite { table: table.clone(), message: "error deleting documents", open_tx: Ok(&open_tx), query_rel: None };

        write(&store, Some(&keys), "node", Timestamp(1_500_000), &failed_put(AnomalyCategory::Fault), Slices { tx_ops: None, live: &live, site: Some(site) }, &memory).await;

        let file = |name: &str| ObjectKey::new(format!("crashes/node/1970-01-01T00:00:01Z/{name}")).unwrap();
        let mut rows = rtdb_format::ipc::ArrowFile::open(Arc::from(read_archive(&store, &keys, &file("open-tx-table.arrow")).await.as_ref()), None).unwrap();
        assert_eq!((0..rows.page_count()).map(|page| rows.read_page(page).unwrap().num_rows()).sum::<usize>(), 0);
        assert!(rows.schema().field_with_name("_iid").is_ok(), "the empty file has a block data file's layout");
        let trie = rtdb_format::memory_trie::decode(&read_archive(&store, &keys, &file("open-tx-trie.binpb")).await).unwrap();
        assert_eq!(trie, open_tx.trie().persisted(&open_tx).unwrap());
        assert!(store.get(&file("query-rel.arrow")).await.is_err());
    }

    #[tokio::test]
    async fn an_open_transaction_that_could_not_be_read_leaves_the_rest_of_the_crash_log() {
        use rtdb_index::{IndexBatch, TableWrite};
        use rtdb_types::{EntityId, Interval, StructFields, Value};
        use rtdb_format::data::{StoredEvent, StoredOperation};

        let store = MemoryStore::default();
        let keys = archive_keys().await;
        let memory = MemoryBudget::new(1 << 24);
        let table = TableRef::new("public", "foo");
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_types::LineageKeys::for_tests().table(&table).of(&EntityId::Integer(1)),
            system_from: Timestamp(0), valid_time: Interval::ALL, operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1))])), recency: None };
        let table_write = TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap()));
        let live = LiveIndex::new(None, rtdb_trie::TrieConfig::default()).apply(&rtdb_index::StagedWrite::new(
            rtdb_types::TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(0) }, None,
            std::collections::BTreeMap::from([(table.clone(), table_write)])).unwrap()).unwrap();
        let unreadable = Anomaly::fault("rtdb.live/append", "segment unavailable");
        let site = CrashSite { table: table.clone(), message: "error erasing documents", open_tx: Err(&unreadable), query_rel: None };

        write(&store, Some(&keys), "node", Timestamp(1_500_000), &failed_put(AnomalyCategory::Fault), Slices { tx_ops: None, live: &live, site: Some(site) }, &memory).await;

        let file = |name: &str| ObjectKey::new(format!("crashes/node/1970-01-01T00:00:01Z/{name}")).unwrap();
        let edn = read_archive(&store, &keys, &file("crash.edn")).await;
        assert!(std::str::from_utf8(&edn).unwrap().contains(":msg \"error erasing documents\""));
        assert!(store.get(&file("live-trie.binpb")).await.is_ok());
        assert!(store.get(&file("live-table.arrow")).await.is_ok());
        assert!(store.get(&file("open-tx-table.arrow")).await.is_err());
        assert!(store.get(&file("open-tx-trie.binpb")).await.is_err());
    }
}
