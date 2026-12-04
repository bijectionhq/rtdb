use arrow_array::{Array, RecordBatch};
use rtdb_columnar::{ColumnReader, read_value};
use rtdb_types::{Anomaly, Iid, LogicalType, PLACED_ATTEMPT_OUTCOME_TABLE, Result, ScalarType, SourcePosition, StructFields, TableRef, TimeUnit, TxId, Timestamp, TransactionKey, Value};
use sha2::{Digest, Sha256};

use rtdb_format::PlacedAttempt;
use rtdb_tx::{
    OrderedClockEvidence,
    RECEIPT_WINDOW_MICROS,
    bounded_retry::bounded_receipts_table,
    idempotency_window::advance_retry_clock,
    replay_submission::{ReplaySubmission, duplicate_replay, replay_table},
};
use rtdb_types::transaction_api::submission::UserMetadata;
use rtdb_format::transaction_result::TransactionResult;

use super::{TransactionReads, TransactionWrites, interval, overflow, receipt_bucket, receipt_id, receipts_table, time_value};

#[derive(Clone, Copy)]
pub(super) struct RetentionClock {
    pub(super) time: Timestamp,
    previous: Option<Timestamp>,
}

impl RetentionClock {
    pub(super) fn observe(previous: Option<Timestamp>, appended: Timestamp) -> Self {
        Self { time: Timestamp(advance_retry_clock(previous.unwrap_or(appended).0, appended.0)), previous }
    }

    pub(super) fn with_decision(
        previous: Option<Timestamp>,
        appended: Timestamp,
        decision: Option<rtdb_format::decision_clock::DecisionObservation>,
    ) -> Self {
        decision.map_or_else(|| Self::observe(previous, appended),
            |sample| Self { time: sample.instant, previous })
    }

    fn collect_at(self, tx: TxId) -> bool {
        const SECOND: i64 = 1_000_000;
        tx.0.rem_euclid(64) == 0
            || self.previous.is_some_and(|previous| previous.0.div_euclid(SECOND) < self.time.0.div_euclid(SECOND))
    }
}

pub(super) struct BoundedReceipt {
    pub(super) id: String,
    pub(super) digest: String,
    pub(super) cutoff: Timestamp,
}

pub(super) struct TransactionReceipts<'t, 'a> {
    writes: &'t mut TransactionWrites<'a>,
    reads: &'t TransactionReads<'a>,
    decision_time: Timestamp,
}

impl<'t, 'a> TransactionReceipts<'t, 'a> {
    pub(super) fn new(writes: &'t mut TransactionWrites<'a>, reads: &'t TransactionReads<'a>, decision_time: Timestamp) -> Self {
        Self { writes, reads, decision_time }
    }

    /// The predecessor belongs to this installed history, including any staged transactions.
    pub(super) async fn observe_retention_clock(&self, appended: Timestamp, resolved_receipt_time: Option<Timestamp>, decision: Option<rtdb_format::decision_clock::DecisionObservation>) -> Result<RetentionClock> {
        let previous = if let Some(time) = resolved_receipt_time {
            Some(time)
        } else {
            if let Some(predecessor) = self.reads.base.tx_basis() {
                let context = self.reads.context.query_context(self.reads.base.clone(), self.writes.tx_key().system_time, &self.reads.options.default_tz, self.reads.trace_parent)?;
                installed_receipt_time(context, predecessor).await?
            } else {
                None
            }
        };
        Ok(RetentionClock::with_decision(previous, appended, decision))
    }
}

/// The installed receipt clock belongs to an exact transaction position.
/// A fork can give a copied replica frame a new source ID while preserving its stored history row.
/// A native serving result can advance the physical prefix without writing a transaction row.
pub async fn installed_receipt_time(
    context: std::sync::Arc<rtdb_query::QueryContext>, head: rtdb_types::TransactionKey,
) -> Result<Option<Timestamp>> {
    use rtdb_types::TableRef;

    let database = rtdb_plan::Catalog::default_database(&context.catalog);
    let [snapshot] = context.catalog.database(database)?.partitions() else {
        return Err(clock_error("The installed receipt clock requires one partition"));
    };
    let results = TableRef::new("xt", "txs");
    if !snapshot.column_names(&results).contains("receipt_time") {
        return if snapshot.relation_event_frontier(&results)? == 0 {
            Ok(None)
        } else {
            Err(clock_error("The installed transaction history has no receipt clock"))
        };
    }
    let system_time = || time_value(head.system_time);
    let point = read_receipt_clock_row(&context,
        "SELECT receipt_time FROM xt.txs FOR ALL VALID_TIME WHERE _id = ? AND system_time = ?",
        vec![Value::I64(head.tx_id.0), system_time()],
    ).await?;
    if point.is_some() { return Ok(point); }

    // Copied and result-free positions still inherit the latest clock in their prefix.
    // A missing clock on any visible result makes that inherited clock ambiguous.
    read_receipt_clock_row(&context,
        "SELECT CASE WHEN COUNT(*) = COUNT(receipt_time) THEN MAX(receipt_time) END
         FROM xt.txs FOR ALL VALID_TIME WHERE system_time <= ? HAVING COUNT(*) > 0",
        vec![system_time()],
    ).await
}

async fn read_receipt_clock_row(
    context: &std::sync::Arc<rtdb_query::QueryContext>, sql: &str, arguments: Vec<Value>,
) -> Result<Option<Timestamp>> {
    use rtdb_query::PreparedQuery;

    let options = rtdb_sql::PrepareOptions {
        parameter_types: arguments.iter().enumerate().map(|(slot, value)| (slot, value.logical_type())).collect(),
        default_timezone: context.timezone.clone(),
        generate_series_end_exclusive: context.options.generate_series_end_exclusive,
        ..Default::default()
    };
    let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &options, &context.memory)?;
    let mut cursor = PreparedQuery::from_prepared(prepared, &context.memory)?.execute(context.clone(), arguments).await?;
    let mut observed = None;
    while let Some(page) = cursor.next_batch().await? {
        let batch = page.batch();
        if batch.num_rows() == 0 { continue; }
        if batch.num_rows() != 1 || observed.is_some() {
            return Err(clock_error("The durable receipt clock has multiple predecessors"));
        }
        let value = read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)?;
        observed = Some(match value {
            Value::Timestamp { value, unit: TimeUnit::Microsecond, .. } => Timestamp(value),
            _ => return Err(clock_error("The durable receipt clock has no timestamp")),
        });
    }
    Ok(observed)
}

fn clock_error(message: &str) -> Anomaly { Anomaly::fault("rtdb.tx/retention-clock", message) }

pub(super) const METADATA_ERASURE_UNIT: &str = "metadata_erasure_unit";

pub(super) fn metadata_erasure_key(table: &TableRef, iid: Iid, key: Option<&[u8]>) -> String {
    metadata_erasure_digest(table, [key.unwrap_or(&iid.0), &[]])
}

pub(super) fn metadata_erasure_key_parts(table: &TableRef, iid: Iid, key: Option<(u8, &[u8])>) -> String {
    match key {
        Some((tag, payload)) => metadata_erasure_digest(table, [&[tag], payload]),
        None => metadata_erasure_key(table, iid, None),
    }
}

fn metadata_erasure_digest(table: &TableRef, key: [&[u8]; 2]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/transaction-metadata-erasure/v1");
    for field in [table.schema.as_bytes(), table.table.as_bytes()] {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field);
    }
    digest.update((key[0].len() as u64 + key[1].len() as u64).to_be_bytes());
    for part in key { digest.update(part); }
    format!("{:x}", digest.finalize())
}

#[test]
fn metadata_erasure_keys_preserve_v1_framing() {
    let table = TableRef::new("app", "records");
    let iid = Iid([0x2a; 16]);
    assert_eq!(
        metadata_erasure_key_parts(&table, iid, None),
        "5a49faa7d23cfb781f0d6d1c49b9199a1dda17dde03f1a783defd539d6da450d",
    );
    assert_eq!(
        metadata_erasure_key_parts(&table, iid, Some((4, &[0, 0xfe, 0xff]))),
        "0b9b2c38ba74b586491e2b0c38c6aeec03d66cd397744f115c0668b1e59b1689",
    );
}

impl TransactionReceipts<'_, '_> {
    pub(super) async fn retire_unit_metadata(&mut self, table: &TableRef, iid: Iid, key: Option<&[u8]>) -> Result<()> {
        let receipts = receipts_table();
        if let Some(reads) = &self.reads.claim_reads { reads.record_table(&receipts); }
        if !self.writes.buffer.base_snapshot().column_names(&receipts).contains(METADATA_ERASURE_UNIT) { return Ok(()); }
        let value = Value::Utf8(metadata_erasure_key(table, iid, key));
        let mut cursor = self.reads.open_query(
            &self.writes, self.decision_time,
            "SELECT _id FROM xt.idempotency_receipts FOR ALL VALID_TIME WHERE metadata_erasure_unit = ?",
            vec![value],
        ).await?;
        while let Some(page) = cursor.next_batch().await? {
            self.stage_receipt_erasures(&receipts, page.batch())?;
        }
        Ok(())
    }

    pub(super) async fn historical_guard_original(&self, key: &str, submitted_at: Timestamp) -> Result<Option<rtdb_types::TransactionKey>> {
        let markers = rtdb_types::TableRef::new("public", "rtdb_idempotency_keys");
        if !self.writes.snapshot()?.contains_table(&markers) { return Ok(None); }
        let mut cursor = self.reads.open_query(
            &self.writes, self.decision_time,
            super::HISTORICAL_KEYED_TRANSACTION_SQL,
            vec![time_value(self.writes.tx_key().system_time), time_value(submitted_at), Value::Utf8(key.into())],
        ).await?;
        while let Some(page) = cursor.next_batch().await? {
            let page = page.batch();
            if page.num_rows() == 0 { continue; }
            let cell = |index| read_value(page.schema().field(index), page.column(index).as_ref(), 0);
            let (Value::I64(id), Value::Timestamp { value, unit: TimeUnit::Microsecond, .. }) = (cell(0)?, cell(1)?) else {
                return Err(Anomaly::fault("rtdb.tx/legacy-guard-original", "The duplicate guard has no matching original transaction key"));
            };
            return Ok(Some(rtdb_types::TransactionKey { tx_id: TxId(id), system_time: Timestamp(value) }));
        }
        Ok(None)
    }

    /// Progressively replaces expired payloads with committed erase events.
    /// Legacy retries admitted in different windows have independent stored identities.
    pub(super) async fn retire_expired_receipts(&mut self, clock: RetentionClock) -> Result<()> {
        if !clock.collect_at(self.writes.tx_key().tx_id) { return Ok(()); }
        let observed = clock.time;
        let receipts = receipts_table();
        if self.writes.buffer.contains_table(&receipts) {
            self.retire_receipt_rows(
                receipts,
                "SELECT _id FROM xt.idempotency_receipts FOR ALL VALID_TIME GROUP BY _id HAVING MAX(_valid_to) <= ? ORDER BY CAST(_id AS TEXT) LIMIT 128",
                observed,
            ).await?;
        }
        let bounded = bounded_receipts_table();
        if self.writes.buffer.contains_table(&bounded) {
            self.retire_receipt_rows(
                bounded,
                "SELECT _id FROM xt.bounded_retry_receipts FOR ALL VALID_TIME WHERE _valid_to <= ? ORDER BY _id LIMIT 128",
                observed,
            ).await?;
        }
        let private = replay_table();
        if self.writes.buffer.contains_table(&private) {
            self.retire_receipt_rows(
                private,
                "SELECT _id FROM xt.rtdb_replay_keys FOR ALL VALID_TIME GROUP BY _id HAVING MAX(_valid_to) <= ? ORDER BY CAST(_id AS TEXT) LIMIT 128",
                observed,
            ).await?;
        }
        Ok(())
    }

    pub(super) async fn retire_placed_outcomes(&mut self, clock: RetentionClock) -> Result<()> {
        let outcomes = rtdb_types::TableRef::new("xt", PLACED_ATTEMPT_OUTCOME_TABLE);
        if !clock.collect_at(self.writes.tx_key().tx_id) || !self.writes.buffer.contains_table(&outcomes) {
            return Ok(());
        }
        self.retire_receipt_rows(
            outcomes,
            "SELECT _id FROM xt.placed_attempt_outcomes FOR ALL VALID_TIME WHERE _valid_to <= ? ORDER BY _id LIMIT 128",
            clock.time,
        ).await
    }

    async fn retire_receipt_rows(&mut self, table: rtdb_types::TableRef, sql: &str, observed: Timestamp) -> Result<()> {
        let mut cursor = self.reads.open_query(&self.writes, self.decision_time, sql, vec![time_value(observed)]).await?;
        while let Some(page) = cursor.next_batch().await? {
            self.stage_receipt_erasures(&table, page.batch())?;
        }
        Ok(())
    }

    fn stage_receipt_erasures(&mut self, table: &TableRef, page: &RecordBatch) -> Result<()> {
        if page.num_rows() == 0 { return Ok(()); }
        let ids = page.column(0).as_ref();
        let reader = ColumnReader::new(page.schema_ref().field(0))?;
        let iids = self.writes.buffer.iids(table);
        for row in 0..page.num_rows() {
            self.writes.buffer.erase_iid(table, receipt_erasure_iid(&iids, &reader, ids, row)?)?;
        }
        Ok(())
    }

    pub(super) fn put_receipt(&mut self, id: &str, digest: &str, log_time: Timestamp) -> Result<()> {
        let key = self.writes.tx_key();
        let document = StructFields::from([
            ("_id".into(), receipt_id(id, receipt_bucket(log_time))), ("digest".into(), Value::Utf8(digest.into())),
            ("tx_id".into(), Value::I64(key.tx_id.0)), ("tx_system_time".into(), time_value(key.system_time)),
        ]);
        let expires = Timestamp(log_time.0.saturating_add(RECEIPT_WINDOW_MICROS));
        self.writes.buffer.put(receipts_table(), document, interval(log_time, expires)?)
    }

    pub(super) fn write_attempt_outcome(
        &mut self, attempt: PlacedAttempt, result: &TransactionResult, log_time: Timestamp,
    ) -> Result<()> {
        let key = self.writes.tx_key();
        let document = StructFields::from([
            ("_id".into(), Value::Utf8(attempt.outcome_key())),
            ("committed".into(), Value::Bool(result.committed())),
            ("tx_id".into(), Value::I64(key.tx_id.0)),
            ("tx_system_time".into(), time_value(key.system_time)),
        ]);
        let expires = Timestamp(log_time.0.saturating_add(RECEIPT_WINDOW_MICROS));
        self.writes.buffer.put(TableRef::new("xt", PLACED_ATTEMPT_OUTCOME_TABLE), document, interval(log_time, expires)?)
    }

    pub(super) async fn check_replay_marker(&self, replay: &ReplaySubmission, observed: Timestamp) -> Result<()> {
        if observed >= replay.not_after() {
            return Err(Anomaly::incorrect("rtdb.node/replay-window-elapsed", "Replay submission reached its exclusive cutoff in the ordered log"));
        }
        if !self.writes.snapshot()?.contains_table(&replay_table()) { return Ok(()); }
        let mut cursor = self.reads.open_query(&self.writes, self.decision_time,
            "SELECT original_tx_id, _system_from FROM xt.rtdb_replay_keys FOR VALID_TIME FROM ? TO NULL WHERE _id = ? ORDER BY _system_from DESC LIMIT 1",
            vec![time_value(replay.submitted_at()), Value::Utf8(replay.key().to_owned())],
        ).await?;
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.batch();
            if batch.num_rows() == 0 { continue; }
            let id = rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)?;
            let system = rtdb_columnar::read_value(batch.schema().field(1), batch.column(1).as_ref(), 0)?;
            let (Value::I64(id), Value::Timestamp { value, unit: TimeUnit::Microsecond, .. }) = (id, system) else {
                return Err(Anomaly::fault("rtdb.tx/private-replay-marker", "Replay marker has no original transaction key"));
            };
            return Err(duplicate_replay(TransactionKey { tx_id: TxId(id), system_time: Timestamp(value) }));
        }
        Ok(())
    }

    pub(super) fn write_replay_marker(&mut self, replay: &ReplaySubmission) -> Result<()> {
        let document = StructFields::from([
            ("_id".into(), Value::Utf8(replay.key().to_owned())),
            ("original_tx_id".into(), Value::I64(self.writes.tx_key().tx_id.0)),
        ]);
        self.writes.buffer.put(replay_table(), document, interval(replay.submitted_at(), replay.expires_at())?)
    }

    pub(super) fn write_result(
        &mut self, result: &TransactionResult, metadata: Option<&UserMetadata>,
        source: Option<SourcePosition>, appended: Option<Timestamp>, observed: Timestamp, clock: Option<OrderedClockEvidence>,
    ) -> Result<()> {
        let key = result.tx_key();
        let error = result.encoded_error()?;
        let bound = error.as_ref().map_or(0, |error| error.as_slice().len()).checked_add(metadata.map(|value| value.value().retained_bytes()).transpose()?.unwrap_or(0)).and_then(|bytes| bytes.checked_add(16_384)).ok_or_else(overflow)?;
        let _reservation = self.reads.context.memory.reserve(bound)?;
        let table = TableRef::new("xt", "txs");
        let error_column = "error".to_owned();
        let metadata_column = "user_metadata".to_owned();
        let metadata_type = metadata.map_or_else(
            || LogicalType::Struct(StructFields::new()).maybe(),
            |metadata| metadata.value().logical_type().maybe(),
        );
        if let Some(metadata) = metadata {
            use rtdb_types::transaction_api::submission::MetadataErasureUnit;

            let unit = metadata.erasure_unit()?;
            let linked = match &unit {
                Some(MetadataErasureUnit::Table { table, id }) => Some((table.clone(), self.writes.buffer.iids(table).of(id))),
                None => None,
            };
            let mut retained = StructFields::new();
            let keep = match linked {
                Some((table, iid)) if result.committed() => {
                    let linked = self.writes.buffer.puts_metadata_unit(&table, iid, None)?;
                    if linked {
                        let erased_with = metadata_erasure_key_parts(&table, iid, None);
                        retained.insert(METADATA_ERASURE_UNIT.into(), Value::Utf8(erased_with));
                    }
                    linked
                }
                _ => unit.is_none(),
            };
            if keep {
                let expiry = Timestamp(observed.0.saturating_add(RECEIPT_WINDOW_MICROS));
                retained.insert("_id".into(), Value::I64(key.tx_id.0));
                retained.insert(metadata_column.clone(), metadata.value().clone());
                self.writes.buffer.put(receipts_table(), retained, interval(observed, expiry)?)?;
            }
        }
        let mut document = StructFields::from([
            ("_id".into(), Value::I64(key.tx_id.0)), ("system_time".into(), time_value(key.system_time)),
            ("source_position".into(), source.map_or(Value::Null, |position| Value::I64(position.0))),
            ("source_log_time".into(), appended.map(time_value).unwrap_or(Value::Null)),
            ("receipt_time".into(), time_value(observed)),
            ("committed".into(), Value::Bool(result.committed())),
            (metadata_column.clone(), Value::Null),
            (error_column.clone(), error.map(|error| Value::Transit(error.as_slice().to_vec())).unwrap_or(Value::Null)),
        ]);
        if let Some(clock) = clock {
            document.insert("decision_clock".into(), Value::Binary(clock.encode().to_vec()));
        }
        self.writes.buffer.put(table.clone(), document, interval(key.system_time, Timestamp::MAX)?)?;
        self.writes.buffer.declare_document_types(&table, [(&error_column, &LogicalType::Scalar(ScalarType::Transit).maybe()), (&metadata_column, &metadata_type)])
    }

    pub(super) fn write_bounded_receipt(&mut self, receipt: BoundedReceipt, observed: Timestamp) -> Result<()> {
        let key = self.writes.tx_key();
        let row = StructFields::from([
            ("_id".into(), Value::Utf8(receipt.id)),
            ("digest".into(), Value::Utf8(receipt.digest)),
            ("tx_id".into(), Value::I64(key.tx_id.0)),
            ("tx_system_time".into(), time_value(key.system_time)),
        ]);
        self.writes.buffer.put(bounded_receipts_table(), row, interval(observed, receipt.cutoff)?)
    }
}

fn receipt_erasure_iid(iids: &rtdb_types::TableIids, reader: &ColumnReader<'_>, ids: &dyn Array, row: usize) -> Result<Iid> {
    match reader.read_entity_id(ids, row) {
        Ok(Some(id)) => Ok(id.iid_in(iids)),
        _ => Ok(iids.of(&reader.read(ids, row)?.entity_id()?)),
    }
}

#[cfg(test)]
#[test]
fn receipt_erasure_iids_match_raw_value_id_semantics() -> Result<()> {
    use rtdb_columnar::{build_array, to_field};
    use rtdb_types::{Keyword, LogicalType};

    let valid = [
        Value::Utf8("reçu/東京".into()), Value::Keyword(Keyword::from_name(":legacy/receipt")),
        Value::I8(-7), Value::I16(-123), Value::I32(-400), Value::I64(i64::MIN), Value::Uuid([0x12; 16]),
    ];
    let invalid = [Value::Null, Value::DateDay(42), Value::U64(u64::MAX), Value::Binary(vec![1, 2])];
    let values: Vec<_> = valid.into_iter().chain(invalid).collect();
    let ty = LogicalType::from_legs(values.iter().map(Value::logical_type));
    let field = to_field("_id", &ty)?;
    let array = build_array(&ty, &values)?;
    let reader = ColumnReader::new(&field)?;
    let iids = rtdb_testkit::keys::lineage_keys().table(&TableRef::new("xt", "txs"));
    for row in 0..values.len() {
        let expected = read_value(&field, array.as_ref(), row).and_then(|value| value.entity_id()).map(|id| iids.of(&id));
        assert_eq!(receipt_erasure_iid(&iids, &reader, array.as_ref(), row), expected);
    }
    Ok(())
}
