use std::{collections::{BTreeSet, VecDeque}, sync::Arc};
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, timestamp::Timestamp};
use crate::{decoder::DecodedTransaction, Lsn, Remote, SourceConfig, config::{identifier, literal}, decoder::snapshot_rows, vector_types::VectorTypes, wire::{Connection, QueryResult, SnapshotFetch, protocol}};

/// Drops the replication slot `config` names, if upstream holds it: a binding that reads from upstream's start
/// creates the slot afresh with the snapshot it exports.
pub(crate) async fn drop_slot(remote: &Remote, config: &SourceConfig, memory: Arc<MemoryBudget>) -> Result<()> {
    let mut connection = Connection::open(remote, false, memory).await?;
    let slot = literal(&config.slot_name)?;
    connection.query(&format!("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = {slot}")).await?;
    Ok(())
}

pub(crate) async fn publication_exists(remote: &Remote, config: &SourceConfig, memory: Arc<MemoryBudget>) -> Result<bool> {
    let mut connection = Connection::open(remote, false, memory).await?;
    let result = connection.query(&format!("SELECT 1 FROM pg_publication WHERE pubname = {}", literal(&config.publication_name)?)).await?;
    Ok(!result.rows.is_empty())
}
struct SnapshotTable { table: TableRef, fetch: SnapshotFetch }

pub(crate) struct SnapshotReader {
    _slot: Connection, query: Connection, vectors: VectorTypes, pub lsn: Lsn,
    /// When the snapshot was taken: every row it reads became known upstream no later.
    pub taken_at: Timestamp,
    ignored: BTreeSet<TableRef>, tables: VecDeque<TableRef>, table_page: Option<QueryResult<'static>>, table: Option<SnapshotTable>, tables_finished: bool, memory: Arc<MemoryBudget>,
}
impl SnapshotReader {
    pub async fn open(remote: &Remote, config: &SourceConfig, memory: Arc<MemoryBudget>) -> Result<Self> {
        let mut slot = Connection::open(remote, true, Arc::clone(&memory)).await?;
        let result = slot.query(&format!("CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT 'export', FAILOVER)", identifier(&config.slot_name)?))
            .await.map_err(|error| slot_creation_error(&config.slot_name, error))?;
        let row = result.rows.first().ok_or_else(|| {
            let slot_name = &config.slot_name;
            Anomaly::fault("xtdb.postgres/slot-creation-no-result", format!("CREATE_REPLICATION_SLOT returned no row for slot '{slot_name}'"))
                .with_context("slot-name", slot_name.clone().into())
        })?;
        let lsn = row.cell(1)?.ok_or_else(|| protocol("Slot has no consistent point"))?.parse()?;
        let snapshot = row.cell(2)?.ok_or_else(|| protocol("Slot has no exported snapshot"))?.to_owned();
        let mut query = Connection::open(remote, false, Arc::clone(&memory)).await?;
        query.query("BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
        query.query(&format!("SET TRANSACTION SNAPSHOT {}", literal(&snapshot)?)).await?;
        query.query("SET LOCAL IntervalStyle = 'iso_8601'").await?;
        let taken_at = {
            let result = query.query("SELECT (extract(epoch FROM transaction_timestamp()) * 1000000)::bigint").await?;
            let micros = result.rows.first().map(|row| row.cell(0)).transpose()?.flatten().ok_or_else(|| protocol("The snapshot has no start time"))?;
            Timestamp(micros.parse().map_err(protocol)?)
        };
        query.query(&format!("DECLARE rtdb_tables NO SCROLL CURSOR FOR SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = {} ORDER BY schemaname, tablename", literal(&config.publication_name)?)).await?;
        let vectors = VectorTypes::load(&mut query, &memory).await?;
        Ok(Self { _slot: slot, query, vectors, lsn, taken_at, ignored: config.ignore_tables.clone(), tables: VecDeque::new(), table_page: None, table: None, tables_finished: false, memory })
    }
    pub async fn next_batch(&mut self) -> Result<Option<DecodedTransaction>> {
        loop {
            if let Some(SnapshotTable { table, fetch }) = &self.table {
                let result = self.query.snapshot_fetch(fetch).await?;
                if result.rows.is_empty() {
                    drop(result);
                    self.query.query("CLOSE rtdb_rows").await?;
                    self.table = None;
                    continue;
                }
                let changes = snapshot_rows(table, result.columns.as_ref(), &result.rows, &self.memory, &self.vectors)?;
                return Ok(Some(DecodedTransaction::new(self.lsn, Some(self.taken_at), vec![changes])));
            }
            if self.tables.is_empty() && !self.tables_finished {
                let result = self.query.query("FETCH FORWARD 1000 FROM rtdb_tables").await?;
                self.tables_finished = result.rows.is_empty();
                for row in &result.rows { let table = TableRef::new(row.cell(0)?.ok_or_else(|| protocol("Publication schema is null"))?, row.cell(1)?.ok_or_else(|| protocol("Publication table is null"))?); if !self.ignored.contains(&table) { self.tables.push_back(table); } }
                self.table_page = Some(result);
            }
            match self.tables.pop_front() {
                Some(table) => {
                    let order = primary_key_order(&mut self.query, &table).await?;
                    self.query.query(&format!("DECLARE rtdb_rows NO SCROLL CURSOR FOR SELECT * FROM {}.{}{order}", identifier(&table.schema)?, identifier(&table.table)?)).await?;
                    self.table = Some(SnapshotTable { table, fetch: self.query.prepare_snapshot_fetch().await? });
                }
                None if self.tables_finished => return Ok(None),
                None => continue,
            }
        }
    }
    pub async fn finish(mut self) -> Result<()> { self.query.query("ROLLBACK").await?; Ok(()) }
}

/// `ORDER BY` the table's primary key, so that one exported snapshot reads its rows, and numbers its batches, the same
/// way every time; empty for a table without one.
async fn primary_key_order(query: &mut Connection, table: &TableRef) -> Result<String> {
    let relation = literal(&format!("{}.{}", identifier(&table.schema)?, identifier(&table.table)?))?;
    let result = query.query(&format!(
        "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
         WHERE i.indrelid = {relation}::regclass AND i.indisprimary ORDER BY array_position(i.indkey::int2[], a.attnum)"
    )).await?;
    let columns = result.rows.iter()
        .map(|row| identifier(row.cell(0)?.ok_or_else(|| protocol("A primary key column has no name"))?))
        .collect::<Result<Vec<_>>>()?;
    Ok(if columns.is_empty() { String::new() } else { format!(" ORDER BY {}", columns.join(", ")) })
}

fn slot_creation_error(slot_name: &str, mut error: Anomaly) -> Anomaly {
    if !matches!(error.code.as_str(), "xtdb.postgres/server-error" | "xtdb.postgres/connection-error") {
        return error;
    }

    let sql_state = error.context.remove("pg-source-sqlstate");
    let (category, code, mut message) = if sql_state.as_ref().and_then(serde_json::Value::as_str) == Some("42710") {
        (AnomalyCategory::Conflict, "xtdb.postgres/slot-exists", format!("Replication slot '{slot_name}' already exists"))
    } else {
        (AnomalyCategory::Incorrect, "xtdb.postgres/slot-creation-failed", format!(
            "Failed to create replication slot '{slot_name}' with failover enabled — postgres-source needs PostgreSQL 17 or later, connected to a primary"
        ))
    };
    if let Some(cause) = error.message {
        message.push_str(": ");
        message.push_str(&cause);
    }
    error.category = category;
    error.code = code.into();
    error.message = Some(message);
    error.with_context("slot-name", slot_name.into())
        .with_context("psql/state", sql_state.unwrap_or(serde_json::Value::Null))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::server_error;

    #[test]
    fn duplicate_slot_reports_conflict_with_the_server_diagnostic() {
        let wire = b"C42710\0Mreplication slot \"parity\" already exists\0DExisting slot detail\0\0";
        let error = slot_creation_error("parity", server_error(wire).unwrap());
        assert_eq!(error.category, AnomalyCategory::Conflict);
        assert_eq!(error.code, "xtdb.postgres/slot-exists");
        assert_eq!(error.message.as_deref(), Some("Replication slot 'parity' already exists: replication slot \"parity\" already exists"));
        assert_eq!(error.context["slot-name"], "parity");
        assert_eq!(error.context["psql/state"], "42710");
        assert_eq!(error.context["detail"], "Existing slot detail");
    }

    #[test]
    fn rejected_slot_creation_explains_the_failover_prerequisite() {
        let wire = b"C42601\0Munrecognized option: failover\0\0";
        let error = slot_creation_error("parity", server_error(wire).unwrap());
        assert_eq!(error.category, AnomalyCategory::Incorrect);
        assert_eq!(error.code, "xtdb.postgres/slot-creation-failed");
        assert_eq!(error.context["slot-name"], "parity");
        assert_eq!(error.context["psql/state"], "42601");
        assert_eq!(error.message.as_deref(), Some(
            "Failed to create replication slot 'parity' with failover enabled — postgres-source needs PostgreSQL 17 or later, connected to a primary: unrecognized option: failover"
        ));
    }

    #[test]
    fn a_local_slot_reply_decode_failure_keeps_its_protocol_category() {
        let error = protocol("Truncated PostgreSQL message");
        assert_eq!(slot_creation_error("parity", error.clone()), error);
    }
}
