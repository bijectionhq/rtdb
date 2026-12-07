//! Session-owned resolution of SQL statement `SETTING` clauses (Pass J §3.2).
//!
//! The executor (`rtdb-query`) never parses a setting, token, or wire basis.
//! Settings are typed once here through a single temporal-literal parser, with no `admitted_basis` parser fork
//! and no `"infinity"` branch.

use std::sync::Arc;

use rtdb_plan::{QuerySettings, SettingValue};
use rtdb_query::QueryContext;
use rtdb_value::{
    error::{Anomaly, Result},
    instant_text::Instant,
    timestamp::Timestamp,
    value::Value,
};

/// Typed statement settings resolved by the session before opening execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSettings {
    /// Pinned statement instant (`Some((instant, true))`), fallback observed instant (`Some((instant, false))`),
    /// or unchanged (`None`).
    pub clock_time: Option<(Instant, bool)>,
    /// System-time upper cap requested by `SETTING SNAPSHOT_TIME`.
    pub snapshot_time: Option<Timestamp>,
    /// Snapshot token requested by `SETTING SNAPSHOT_TOKEN`:
    /// - `None`: setting absent
    /// - `Some(None)`: `SETTING SNAPSHOT_TOKEN = NULL` (clear token)
    /// - `Some(Some(token))`: `SETTING SNAPSHOT_TOKEN = '<token>'`
    pub snapshot_token: Option<Option<String>>,
}

/// Resolves `QuerySettings` against `parameters` using a single temporal-literal parser.
pub fn resolve_settings(
    settings: &QuerySettings,
    parameters: rtdb_eval::Parameters<'_>,
    timezone: &str,
    clock_fallback: Instant,
) -> Result<ResolvedSettings> {
    let clock_time = match settings.clock_time.as_ref() {
        None | Some(SettingValue::Literal(Value::Null | Value::Undefined)) => None,
        Some(SettingValue::TimestampLiteral(text)) => {
            Some((rtdb_value::sql_time::parse_sql_timestamp_instant(text, timezone)?, true))
        }
        Some(expression) => match setting_value(expression, parameters)? {
            Value::Null | Value::Undefined => Some((clock_fallback, false)),
            value => Some((rtdb_lang::query_clock_instant(value, timezone)?, true)),
        },
    };

    let snapshot_time = match settings.snapshot_time.as_ref() {
        None | Some(SettingValue::Literal(Value::Null | Value::Undefined)) => None,
        Some(SettingValue::TimestampLiteral(text)) => {
            Some(rtdb_value::sql_time::parse_sql_timestamp_instant(text, timezone)?.as_micros()?)
        }
        Some(expression) => match setting_value(expression, parameters)? {
            Value::Null | Value::Undefined => None,
            value => Some(rtdb_lang::query_clock_instant(value, timezone)?.as_micros()?),
        },
    };

    let snapshot_token = match settings.snapshot_token.as_ref() {
        None => None,
        Some(expression) => match setting_value(expression, parameters)? {
            Value::Null | Value::Undefined => Some(None),
            Value::Utf8(token) => Some(Some(token.clone())),
            _ => {
                return Err(Anomaly::incorrect(
                    "rtdb.session/invalid-snapshot-token",
                    "SNAPSHOT_TOKEN requires a string or null",
                ));
            }
        },
    };

    Ok(ResolvedSettings {
        clock_time,
        snapshot_time,
        snapshot_token,
    })
}

/// Applies session-resolved statement `CLOCK_TIME`, `SNAPSHOT_TIME`, and `SNAPSHOT_TOKEN` settings to `context`
/// before handing the context to `rtdb-query`.
pub fn apply_statement_settings(
    mut context: Arc<QueryContext>,
    settings: &QuerySettings,
    parameters: rtdb_eval::Parameters<'_>,
    clock_fallback: Instant,
) -> Result<Arc<QueryContext>> {
    if settings == &QuerySettings::default() {
        return Ok(context);
    }
    let resolved = resolve_settings(settings, parameters, &context.timezone, clock_fallback)?;
    if let Some(token_setting) = resolved.snapshot_token {
        match token_setting {
            None => {
                context = context.with_snapshot_token(None);
            }
            Some(token) if context.snapshot_token() == Some(token.as_str()) => {}
            Some(_) => {
                return Err(Anomaly::incorrect(
                    "rtdb.session/invalid-snapshot-token",
                    "SNAPSHOT_TOKEN must be redeemed through the session before execution",
                ));
            }
        }
    }
    if let Some((instant, pinned)) = resolved.clock_time {
        context = context.with_clock(instant, pinned);
    }
    if let Some(cap) = resolved.snapshot_time {
        context = context.with_system_time_cap(Some(cap))?;
    }
    Ok(context)
}

fn setting_value<'a>(
    expression: &'a SettingValue,
    parameters: rtdb_eval::Parameters<'a>,
) -> Result<&'a Value> {
    match expression {
        SettingValue::Literal(value) => Ok(value),
        SettingValue::Parameter { index } => parameters.get(*index)?.ok_or_else(|| {
            Anomaly::incorrect("rtdb.session/missing-parameter", "Query setting parameter is absent")
        }),
        SettingValue::TimestampLiteral(_) => Err(Anomaly::incorrect(
            "rtdb.session/invalid-setting-value",
            "An unadmitted timestamp literal requires temporal resolution",
        )),
        SettingValue::Unevaluated { .. } => Err(Anomaly::incorrect(
            "rtdb.session/invalid-setting-value",
            "Query settings resolve literals and parameters, not scalar expressions",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::read_value;
    use rtdb_fold_persisted::PartitionState;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_format::trie::TrieConfig;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryOptions};
    use rtdb_sql::PrepareOptions;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::{
        id::TableRef,
        logical::TimeUnit,
        ordered::StructFields,
        position::{TransactionKey, TxId},
        time::Interval,
    };
    use tokio_util::sync::CancellationToken;

    fn timestamp(value: i64) -> Value {
        Value::Timestamp {
            value,
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        }
    }

    fn context() -> Arc<QueryContext> {
        let memory = MemoryBudget::new(1 << 27);
        let index_memory = MemoryBudget::new(1 << 27);
        let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
        for (id, at, value) in [(0, 100, "old"), (1, 200, "new")] {
            let mut tx = TransactionBuffer::new(
                state.value().snapshot(),
                TransactionKey { tx_id: TxId(id), system_time: Timestamp(at) },
                Arc::clone(&index_memory),
            )
            .unwrap();
            tx.put(
                TableRef::new("public", "foo"),
                StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::Utf8(value.into()))]),
                Interval::new(Timestamp(10), Timestamp(30)).unwrap(),
            )
            .unwrap();
            state.apply(&tx.stage().unwrap()).unwrap();
        }
        let database = DatabaseSnapshot::new(
            vec![rtdb_testkit::snapshot::over_bare_snapshot(state.value().snapshot())],
            Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_effects::system::monotonic())),
            rtdb_query::open_source,
        );
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        QueryContext::new(
            catalog,
            memory,
            Timestamp(25),
            "UTC",
            QueryOptions { batch_rows: 1, ..Default::default() },
            &CancellationToken::new(),
        )
        .unwrap()
    }

    async fn run(context: Arc<QueryContext>, sql: &str, parameters: Vec<Value>, fallback: Instant) -> Result<Vec<Vec<Value>>> {
        let options = PrepareOptions {
            parameter_types: parameters
                .iter()
                .enumerate()
                .map(|(index, value)| (index, value.logical_type()))
                .collect(),
            ..Default::default()
        };
        let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &options, &context.memory)?;
        let context = apply_statement_settings(
            context,
            &prepared.settings,
            rtdb_eval::Parameters::Values(&parameters),
            fallback,
        )?;
        let mut cursor = PreparedQuery::from_prepared(prepared, &context.memory)?
            .execute(Arc::clone(&context), parameters)
            .await?;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() {
                rows.push(
                    batch
                        .schema()
                        .fields()
                        .iter()
                        .zip(batch.columns())
                        .map(|(field, array)| read_value(field, array.as_ref(), row))
                        .collect::<Result<_>>()?,
                );
            }
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn session_resolves_snapshot_time_clock_time_literals_parameters_and_fallback() {
        let sql = "SETTING SNAPSHOT_TIME = ?, CLOCK_TIME = ? SELECT v,CURRENT_TIMESTAMP,? AS tail FROM foo FOR ALL VALID_TIME FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.000300Z'";
        assert_eq!(
            run(context(), sql, vec![timestamp(150), timestamp(999), Value::I64(7)], Timestamp(300).into()).await.unwrap(),
            [vec![Value::Utf8("old".into()), timestamp(999), Value::I64(7)]]
        );
        assert_eq!(
            run(context(), "SETTING CLOCK_TIME=NULL SELECT CURRENT_TIMESTAMP", vec![], Timestamp(300).into()).await.unwrap(),
            [vec![timestamp(25)]]
        );
        assert_eq!(
            run(context(), "SETTING CLOCK_TIME=? SELECT CURRENT_TIMESTAMP", vec![Value::Null], Timestamp(300).into()).await.unwrap(),
            [vec![timestamp(300)]]
        );
        assert_eq!(
            run(context(), "SETTING CLOCK_TIME=CURRENT_TIMESTAMP SELECT 1 WHERE FALSE", vec![], Timestamp(300).into())
                .await
                .unwrap_err()
                .code,
            "rtdb.session/invalid-setting-value"
        );
        let nanos = |value| Value::Timestamp {
            value,
            unit: TimeUnit::Nanosecond,
            timezone: Some("UTC".into()),
        };
        let fallback = Instant::new(0, 123).unwrap();
        assert_eq!(
            run(context(), "SETTING CLOCK_TIME=? SELECT CURRENT_TIMESTAMP(9)", vec![Value::Null], fallback).await.unwrap(),
            [vec![nanos(123)]]
        );
        assert_eq!(
            run(context(), "SETTING CLOCK_TIME=TIMESTAMP '1970-01-01T00:00:00.000025999Z' SELECT v,CURRENT_TIMESTAMP(9) FROM foo", vec![], fallback).await.unwrap(),
            [vec![Value::Utf8("new".into()), nanos(25_999)]]
        );
    }
}
