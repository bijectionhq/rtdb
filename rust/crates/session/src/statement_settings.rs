//! Session-owned resolution of SQL statement `SETTING` clauses (Pass J §3.2).
//!
//! The executor (`rtdb-query`) never parses a setting, token, or wire basis.
//! Settings are typed once here through a single temporal-literal parser, with no `admitted_basis` parser fork
//! and no `"infinity"` branch.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod token_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement_settings_w35_step;

#[cfg(test)]
use std::sync::Arc;

use rtdb_plan::{QuerySettings, SettingValue};
#[cfg(test)]
use rtdb_query::QueryContext;
use rtdb_query::StatementSettings;
use {rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    instant_text::Instant,
    value::Value,
}};

use statement_settings_w35_step as settings_step;
use token_step::clears_token;

/// Typed statement settings resolved by the session before opening execution.
#[derive(Clone, PartialEq, Eq)]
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

/// Tells whether the statement states a snapshot token, and never the token.
impl std::fmt::Debug for ResolvedSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedSettings")
            .field("clock_time", &self.clock_time)
            .field("snapshot_time", &self.snapshot_time)
            .field("states_token", &self.snapshot_token.is_some())
            .finish()
    }
}

/// Resolves `QuerySettings` against `parameters` using a single temporal-literal parser.
pub fn resolve_settings(
    settings: &QuerySettings,
    parameters: rtdb_eval::Parameters<'_>,
    timezone: &str,
    clock_fallback: Instant,
) -> Result<ResolvedSettings> {
    let clock_time = match stated(settings.clock_time.as_ref()) {
        None => None,
        Some(expression) => Some(settings_step::clock_pin(setting_instant(expression, parameters, timezone)?, clock_fallback)),
    };
    let snapshot_time = match stated(settings.snapshot_time.as_ref()) {
        None => None,
        Some(expression) => setting_instant(expression, parameters, timezone)?.map(Instant::as_micros).transpose()?,
    };
    let snapshot_token = match settings.snapshot_token.as_ref() {
        None => None,
        Some(expression) => Some(setting_token(expression, parameters)?),
    };

    Ok(ResolvedSettings {
        clock_time,
        snapshot_time,
        snapshot_token,
    })
}

/// Resolves the statement's own `CLOCK_TIME`, `SNAPSHOT_TIME`, and `SNAPSHOT_TOKEN` settings into one
/// `StatementSettings` value and settles `context` under it before handing the context to `rtdb-query`.
#[cfg(test)]
pub fn apply_statement_settings(
    context: Arc<QueryContext>,
    settings: &QuerySettings,
    parameters: rtdb_eval::Parameters<'_>,
    clock_fallback: Instant,
) -> Result<Arc<QueryContext>> {
    let settings = execution_settings(settings, parameters, &context.timezone, clock_fallback, context.snapshot_token())?;
    context.settled(settings)
}

pub(crate) fn execution_settings(
    settings: &QuerySettings,
    parameters: rtdb_eval::Parameters<'_>,
    timezone: &str,
    clock_fallback: Instant,
    snapshot_token: Option<&str>,
) -> Result<StatementSettings> {
    let resolved = resolve_settings(settings, parameters, timezone, clock_fallback)?;
    let named = resolved.snapshot_token.as_ref().map(Option::as_deref);
    let clears_snapshot_token = clears_token(named.map(|token| token.is_some()), named == Some(snapshot_token))
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_SNAPSHOT_TOKEN, "SNAPSHOT_TOKEN must be redeemed through the session before execution"))?;
    Ok(StatementSettings { clock: resolved.clock_time, system_time_cap: resolved.snapshot_time, clears_snapshot_token })
}

fn is_null(value: &Value) -> bool { matches!(value, Value::Null | Value::Undefined) }

/// A time setting that says something. A literal null reads as no setting.
fn stated(setting: Option<&SettingValue>) -> Option<&SettingValue> {
    setting.filter(|expression| settings_step::is_stated(match expression {
        SettingValue::Literal(value) => Some(is_null(value)),
        SettingValue::TimestampLiteral(_) | SettingValue::Parameter { .. } | SettingValue::Unevaluated { .. } => None,
    }))
}

/// The instant that a time setting names, or none where its value is null.
fn setting_instant(expression: &SettingValue, parameters: rtdb_eval::Parameters<'_>, timezone: &str) -> Result<Option<Instant>> {
    if let SettingValue::TimestampLiteral(text) = expression {
        return rtdb_storage_encoding::sql_time::parse_sql_timestamp_instant(text, timezone).map(Some);
    }
    let value = setting_value(expression, parameters)?;
    if is_null(value) { return Ok(None); }
    rtdb_lang::query_clock_instant(value, timezone).map(Some)
}

/// The token that a setting names, or none where its value is null.
fn setting_token(expression: &SettingValue, parameters: rtdb_eval::Parameters<'_>) -> Result<Option<String>> {
    let value = setting_value(expression, parameters)?;
    let text = match value {
        Value::Utf8(token) => Some(token.clone()),
        _ => None,
    };
    settings_step::token_request(is_null(value), text)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_SNAPSHOT_TOKEN, "SNAPSHOT_TOKEN requires a string or null"))
}

fn setting_value<'a>(
    expression: &'a SettingValue,
    parameters: rtdb_eval::Parameters<'a>,
) -> Result<&'a Value> {
    match expression {
        SettingValue::Literal(value) => Ok(value),
        SettingValue::Parameter { index } => parameters.get(*index)?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_PARAMETER, "Query setting parameter is absent")
        }),
        SettingValue::TimestampLiteral(_) => Err(Anomaly::from_code(crate::errors::INVALID_SETTING_VALUE, "An unadmitted timestamp literal requires temporal resolution")),
        SettingValue::Unevaluated { .. } => Err(Anomaly::from_code(crate::errors::INVALID_SETTING_VALUE, "Query settings resolve literals and parameters, not scalar expressions")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::read_value;
    use rtdb_query::{CatalogSnapshot, PreparedQuery, QueryOptions};
    use rtdb_sql::PrepareOptions;
    use rtdb_storage_encoding::position::{TransactionKey, TxId};
    use {rtdb_storage_encoding::{id::TableRef, logical::TimeUnit, ordered::StructFields}, rtdb_value::time::Interval};
    use tokio_util::sync::CancellationToken;

    fn timestamp(value: i64) -> Value {
        Value::instant(value, TimeUnit::Microsecond, "UTC")
    }

    #[test]
    fn printed_settings_tell_that_a_token_is_stated_and_not_the_token() {
        let resolved = ResolvedSettings { clock_time: None, snapshot_time: None, snapshot_token: Some(Some("sealed-snapshot".into())) };
        let printed = format!("{resolved:?}");
        assert!(printed.contains("states_token: true"), "{printed}");
        assert!(!printed.contains("sealed-snapshot"), "{printed}");
    }

    fn context() -> Arc<QueryContext> {
        let memory = MemoryBudget::new(1 << 27);
        let index_memory = MemoryBudget::new(1 << 27);
        let state = rtdb_query::MemoryDatabase::default();
        for (id, at, value) in [(0, 100, "old"), (1, 200, "new")] {
            state.put(
                TransactionKey { tx_id: TxId(id), system_time: Timestamp(at) },
                TableRef::new("public", "foo"),
                StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::Utf8(value.into()))]),
                Interval::new(Timestamp(10), Timestamp(30)).unwrap(),
                &index_memory,
            );
        }
        let database = state.snapshot(rtdb_effects::system::monotonic());
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
        QueryContext::new(
            catalog,
            memory,
            Timestamp(25),
            "UTC",
            rtdb_domain::scope::ScopeFilter::Database,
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
        let prepared = rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, &context.catalog, &options, &context.memory)?;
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
                .code.name,
            "rtdb.session/invalid-setting-value"
        );
        let nanos = |value| Value::instant(value, TimeUnit::Nanosecond, "UTC");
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
