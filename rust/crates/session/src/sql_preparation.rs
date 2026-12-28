#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "sql_preparation_step.rs"]
mod sql_preparation_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod charge_step;

use std::sync::{Arc, OnceLock};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use crate::{AdmittedSqlControl, PreparedSql, session_control::SessionControl, statement_batch::{BatchControl, StatementToPrepare}};

/// The SQL and binding settings that an idle session hands off for a SQL PREPARE.
#[derive(Debug, Eq, Serialize, Deserialize)]
pub struct SqlPreparationImage {
    pub source: String,
    pub search_path: Vec<String>,
    pub timezone: String,
}

impl Clone for SqlPreparationImage {
    fn clone(&self) -> Self {
        let (source, search_path, timezone) = sql_preparation_step::copy_image(&self.source, &self.search_path, &self.timezone);
        Self { source, search_path, timezone }
    }
}

impl PartialEq for SqlPreparationImage {
    fn eq(&self, other: &Self) -> bool {
        sql_preparation_step::same_image(
            (&self.source, &self.search_path, &self.timezone),
            (&other.source, &other.search_path, &other.timezone),
        )
    }
}

/// A prepared session control, retaining the syntax admission of its original input.
#[derive(Clone)]
pub enum PreparedSessionControl {
    Batch(Arc<BatchControl>),
    Extended(Arc<AdmittedSqlControl>),
}

impl PreparedSessionControl {
    pub fn statement(&self) -> SessionControl<'_> {
        match self {
            Self::Batch(control) => control.statement(),
            Self::Extended(control) => control.statement(),
        }
    }
}

/// A bound SQL definition from which a frontend projects its own result descriptors.
#[derive(Clone)]
pub enum SqlPreparedBody {
    Sql(PreparedSql),
    CopyOut(PreparedSql),
    Control(PreparedSessionControl),
    Prepare(Arc<StatementToPrepare>),
}

/// A session-owned SQL definition. Its plan is rebound lazily after handoff.
pub struct SqlPreparation {
    image: SqlPreparationImage,
    bound: OnceLock<SqlPreparedBody>,
    _memory: Arc<MemoryReservation>,
}

impl SqlPreparation {
    pub(crate) fn charge(
        name: &str, image: SqlPreparationImage, body: Option<SqlPreparedBody>, memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let overflow = || Anomaly::from_code(crate::errors::PREPARATION_SIZE, "SQL preparation size overflows");
        let bytes = charge_step::definition(name.len(), image.source.capacity(), image.timezone.capacity())
            .ok_or_else(overflow)?;
        let bytes = image.search_path.iter().try_fold(bytes, |bytes, schema| {
            charge_step::with_schema(bytes, schema.capacity()).ok_or_else(overflow)
        })?;
        let reservation = memory.reserve(bytes)?;
        let bound = match body {
            Some(body) => OnceLock::from(body),
            None => OnceLock::new(),
        };
        Ok(Arc::new(Self { image, bound, _memory: reservation }))
    }

    pub fn image(&self) -> &SqlPreparationImage { &self.image }

    pub fn body(&self) -> Option<&SqlPreparedBody> { self.bound.get() }

    /// Retains the first successful binding of a restored definition.
    pub fn remember_body(&self, body: SqlPreparedBody) {
        let _ = self.bound.set(body);
    }
}

#[cfg(test)]
#[test]
fn restored_preparation_keeps_schema_order_and_duplicates() {
    let image = SqlPreparationImage {
        source: "SELECT 'é'".into(), search_path: vec!["a".into(), "b".into(), "a".into()], timezone: "UTC".into(),
    };
    let mut other = image.clone();
    assert_eq!(image, other);
    other.search_path.swap(0, 1);
    assert_ne!(image, other);
    other.search_path.swap(0, 1);
    other.search_path.pop();
    assert_ne!(image, other);
    let mut changed_zone = image.clone();
    changed_zone.timezone = "Europe/Paris".into();
    assert_ne!(image, changed_zone);
    let mut changed_source = image.clone();
    changed_source.source.push(' ');
    assert_ne!(image, changed_source);
}
