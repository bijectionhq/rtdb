use std::sync::{Arc, OnceLock};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use crate::{AdmittedSqlControl, PreparedSql, connection::SessionControl, statement_batch::{BatchControl, StatementToPrepare}};

/// The SQL and binding settings that an idle session hands off for a SQL PREPARE.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlPreparationImage {
    pub source: String,
    pub search_path: Vec<String>,
    pub timezone: String,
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
        let bytes = name.len().checked_add(image.source.capacity())
            .and_then(|bytes| bytes.checked_add(image.timezone.capacity()))
            .and_then(|bytes| bytes.checked_add(1024))
            .ok_or_else(overflow)?;
        let bytes = image.search_path.iter().try_fold(bytes, |bytes, schema| {
            bytes.checked_add(schema.capacity()).and_then(|bytes| bytes.checked_add(32)).ok_or_else(overflow)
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
