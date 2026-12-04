use std::{collections::BTreeSet};

use rtdb_types::{Anomaly, Result, TableRef, Timestamp, rtdb_v1::RANKED_IVF};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::{QueryFiles, QueryView, ResultCursor, StatementRead, cut::QuerySource};

#[derive(Clone, PartialEq, Eq)]
pub struct Target {
    pub table: TableRef,
    pub index: String,
    pub generation: u64,
}

pub struct Request {
    pub target: Target,
    pub valid: Timestamp,
    pub k: usize,
    pub probe: Vec<f32>,
    pub filters: Vec<(String, Vec<Vec<u8>>)>,
    pub staged: Vec<Staged>,
}

pub struct Staged {
    pub identity_key: Vec<u8>,
    pub replacement: Option<Replacement>,
}

pub struct Replacement {
    pub embedding: Vec<f32>,
    pub filter_values: Vec<Option<Vec<u8>>>,
}

impl Request {
    pub fn validate(&self) -> Result<()> {
        let name =
            |name: &str| !name.is_empty() && name.len() <= 255 && !name.contains(['\0', '/']);
        if self.target.generation == 0
            || !name(&self.target.table.schema)
            || !name(&self.target.table.table)
            || matches!(
                self.target.table.schema.as_str(),
                "xt" | "information_schema" | "pg_catalog"
            )
            || TableRef::retired_owned_schema(&self.target.table.schema)
            || !name(&self.target.index)
            || !(1..=256).contains(&self.k)
            || !(1..=4096).contains(&self.probe.len())
            || self.probe.iter().any(|value| !value.is_finite())
            || !self.probe.iter().any(|&value| value != 0.0)
            || self.filters.len() > 8
            || self.staged.len() > 64
            || self.filters.iter().any(|(column, values)| {
                !name(column)
                    || !(1..=64).contains(&values.len())
                    || values.iter().any(|value| value.len() > 1024)
            })
            || self.staged.iter().any(|row| {
                row.identity_key.len() > 4096
                    || row.replacement.as_ref().is_some_and(|replacement| {
                        replacement.embedding.len() != self.probe.len()
                            || replacement.embedding.iter().any(|value| !value.is_finite())
                            || replacement.filter_values.len() != self.filters.len()
                            || replacement
                                .filter_values
                                .iter()
                                .flatten()
                                .any(|value| value.len() > 1024)
                    })
            })
        {
            return Err(invalid());
        }
        if self
            .filters
            .iter()
            .map(|(column, _)| column)
            .collect::<BTreeSet<_>>()
            .len()
            != self.filters.len()
        {
            return Err(invalid());
        }
        let mut masks = BTreeSet::new();
        for row in &self.staged {
            let id = rtdb_columnar::EntityIdRef::from_handle_bytes(&row.identity_key)?;
            if !masks.insert(id) {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

/// A held ranked generation and the primary cut paired with its files.
#[async_trait::async_trait]
pub trait RankedCatalog: Send + Sync {
    fn mounted_files(&self) -> Option<&QueryFiles>;

    async fn execute(self: Box<Self>, read: StatementRead, request: Request) -> Result<(ResultCursor, usize, bool)>;
}

pub fn unsupported() -> Anomaly {
    Anomaly::unsupported(
        "rtdb.vector/native-unsupported",
        format!("The route does not support {RANKED_IVF}"),
    )
}

pub fn invalid() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.vector/native-request",
        "Invalid bounded native IVF request",
    )
}

/// Ranked IVF reads, served by an attachment whose catalog publishes ranked index files.
#[async_trait]
pub trait RankedIvf: Send + Sync {
    async fn query_ranked_ivf(
        &self, source: QuerySource, target: &Target, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(QueryView, Box<dyn RankedCatalog>)>;
}
