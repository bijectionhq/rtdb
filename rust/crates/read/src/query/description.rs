//! Schema and stage coverage carried by a describe answer.
use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::lifecycle::SectionCoverage;
use rtdb_schema::model::TableDef;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Described {
    pub def: TableDef,
    pub uncovered_fields: BTreeSet<String>,
    pub added: BTreeMap<String, u64>,
    pub staged: Vec<DescribedStage>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedStage {
    pub name: String,
    pub identity: [u8; 32],
    pub definition_digest: [u8; 32],
    pub declared_at_micros: i64,
    pub coverage: SectionCoverage,
    pub failure: Option<StageFailure>,
}

/// A recorded failure to build a section of a stage that is missing at the cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageFailure {
    /// No build takes `row`, so the stage cannot become complete while the row stands.
    Final { code: String, row: rtdb_storage_encoding::id::Iid },
    /// The build is tried again. `code` says why it waits.
    Waits { code: String },
}
