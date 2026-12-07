//! Value types for RTDB-native acceptance cases and results (Pass H D4, D8, D43, D47, D48).
//!
//! Every [`AcceptanceCase`] pairs an input with an RTDB-owned [`ExpectedObservation`].
//! There is no spec-property field, no compatibility profile, and no reference receipt slot.

use std::fmt;

/// Acceptance tier grouping black-box cases by verification surface.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AcceptanceTier {
    /// Imported and RTDB-authored sqllogictest cases.
    SqlXtql,
    /// Per-language client driver programs under `lang/`.
    ClientDrivers,
    /// Fixed, hand-authored expected answers at cuts, erasures, and fork points.
    BitemporalHistory,
    /// Kill-and-restart recovery over `Deployment::Local` documents.
    RecoveryLifecycle,
    /// Real Kafka and PostgreSQL ingest fixtures observed through RTDB queries.
    Ingest,
}

impl fmt::Display for AcceptanceTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SqlXtql => f.write_str("sql-xtql"),
            Self::ClientDrivers => f.write_str("client-drivers"),
            Self::BitemporalHistory => f.write_str("bitemporal-history"),
            Self::RecoveryLifecycle => f.write_str("recovery-lifecycle"),
            Self::Ingest => f.write_str("ingest"),
        }
    }
}

/// Closed toolchain selector for client-driver acceptance programs (Pass H D4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ClientExecutor {
    Node,
    Python,
    DotNet,
    Elixir,
    Rust,
}

impl fmt::Display for ClientExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Node => f.write_str("node"),
            Self::Python => f.write_str("python"),
            Self::DotNet => f.write_str("dotnet"),
            Self::Elixir => f.write_str("elixir"),
            Self::Rust => f.write_str("rust"),
        }
    }
}

/// External ingest system started alongside RTDB in the Ingest tier (Pass H D48).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IngestSource {
    Kafka,
    Postgres,
}

/// Policy when a configured `Field` valid-from source is absent on an ingested document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissingFieldPolicy {
    SourceTime,
    Refuse,
}

/// Valid-time start selection for an ingest fixture case (Pass H D40, D48).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValidFromSource {
    /// Upstream commit time / Kafka record timestamp (`SourceTime`, the default).
    SourceTime,
    /// Read valid-from from a named field in the document.
    Field {
        name: String,
        when_absent: MissingFieldPolicy,
    },
}

/// Declarative description of an `IngestMapping` configuration exercised in the Ingest tier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestMappingSpec {
    pub fixed_table: Option<String>,
    pub id_field: Option<String>,
    pub valid_from: ValidFromSource,
    pub valid_to_field: Option<String>,
    pub tombstone_delete: bool,
}

impl Default for IngestMappingSpec {
    fn default() -> Self {
        Self {
            fixed_table: None,
            id_field: None,
            valid_from: ValidFromSource::SourceTime,
            valid_to_field: None,
            tombstone_delete: true,
        }
    }
}

/// Input driven against the single RTDB binary under test.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CaseInput {
    SltScript {
        relative_path: String,
    },
    ClientProgram {
        executor: ClientExecutor,
        working_dir: String,
        entry: String,
    },
    HistoryScenario {
        statements: Vec<String>,
        query: String,
    },
    RecoveryScenario {
        deployment_document: String,
        pre_kill_writes: Vec<String>,
        post_restart_query: String,
    },
    IngestScenario {
        source: IngestSource,
        mapping: IngestMappingSpec,
        records: Vec<String>,
        query: String,
    },
}

/// RTDB-owned expected observation for one [`AcceptanceCase`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExpectedObservation {
    SltAllPass,
    ClientReportAllPass,
    QueryRows(Vec<Vec<String>>),
    RefusalCode(String),
}

/// One executable RTDB acceptance case.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptanceCase {
    pub id: String,
    pub tier: AcceptanceTier,
    pub input: CaseInput,
    pub expected: ExpectedObservation,
}

/// Per-case or per-subtest outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TestOutcome {
    Pass,
    Fail(String),
}

impl TestOutcome {
    pub fn is_pass(&self) -> bool {
        matches!(self, Self::Pass)
    }
}

/// Recorded outcome of executing one [`AcceptanceCase`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CaseResult {
    pub case_id: String,
    pub tier: AcceptanceTier,
    pub outcome: TestOutcome,
}

/// Summary of an [`crate::AcceptanceRun`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunSummary {
    pub total: usize,
    pub passed: usize,
    pub failed: usize,
    pub results: Vec<CaseResult>,
}

impl RunSummary {
    pub(crate) fn from_results(results: Vec<CaseResult>) -> Self {
        let total = results.len();
        let passed = results.iter().filter(|r| r.outcome.is_pass()).count();
        let failed = total - passed;
        Self {
            total,
            passed,
            failed,
            results,
        }
    }

    pub fn all_passed(&self) -> bool {
        self.failed == 0
    }
}
