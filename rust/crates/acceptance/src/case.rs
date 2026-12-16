//! Value types for RTDB-native acceptance cases and results (Pass H D4, D8, D43, D47, D48).
//!
//! Every [`AcceptanceCase`] input carries its RTDB-owned expected observation: an SLT script states its own answers,
//! a client program reports its own assertions, and history and recovery scenarios name their expected rows.
//! There is no spec-property field, no compatibility profile, and no reference receipt slot.

use std::fmt;

/// Acceptance tier grouping black-box cases by verification surface.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AcceptanceTier {
    /// Imported and RTDB-authored sqllogictest cases.
    Sql,
    /// Per-language client driver programs under `lang/`.
    ClientDrivers,
    /// Fixed, hand-authored expected answers at cuts, erasures, and fork points.
    BitemporalHistory,
    /// Kill-and-restart recovery over `Deployment::Local` documents.
    RecoveryLifecycle,
}

impl AcceptanceTier {
    /// Every tier, in catalog order.
    pub const ALL: [Self; 4] = [Self::Sql, Self::ClientDrivers, Self::BitemporalHistory, Self::RecoveryLifecycle];

    /// The tier named `name`, as [`fmt::Display`] spells it.
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|tier| tier.to_string() == name)
    }
}

impl fmt::Display for AcceptanceTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql => f.write_str("sql"),
            Self::ClientDrivers => f.write_str("client-drivers"),
            Self::BitemporalHistory => f.write_str("bitemporal-history"),
            Self::RecoveryLifecycle => f.write_str("recovery-lifecycle"),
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

/// Input of one case, which fixes its tier and how [`crate::AcceptanceRun`] serves it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CaseInput {
    /// Runs against the RTDB service [`crate::AcceptanceRun`] provides for the case.
    Served(ServedInput),
    /// Launches, kills and restarts its own RTDB processes.
    Recovery(RecoveryScenario),
}

/// A case input driven against the RTDB service [`crate::AcceptanceRun`] provides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServedInput {
    /// An SLT script under the corpus directory; every record that applies to RTDB must pass.
    SltScript { relative_path: String },
    /// A client driver program under the repository root; every assertion it reports must pass.
    ClientProgram { executor: ClientExecutor, working_dir: String, entry: String },
    /// Statements applied in order, then a query whose rows must equal `expected_rows` in order.
    HistoryScenario {
        statements: Vec<String>,
        query: String,
        /// If present, read one writer-assigned timestamp and bind it as the query's first parameter.
        system_time_from: Option<String>,
        expected_rows: Vec<Vec<String>>,
    },
}

/// Kill-and-restart recovery over one `Deployment::Local` document (Pass H X11).
///
/// The executor renders `deployment_document` with every [`RecoveryScenario::STATE`] replaced by the absolute path of
/// a private, empty state directory, runs `rtdb run` over it, applies `pre_kill_writes`, kills the process group with
/// `SIGKILL`, restarts `rtdb run` over the same state directory, and requires `post_restart_query` to return
/// `expected_rows` in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryScenario {
    pub deployment_document: String,
    pub pre_kill_writes: Vec<String>,
    pub post_restart_query: String,
    pub expected_rows: Vec<Vec<String>>,
}

impl RecoveryScenario {
    /// The placeholder a deployment document names its private state directory by.
    pub const STATE: &'static str = "{state}";

    /// The deployment document over the state directory `state`.
    pub fn render(&self, state: &std::path::Path) -> String {
        self.deployment_document.replace(Self::STATE, &state.to_string_lossy())
    }
}

/// One executable RTDB acceptance case.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptanceCase {
    pub id: String,
    pub input: CaseInput,
}

impl AcceptanceCase {
    /// The tier the case's input belongs to.
    pub fn tier(&self) -> AcceptanceTier {
        match &self.input {
            CaseInput::Served(ServedInput::SltScript { .. }) => AcceptanceTier::Sql,
            CaseInput::Served(ServedInput::ClientProgram { .. }) => AcceptanceTier::ClientDrivers,
            CaseInput::Served(ServedInput::HistoryScenario { .. }) => AcceptanceTier::BitemporalHistory,
            CaseInput::Recovery(_) => AcceptanceTier::RecoveryLifecycle,
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tier_names_round_trip() {
        for tier in AcceptanceTier::ALL {
            assert_eq!(AcceptanceTier::parse(&tier.to_string()), Some(tier));
        }
        assert_eq!(AcceptanceTier::parse("ingest"), None);
    }

    #[test]
    fn a_recovery_document_names_its_private_state_directory() {
        let scenario = RecoveryScenario {
            deployment_document: "directory: {state}\nkeys: {directory: {state}/keys}\n".to_owned(),
            pre_kill_writes: Vec::new(),
            post_restart_query: String::new(),
            expected_rows: Vec::new(),
        };
        assert_eq!(
            scenario.render(std::path::Path::new("/run/case")),
            "directory: /run/case\nkeys: {directory: /run/case/keys}\n"
        );
    }
}
