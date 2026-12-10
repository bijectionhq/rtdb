//! Immutable per-session evaluation environment (`SessionEnv`, `DeclaredLocale`, `ServerIdentity`)
//! shared across query execution, control handling, and static DML resolution.

pub mod version;

use std::sync::Arc;

use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use rtdb_effects::Entropy;
use rtdb_value::{error::Result, zone::ZoneId};

use crate::{
    Cancellation, CatalogNamePort, EvalContext, StatementInstant, UnsupportedEntropy,
};

/// Declared locale carried in [`SessionEnv`]; never read from the host OS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredLocale {
    pub language: String,
    pub region: String,
    pub script: String,
    pub variant: String,
}

impl DeclaredLocale {
    pub fn root() -> Self {
        Self {
            language: "en".into(),
            region: "US".into(),
            script: String::new(),
            variant: String::new(),
        }
    }

    pub fn new(language: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            language: language.into(),
            region: region.into(),
            script: String::new(),
            variant: String::new(),
        }
    }
}

impl Default for DeclaredLocale {
    fn default() -> Self {
        Self::root()
    }
}

/// Server identity strings supplied by the wire front end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerIdentity {
    pub version: String,
    pub version_num: String,
    pub engine_version: String,
    pub raw_version: String,
}

impl ServerIdentity {
    pub fn current() -> Self {
        let raw = version::runtime_version();
        let engine_version = match version::runtime_revision() {
            Some(revision) => format!("XTDB @ {raw} [{revision}]"),
            None => format!("XTDB @ {raw}"),
        };
        Self {
            version: format!("PostgreSQL 16 (XTDB {raw})"),
            version_num: "160000".into(),
            engine_version,
            raw_version: raw.into(),
        }
    }
}

/// Immutable per-session evaluation environment held behind an `Arc` and replaced whole on `SET`.
/// All fields are typed; there is no general settings map and no host OS lookup.
pub struct SessionEnv {
    timezone: ZoneId,
    timezone_name: String,
    locale: DeclaredLocale,
    principal: String,
    database: String,
    search_path: Vec<String>,
    server_identity: ServerIdentity,
}

impl SessionEnv {
    pub fn new(
        timezone: ZoneId,
        locale: DeclaredLocale,
        principal: impl Into<String>,
        database: impl Into<String>,
        search_path: Vec<String>,
        server_identity: ServerIdentity,
        _memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let timezone_name = timezone.to_string();
        Ok(Arc::new(Self {
            timezone,
            timezone_name,
            locale,
            principal: principal.into(),
            database: database.into(),
            search_path,
            server_identity,
        }))
    }

    pub fn with_timezone(
        &self,
        timezone: ZoneId,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::new(
            timezone,
            self.locale.clone(),
            self.principal.clone(),
            self.database.clone(),
            self.search_path.clone(),
            self.server_identity.clone(),
            memory,
        )
    }

    pub fn timezone(&self) -> &ZoneId {
        &self.timezone
    }

    pub fn timezone_str(&self) -> &str {
        &self.timezone_name
    }

    pub fn locale(&self) -> &DeclaredLocale {
        &self.locale
    }

    pub fn principal(&self) -> &str {
        &self.principal
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn search_path(&self) -> &[String] {
        &self.search_path
    }

    pub fn current_schema(&self) -> &str {
        self.search_path.first().map_or("", String::as_str)
    }

    pub fn server_identity(&self) -> &ServerIdentity {
        &self.server_identity
    }

    /// Borrows a complete non-optional [`EvalContext`] for one synchronous run against this session.
    pub fn eval_context<'a>(
        &'a self,
        statement_instant: StatementInstant,
        budget: &'a Arc<MemoryBudget>,
        allocation: &'a AllocationScope,
        cancellation: &'a dyn Cancellation,
        names: &'a dyn CatalogNamePort,
        entropy: Option<&'a dyn Entropy>,
    ) -> EvalContext<'a> {
        static NO_ENTROPY: UnsupportedEntropy = UnsupportedEntropy;
        EvalContext {
            timezone: self.timezone.clone(),
            statement_instant,
            entropy: entropy.unwrap_or(&NO_ENTROPY),
            budget,
            allocation,
            cancellation,
            names,
            text_scores: None,
            principal: &self.principal,
            database: &self.database,
            search_path: &self.search_path,
            server_version: &self.server_identity.version,
        }
    }
}
