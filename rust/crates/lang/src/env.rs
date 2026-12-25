//! Immutable per-session evaluation environment (`SessionEnv`, `DeclaredLocale`, `ServerIdentity`)
//! shared across query execution, control handling, and static DML resolution.

pub mod version;

use std::sync::Arc;

use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use logkeeper_contract::effects::Entropy;
use rtdb_value::{error::Result, zone::ZoneId};

use crate::{
    Cancellation, CatalogNamePort, EvalContext, StatementInstant, };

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

    pub fn new(language: impl rtdb_value::error::Wording, region: impl rtdb_value::error::Wording) -> Self {
        Self {
            language: language.worded(),
            region: region.worded(),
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

/// Who a statement runs for, and where it looks up a name without a schema. Whoever builds a read states it: there is no
/// default, because a made-up user or path would be a wrong answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Asker {
    user: Option<String>,
    search_path: Vec<String>,
}

impl Asker {
    /// `user` is the account that the connection was admitted as, and never a name that its client merely sent.
    pub fn new(user: Option<&str>, search_path: &[String]) -> Self {
        Self { user: user.map(str::to_owned), search_path: search_path.to_vec() }
    }

    /// A request that has no search path of its own, so its names are looked up in `public`.
    pub fn in_public(user: Option<&str>) -> Self {
        Self { user: user.map(str::to_owned), search_path: vec!["public".to_owned()] }
    }

    /// The same user, whose names are looked up on `search_path`.
    pub fn looking_in(self, search_path: &[String]) -> Self { Self { user: self.user, search_path: search_path.to_vec() } }

    /// The node's own work. A statement that asks for its user or its search path is refused there.
    pub fn nobody() -> Self { Self { user: None, search_path: Vec::new() } }
}

/// Immutable per-session evaluation environment held behind an `Arc` and replaced whole on `SET`.
/// All fields are typed; there is no general settings map and no host OS lookup.
pub struct SessionEnv {
    timezone: ZoneId,
    timezone_name: String,
    locale: DeclaredLocale,
    asker: Asker,
    database: String,
    server_identity: ServerIdentity,
}

impl SessionEnv {
    pub fn new(
        timezone: ZoneId,
        locale: DeclaredLocale,
        asker: Asker,
        database: impl Into<String>,
        server_identity: ServerIdentity,
        _memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let timezone_name = timezone.to_string();
        Ok(Arc::new(Self {
            timezone,
            timezone_name,
            locale,
            asker,
            database: database.into(),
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
            self.asker.clone(),
            self.database.clone(),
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

    pub fn database(&self) -> &str {
        &self.database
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
        EvalContext {
            timezone: self.timezone.clone(),
            statement_instant,
            entropy,
            budget,
            allocation,
            cancellation,
            names,
            text_scores: None,
            snapshot_token: None,
            principal: self.asker.user.as_deref(),
            database: &self.database,
            search_path: &self.asker.search_path,
            server_version: &self.server_identity.version,
        }
    }
}
