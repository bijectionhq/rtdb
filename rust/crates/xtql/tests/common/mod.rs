#![allow(dead_code)]

use std::sync::Arc;
use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use rtdb_expr::{DeclaredLocale, EvalContext, ServerIdentity, SessionEnv, StatementEnv, StatementInstant};
use rtdb_value::{instant_text::Instant, zone::ZoneId};

pub struct TestEnv {
    _session_budget: Arc<MemoryBudget>,
    pub session: Arc<SessionEnv>,
    _stmt_budget: Arc<MemoryBudget>,
    pub scope: AllocationScope,
    pub instant: StatementInstant,
    pub effects: Option<rtdb_effects::Effects>,
}

impl TestEnv {
    pub fn utc() -> Self {
        Self::in_timezone("UTC")
    }

    pub fn in_timezone(timezone: &str) -> Self {
        let session_budget = MemoryBudget::new(32 << 20);
        let zone = ZoneId::parse(timezone).unwrap_or_else(|_| ZoneId::utc());
        let raw = rtdb_budget::version::runtime_version();
        let engine_version = match rtdb_budget::version::runtime_revision() {
            Some(rev) => format!("XTDB @ {raw} [{rev}]"),
            None => format!("XTDB @ {raw}"),
        };
        let session = SessionEnv::new(
            zone,
            DeclaredLocale::root(),
            "xtdb",
            "xtdb",
            vec!["public".into()],
            ServerIdentity {
                version: format!("PostgreSQL 16 (XTDB {raw})"),
                version_num: "160000".into(),
                engine_version,
                raw_version: raw.into(),
            },
            &session_budget,
        )
        .unwrap();
        let stmt_budget = MemoryBudget::new(64 << 20);
        let scope = AllocationScope::new(&stmt_budget).unwrap();
        Self {
            _session_budget: session_budget,
            session,
            _stmt_budget: stmt_budget,
            scope,
            instant: StatementInstant::pinned(Instant::default()),
            effects: None,
        }
    }

    pub fn with_instant(mut self, instant: Instant) -> Self {
        self.instant = StatementInstant::pinned(instant);
        self
    }

    pub fn with_effects(mut self, effects: rtdb_effects::Effects) -> Self {
        self.effects = Some(effects);
        self
    }

    pub fn eval(&self) -> EvalContext<'_> {
        self.eval_with_scope(&self.scope)
    }

    pub fn eval_with_scope<'a>(&'a self, scope: &'a AllocationScope) -> EvalContext<'a> {
        let mut stmt = StatementEnv::pure(&self.session, self.instant, scope);
        if let Some(effects) = &self.effects {
            stmt = stmt.with_effects(Some(effects.entropy().as_ref()), Some(effects.monotonic().as_ref()));
        }
        EvalContext::new(&stmt)
    }
}
