use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::BatchWork;
use rtdb_value::{error::Result, instant_text::Instant, zone::ZoneId};
use tokio_util::sync::CancellationToken;

use crate::expression_execution::ExpressionContext;

pub(crate) fn test_session_env(timezone: &str) -> Arc<rtdb_lang::SessionEnv> {
    let budget = MemoryBudget::new(32 << 20);
    let zone = ZoneId::parse(timezone).unwrap_or_else(|_| ZoneId::utc());
    rtdb_lang::SessionEnv::new(
        zone,
        rtdb_lang::DeclaredLocale::root(),
        rtdb_lang::Asker::in_public(Some("test-user")),
        "test-db",
        rtdb_lang::ServerIdentity {
            version: "RTDB".into(),
            version_num: "160000".into(),
            engine_version: "RTDB".into(),
            raw_version: "0.0.0".into(),
        },
        &budget,
    )
    .unwrap()
}

pub(crate) fn fixture_context(memory: Arc<MemoryBudget>, timezone: &str, now: impl Into<Instant>) -> Arc<dyn ExpressionContext> {
    Arc::new(FixtureContext {
        memory,
        session: test_session_env(timezone),
        instant: rtdb_lang::StatementInstant::pinned(now.into()),
        entropy: None,
        monotonic: None,
        cancellation: CancellationToken::new(),
        owner: CancellationToken::new(),
    })
}

pub(crate) fn fixture_context_with_effects(
    memory: Arc<MemoryBudget>,
    timezone: &str,
    now: impl Into<Instant>,
    effects: &rtdb_effects::Effects,
) -> Arc<dyn ExpressionContext> {
    Arc::new(FixtureContext {
        memory,
        session: test_session_env(timezone),
        instant: rtdb_lang::StatementInstant::pinned(now.into()),
        entropy: Some(Arc::clone(effects.entropy())),
        monotonic: Some(Arc::clone(effects.monotonic())),
        cancellation: CancellationToken::new(),
        owner: CancellationToken::new(),
    })
}

struct FixtureContext {
    memory: Arc<MemoryBudget>,
    session: Arc<rtdb_lang::SessionEnv>,
    instant: rtdb_lang::StatementInstant,
    entropy: Option<Arc<dyn logkeeper_contract::effects::Entropy>>,
    monotonic: Option<Arc<dyn logkeeper_contract::effects::Monotonic>>,
    cancellation: CancellationToken,
    owner: CancellationToken,
}
impl BatchWork for FixtureContext {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() || self.owner.is_cancelled() { return Err(crate::expression_execution::cancelled()); }
        Ok(())
    }
}
impl ExpressionContext for FixtureContext {
    fn session_env(&self) -> &rtdb_lang::SessionEnv { &self.session }
    fn statement_instant(&self) -> rtdb_lang::StatementInstant { self.instant }
    fn entropy(&self) -> Option<&dyn logkeeper_contract::effects::Entropy> { self.entropy.as_deref() }
    fn monotonic(&self) -> Option<&dyn logkeeper_contract::effects::Monotonic> { self.monotonic.as_deref() }
    fn catalog(&self) -> Option<&dyn rtdb_lang::PgCatalogLookup> { None }
    fn snapshot_token(&self) -> Option<&str> { None }
    fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn owner_cancellation(&self) -> &CancellationToken { &self.owner }
    fn observes_operators(&self) -> bool { false }
}
