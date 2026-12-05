use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_query_columnar::BatchWork;
use rtdb_value::{instant_text::Instant, error::Result};
use tokio_util::sync::CancellationToken;

use crate::expression_execution::ExpressionContext;

pub(crate) fn fixture_context(memory: Arc<MemoryBudget>, timezone: &str, now: impl Into<Instant>) -> Arc<dyn ExpressionContext> {
    Arc::new(FixtureContext { memory, timezone: timezone.into(), now: now.into(), cancellation: CancellationToken::new(), owner: CancellationToken::new() })
}

struct FixtureContext {
    memory: Arc<MemoryBudget>,
    timezone: String,
    now: Instant,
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
    fn current_time(&self) -> Instant { self.now }
    fn timezone(&self) -> &str { &self.timezone }
    fn catalog(&self) -> Option<&dyn rtdb_expr::PgCatalogLookup> { None }
    fn snapshot_token(&self) -> Option<&str> { None }
    fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn owner_cancellation(&self) -> &CancellationToken { &self.owner }
    fn observes_operators(&self) -> bool { false }
}
