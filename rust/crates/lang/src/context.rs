//! Non-optional passive evaluation context (`EvalContext`), statement instant (`StatementInstant`),
//! cancellation port, and catalog-name resolution port (`CatalogNamePort`) (Pass I §3.3, M10, X1f/X1f').

use std::sync::Arc;

use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use bijection_effects::{Entropy, WallTime};
use {rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    instant_text::Instant,
    zone::ZoneId,
}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cancellation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement_instant;
pub use statement_instant::StatementInstant;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wall_step;

/// The statement instant a wall reading labels (SQL `now()`): a wall-defined label, never a decision.
#[allow(clippy::expect_used, reason = "A remainder of whole microseconds is below one second.")]
pub fn query_instant(wall: WallTime) -> Instant {
    let (seconds, nanos) = wall_step::query_parts(wall.as_micros());
    Instant::new(seconds, nanos).expect("microsecond remainder is below one second")
}

#[test]
fn query_labels_use_the_floor_second_across_the_epoch() {
    for micros in [i64::MIN, -1_000_001, -1_000_000, -1, 0, 1, 999_999, 1_000_000, i64::MAX] {
        let instant = query_instant(WallTime::from_micros(micros));
        assert_eq!(instant.seconds(), micros.div_euclid(1_000_000));
        assert_eq!(instant.nanos(), micros.rem_euclid(1_000_000) as u32 * 1_000);
    }
}

impl StatementInstant {
    pub fn observed_instant(wall: Instant, cut_floor: Option<Timestamp>) -> Self {
        Self::at_floor(wall, cut_floor.map(Instant::from))
    }
}

/// Passive cancellation port checked by expression and aggregate evaluation.
pub trait Cancellation: Send + Sync {
    fn is_cancelled(&self) -> bool;

    fn check(&self) -> Result<()> {
        cancellation::check_observation(self.is_cancelled(), crate::errors::CANCELLED)
            .map_err(|code| Anomaly::from_code(code, "Query execution cancelled"))
    }
}

/// A non-cancelling [`Cancellation`] port for synchronous unit tests and constant folding.
#[derive(Clone, Copy, Debug, Default)]
pub struct NeverCancelled;

impl Cancellation for NeverCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn each_evaluation_check_observes_the_port_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct CancelAfterFirst(AtomicUsize);
    impl Cancellation for CancelAfterFirst {
        fn is_cancelled(&self) -> bool {
            self.0.fetch_add(1, Ordering::Relaxed) != 0
        }
    }

    let port = CancelAfterFirst(AtomicUsize::new(0));
    assert!(port.check().is_ok());
    assert_eq!(port.check().unwrap_err().code, crate::errors::CANCELLED);
    assert_eq!(port.0.load(Ordering::Relaxed), 2);
    assert!(!NeverCancelled.is_cancelled());
    assert!(NeverCancelled.check().is_ok());
}

/// Passive catalog-name resolution port for `regclass` and `regproc` casts (Pass I §3.4, M18, M19).
///
/// Implemented by pass J's catalog from the captured snapshot's catalog facts, answering
/// consistently within one run. `rtdb-lang` holds no procedure table.
pub trait CatalogNamePort: Send + Sync {
    fn resolve_regclass(&self, name: &str, search_path: &[String]) -> Result<Option<i32>>;
    fn resolve_regproc(&self, name: &str, search_path: &[String]) -> Result<Option<i32>>;
    fn format_regclass(&self, oid: i32) -> Result<Option<String>>;
    fn format_regproc(&self, oid: i32) -> Result<Option<String>>;
    /// Whether this connection may write the relation `oid`, or `None` where the catalog shows no such relation.
    fn writes_relation(&self, oid: i32) -> Result<Option<bool>>;
    /// Whether this connection may write tables of `schema`, or `None` where the catalog shows no such schema.
    fn writes_schema(&self, schema: SchemaName<'_>) -> Result<Option<bool>>;
}

/// A schema as a statement names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaName<'a> {
    Name(&'a str),
    Oid(i32),
}

/// Empty [`CatalogNamePort`] that resolves no relation or procedure names.
#[derive(Clone, Copy, Debug, Default)]
pub struct EmptyCatalogNames;

impl CatalogNamePort for EmptyCatalogNames {
    fn resolve_regclass(&self, _name: &str, _search_path: &[String]) -> Result<Option<i32>> {
        Ok(None)
    }

    fn resolve_regproc(&self, _name: &str, _search_path: &[String]) -> Result<Option<i32>> {
        Ok(None)
    }

    fn format_regclass(&self, _oid: i32) -> Result<Option<String>> {
        Ok(None)
    }

    fn format_regproc(&self, _oid: i32) -> Result<Option<String>> {
        Ok(None)
    }

    fn writes_relation(&self, _oid: i32) -> Result<Option<bool>> {
        Ok(None)
    }

    fn writes_schema(&self, _schema: SchemaName<'_>) -> Result<Option<bool>> {
        Ok(None)
    }
}

/// The context's entropy port, refusing `NO_ENTROPY` in a pure evaluation context, which has none.
pub(crate) fn entropy<'a>(ctx: &EvalContext<'a>) -> Result<&'a dyn Entropy> {
    ctx.entropy
        .ok_or_else(|| Anomaly::from_code(crate::errors::NO_ENTROPY, "Randomness is unavailable in pure evaluation"))
}

/// Cut-bound text scorers admitted before the expression program runs.
pub trait TextScores: Send + Sync {
    fn score(&self, column: u32, probe: &str, analyzer: &str, document: &str) -> Result<f64>;
}

/// Passive evaluation context borrowed per run (Pass I §3.3, M10).
/// Every port is non-optional: zone, statement instant, randomness, budget, cancellation, and catalog names.
pub struct EvalContext<'a> {
    pub timezone: ZoneId,
    pub statement_instant: StatementInstant,
    /// `None` in a pure evaluation context: randomness is refused (`NO_ENTROPY`).
    pub entropy: Option<&'a dyn Entropy>,
    pub budget: &'a Arc<MemoryBudget>,
    pub allocation: &'a AllocationScope,
    pub cancellation: &'a dyn Cancellation,
    pub names: &'a dyn CatalogNamePort,
    pub text_scores: Option<&'a dyn TextScores>,
    pub snapshot_token: Option<&'a str>,
    /// The account that the statement runs for. `None` where it runs for none: for a caller who proved a key alone, or for
    /// the node itself.
    pub principal: Option<&'a str>,
    pub database: &'a str,
    /// The search path of the session. Empty where the statement runs for no session: a session's own is never empty.
    pub search_path: &'a [String],
    pub server_version: &'a str,
}

impl<'a> EvalContext<'a> {
    pub fn check_cancelled(&self) -> Result<()> {
        self.cancellation.check()
    }

    pub fn reserve(&self, bytes: usize) -> Result<()> {
        self.allocation.reserve(bytes)
    }
}
