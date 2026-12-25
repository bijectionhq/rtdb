//! Non-optional passive evaluation context (`EvalContext`), statement instant (`StatementInstant`),
//! cancellation port, and catalog-name resolution port (`CatalogNamePort`) (Pass I §3.3, M10, X1f/X1f').

use std::sync::Arc;

use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
use logkeeper_contract::effects::{Entropy, WallTime};
use rtdb_value::{
    error::{Anomaly, Result},
    instant_text::Instant,
    timestamp::Timestamp,
    zone::ZoneId,
};

/// The single instant a statement sees, fixed at statement start (Pass G item 5, X1f/X1f').
///
/// - An observed instant is `max(wall, cut_floor)`, never below the system time of the cut read.
/// - A pinned instant (`SET CLOCK_TIME`) is used verbatim and never floored (X1f').
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StatementInstant {
    instant: Instant,
    pinned: bool,
}

impl StatementInstant {
    pub fn observed(wall: WallTime, cut_floor: Option<Timestamp>) -> Self {
        Self::observed_instant(rtdb_effects::query_instant(wall), cut_floor)
    }

    pub fn observed_instant(wall: Instant, cut_floor: Option<Timestamp>) -> Self {
        let instant = match cut_floor {
            Some(cut) => wall.max(Instant::from(cut)),
            None => wall,
        };
        Self { instant, pinned: false }
    }

    /// Builds a pinned statement instant (`SET CLOCK_TIME`), used as given and never floored.
    pub const fn pinned(instant: Instant) -> Self {
        Self { instant, pinned: true }
    }

    pub const fn as_instant(self) -> Instant {
        self.instant
    }

    pub const fn is_pinned(self) -> bool {
        self.pinned
    }
}

/// Passive cancellation port checked by expression and aggregate evaluation.
pub trait Cancellation: Send + Sync {
    fn is_cancelled(&self) -> bool;

    fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            Err(Anomaly::from_code(crate::errors::CANCELLED, "Query execution cancelled"))
        } else {
            Ok(())
        }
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
