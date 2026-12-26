//! Passive equality join over two ordered vectors from admitted reads.
//! The caller retains both reads (including misses), binds their cut and
//! order to the continuation and projects only the selected row ordinals.
//! Larger inputs are windows of a resumable caller, and [`JoinReduction`]
//! folds the groups of a join across them. Nothing here admits a row.
pub use super::join_mode::{Mode, left_alone, shows_right};
pub(super) use super::join_mode::{alone_on_page, reads_on};
pub use super::pair_page::{Pair, Resume, emissions};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod equijoin_step;
use equijoin_step::{KeyRunStats, OnMatchEmit};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_reach;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod join_key;
pub use join_key::{JoinKey, KeyEquality, MAX_JOIN_KEYS};
use join_key::{KeyFault, has_order};
use super::{
    Group, LiveRows, MeasureFold, NULL, OpenGroup, OpenGroups, admit_group,
    pair_page::{PairPage, StalePosition},
    tuple_expr::{Kind, ScalarError, ScalarExpr, ScalarOp, compare_values, in_key_order, whole_key},
    tuple_predicate::TuplePredicate,
};
use crate::{
    errors::INVALID_PREDICATE,
    model::{ColumnType, MAX_DECIMAL_PRECISION, Value},
    planning::{JoinMatches, JoinStrategy, Run, run_workspace},
    read::Admission,
    workspace::{checked_add_bytes, checked_fields_bytes, exhausted, with_scratch},
};
use rtdb_value::{error::{Anomaly, Result}, exact_sum::LinearSum};
use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet}, ops::Range};

/// Admitted slots per side and pairs per page in one invocation.
pub const SIDE_LIMIT: usize = 1024;

impl JoinKey {
    /// The key that holds `values`, NULL among them.
    pub fn new(values: Vec<Value>) -> Result<Self> {
        key_of(values, KeyEquality::Exact)?
            .ok_or_else(|| Anomaly::from_code(INVALID_PREDICATE, "A join key holds every value it is made of"))
    }

    /// Bytes this key holds in memory, for [`Admission`] accounting.
    pub fn held_bytes(&self) -> usize {
        size_of::<Self>().saturating_add(self.values().iter().fold(0usize, |bytes, value| bytes.saturating_add(value.held_bytes())))
    }
}

/// The key of a row from what its key expressions gave, by the one rule of [`join_key`]: a NULL component joins nothing under
/// [`KeyEquality::Standard`], and otherwise the first component that failed or has no order fails the join.
pub(crate) fn row_key(
    parts: Vec<std::result::Result<Value, ScalarError>>, equality: KeyEquality,
) -> std::result::Result<Option<JoinKey>, ScalarError> {
    join_key::of_row(parts, equality).map_err(|fault| match fault {
        KeyFault::Component(error) => error,
        KeyFault::Unordered(at) => {
            let component = at.saturating_add(1);
            ScalarError::Invalid(format!("Component {component} of a join key holds a value of a kind that has no order"))
        },
        KeyFault::Width => ScalarError::Invalid(format!("A join key names 1 to {MAX_JOIN_KEYS} fields")),
    })
}

/// Lower a key tuple under `equality`: under [`KeyEquality::Standard`] any null component
/// yields `None` (matches nothing); under [`KeyEquality::Exact`] every component stays present.
pub fn key_of(values: Vec<Value>, equality: KeyEquality) -> Result<Option<JoinKey>> {
    row_key(values.into_iter().map(Ok).collect(), equality).map_err(ScalarError::into_anomaly)
}

/// A join key whose type says that its values have no order, so no join is defined on it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyWithoutOrder {
    /// The column that gives the key its values, or what else does.
    pub column: String,
    pub kind: &'static str,
}

impl std::fmt::Display for KeyWithoutOrder {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "The join key {} holds a {}, and a join key needs a type that has an order", self.column, self.kind)
    }
}

impl KeyWithoutOrder {
    const UNKNOWN: &str = "value of a type that is not known";

    /// Refuses `column` where nobody names its type. What is kept up can't wait for a row to tell it.
    pub fn untyped(column: &str) -> Self {
        Self { column: column.to_owned(), kind: Self::UNKNOWN }
    }

    /// Whether the type is known, and has no order.
    pub(crate) fn is_of_known_type(&self) -> bool { self.kind != Self::UNKNOWN }

    /// Refuses `column` as a join key where its type has no order. A kind is refused here exactly where [`has_order`] refuses
    /// its values.
    pub fn of_column(column: &str, ty: &ColumnType) -> Option<Self> {
        let kind = match ty {
            ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary
            | ColumnType::Timestamp | ColumnType::Id | ColumnType::Decimal { .. } => return None,
            ColumnType::Vector { .. } => "vector",
            ColumnType::Point => "point",
            ColumnType::List(_) => "list",
            ColumnType::Struct(_) => "struct",
            ColumnType::Geometry => "geometry",
        };
        Some(Self { column: column.to_owned(), kind })
    }

    /// Refuses `expr` as a join key where one of the columns or literals whose value it can give has a type without an order.
    /// `look` answers for a column, and knows nothing of one whose type is unknown.
    pub(crate) fn of_expr<C>(expr: &ScalarExpr<C>, look: &impl Fn(&C) -> Option<Self>) -> Option<Self> {
        match expr {
            ScalarExpr::Column(column) => look(column),
            ScalarExpr::Literal(value) => {
                (!has_order(value)).then(|| Self { column: "literal".into(), kind: "value without an order" })
            },
            ScalarExpr::Apply { op: ScalarOp::Coalesce, args } => args.iter().find_map(|arg| Self::of_expr(arg, look)),
            ScalarExpr::Case { branches, otherwise } => branches.iter().map(|branch| &branch.value)
                .chain([otherwise.as_ref()]).find_map(|value| Self::of_expr(value, look)),
            ScalarExpr::Apply { .. } | ScalarExpr::Membership { .. } | ScalarExpr::CastDecimal { .. } => None,
        }
    }

    pub fn into_anomaly(self) -> Anomaly { Anomaly::from_code(INVALID_PREDICATE, self.to_string()) }
}

/// What the operator did for this page. Operator telemetry only: it never
/// enters a cursor or seal and describes admitted inputs only.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub strategy: JoinStrategy,
    pub workspace_bytes: usize,
    /// Pairs visited for this page, including any replayed prefix.
    pub enumerated: usize,
    /// Pairs a strategy recomputed without emitting them to reach the resume.
    pub replayed: usize,
}

#[derive(Debug)]
pub struct Page {
    pub pairs: Vec<Pair>,
    pub resume: Option<Resume>,
    pub receipt: Receipt,
}

impl Page {
    fn of(page: PairPage, strategy: JoinStrategy, workspace_bytes: usize, replayed: usize) -> Self {
        let PairPage { pairs, resume, .. } = page;
        let receipt = Receipt { strategy, workspace_bytes, enumerated: replayed + pairs.len(), replayed };
        Self { pairs, resume, receipt }
    }
}

/// Only the physical probes lose duplicates. Null and absent fields have
/// no equality range. A nonempty range must be observed even on a miss.
/// Keys are any totally ordered lowered value whose order is the right
/// index order: text keys compare as code points, typed keys by value.
pub fn probes<K: Ord + Copy>(left: &[Option<K>]) -> Result<Vec<K>> {
    if !equijoin_step::probes_count_valid(left.len()) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Too many equality keys"));
    }
    let mut keys: Vec<_> = left.iter().flatten().copied().collect();
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

/// The right ordinal of a left slot's `nth` pair, if the mode emits it.
fn partner(mode: Mode, run: &Run<'_>, nth: usize) -> Option<usize> {
    if shows_right(mode) { run.get(nth) } else { None }
}

/// Every pair of the join in left-major, right-ascending order, whatever the
/// physical strategy. Unmatched left rows of left and anti joins, and each
/// matched left row of a semi join, carry no right partner.
fn pairs<'m, K: Ord + 'm>(mode: Mode, index: &'m JoinMatches<'m, K>, left: usize) -> impl Iterator<Item = Pair> + 'm {
    (0..left).flat_map(move |ordinal| {
        let run = index.run(ordinal);
        (0..emissions(mode, run.len())).map(move |nth| Pair { left: ordinal, right: partner(mode, &run, nth) })
    })
}

pub fn page<K: Ord>(
    mode: Mode, left: &[Option<K>], right: &[Option<K>],
    from: Resume, limit: usize, scratch_bytes: usize,
) -> Result<Page> {
    if !equijoin_step::page_window_valid(left.len(), right.len(), limit) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
    }
    let mut page = PairPage::starting(from, left.len(), limit).map_err(stale_equality)?;
    let index = JoinMatches::new(left, right, scratch_bytes);
    let strategy = index.strategy();
    let mut replayed = 0;
    for ordinal in from.left..left.len() {
        let run = index.run(ordinal);
        let goes_on = page.take(ordinal, emissions(mode, run.len()), |nth| partner(mode, &run, nth)).map_err(stale_equality)?;
        if strategy == JoinStrategy::Nested { replayed += page.skipped(ordinal); }
        if !goes_on { break; }
    }
    Ok(Page::of(page, strategy, index.workspace_bytes(), replayed))
}

fn stale_equality(_: StalePosition) -> Anomaly {
    Anomaly::from_code(INVALID_PREDICATE, "Stale equality join position")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    Left,
    Right,
}

/// A field of one side's disclosed row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Column {
    pub side: Side,
    pub name: String,
}

impl Column {
    /// The column's value in a pair. A missing field or partner is null.
    pub fn of<'r>(&self, left: &'r JoinedRow, right: Option<&'r JoinedRow>) -> &'r Value {
        let row = match self.side {
            Side::Left => Some(left),
            Side::Right => right,
        };
        row.and_then(|row| row.get(&self.name)).unwrap_or(&NULL)
    }
}

/// Evaluate a relationship's match predicate on one `(left_tuple, candidate_right)` pair.
pub fn eval_on_pair(predicate: &TuplePredicate<Column>, left: &JoinedRow, right: &JoinedRow) -> Result<bool> {
    let read = |column: &Column| column.of(left, Some(right));
    predicate.holds_checked(&read).map_err(ScalarError::into_anomaly)
}

/// A measure over joined pairs. `Count` counts pairs, including a left or
/// anti row without a partner. Sums take integer fields only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinedMeasure {
    Count,
    Sum(Column),
    Min(Column),
    Max(Column),
}

/// A measure over joined pairs evaluated from a [`ScalarExpr`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ComputedMeasure {
    Count,
    /// Non-null value count (`Int64`, 0 when empty or all-null).
    CountNonNull(ScalarExpr<Column>),
    /// Distinct non-null value count (`Int64`, 0 when empty or all-null) under
    /// relation-IR value equality (cross-scale decimals equal, binary64 float order).
    CountDistinct(ScalarExpr<Column>),
    /// Exact integer sum (`Int64` or `Null`).
    Sum(ScalarExpr<Column>),
    /// Exact floating sum (`Float64` or `Null`).
    FloatSum(ScalarExpr<Column>),
    /// Exact decimal sum at uniform `scale` (`Decimal` at `scale` or `Null`).
    DecimalSum { expr: ScalarExpr<Column>, scale: u8 },
    Min(ScalarExpr<Column>),
    Max(ScalarExpr<Column>),
}

impl From<&JoinedMeasure> for ComputedMeasure {
    fn from(measure: &JoinedMeasure) -> Self {
        match measure {
            JoinedMeasure::Count => Self::Count,
            JoinedMeasure::Sum(column) => Self::Sum(ScalarExpr::Column(column.clone())),
            JoinedMeasure::Min(column) => Self::Min(ScalarExpr::Column(column.clone())),
            JoinedMeasure::Max(column) => Self::Max(ScalarExpr::Column(column.clone())),
        }
    }
}

impl ComputedMeasure {
    fn expr(&self) -> Option<&ScalarExpr<Column>> {
        match self {
            Self::Count => None,
            Self::CountNonNull(expr)
            | Self::CountDistinct(expr)
            | Self::Sum(expr)
            | Self::FloatSum(expr)
            | Self::DecimalSum { expr, .. }
            | Self::Min(expr)
            | Self::Max(expr) => Some(expr),
        }
    }
}

/// The grouped terminal of a join: dimensions and measures over its pairs.
#[derive(Clone, Copy, Debug)]
pub struct JoinedGroup<'a> {
    pub by: &'a [Column],
    pub measures: &'a [JoinedMeasure],
}

/// One side's disclosed fields, lowered under its table's codecs.
pub type JoinedRow = BTreeMap<String, Value>;

/// The distinct group bound a reduction admits on every new group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fold<T> {
    Folded(T),
    /// A new group would exceed the bound. The reduction refuses as a whole:
    /// it never drops a group or returns the groups folded so far.
    OverBound,
}

/// The exact reduction of one join's pairs into its groups, across any
/// number of bounded input windows and right runs. Pair order never enters
/// an answer: counts, exact integer sums and extrema are commutative, and
/// sums keep the group rule (exact intermediate arithmetic, null only at
/// [`Self::finish`] when unrepresentable). Memory is the admitted groups
/// plus the caller's current window; it never grows with pairs.
///
/// State is charged to the caller's budget in bytes before it is held: each
/// new group with its key, accumulators and finished answer, each extremum
/// and floating sum as it grows, and a window's matching scratch while it is
/// matched. The caller charges the windows it holds to the same budget, and
/// returns the groups' bytes by dropping the budget with the reduction. Group
/// count, pairs folded and bytes are separate bounds: a refused charge is
/// [`ResourceExhausted`](rtdb_value::error::BusyKind::ResourceExhausted),
/// never [`Fold::OverBound`], and either ends the reduction with no answer.
///
/// Every window and run must come from reads at one cut, and each left slot
/// must be folded exactly once against its complete right run, either in
/// one settled [`Self::window`] or across the pages of [`Self::run`].
pub struct JoinReduction {
    mode: Mode,
    by: Vec<ScalarExpr<Column>>,
    measures: Vec<ComputedMeasure>,
    /// Tested on each `(left, candidate_right)` pair BEFORE deciding whether
    /// the candidate matches (so a rejected right row never suppresses a `Left`
    /// or `Anti` unmatched emission or triggers a `Semi` match).
    on_predicate: Option<TuplePredicate<Column>>,
    /// Tested on each emitted pair after matching and before its group is admitted.
    matching: Option<TuplePredicate<Column>>,
    empty: Vec<MeasureFold>,
    groups: OpenGroups,
    limit: usize,
}

impl JoinReduction {
    /// A reduction that admits at most `limit` groups. A right column in a
    /// semi or anti join refuses: neither emits a partner. The empty key
    /// yields exactly one group, even over no pairs.
    pub fn new(mode: Mode, group: JoinedGroup<'_>, limit: usize) -> Result<Self> {
        let by = group.by.iter().cloned().map(ScalarExpr::Column).collect();
        let measures = group.measures.iter().map(ComputedMeasure::from).collect();
        Self::new_expr(mode, by, measures, limit)
    }

    /// A reduction whose group dimensions and measures are computed [`ScalarExpr`]s.
    /// Every expression is checked before any pair folds; semi and anti joins refuse any right column reference.
    pub fn new_expr(
        mode: Mode, by: Vec<ScalarExpr<Column>>, measures: Vec<ComputedMeasure>, limit: usize,
    ) -> Result<Self> {
        check_reduction_exprs(mode, &by, &measures)?;
        if !equijoin_step::reduction_limit_valid(limit) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "A grouped join admits at least one group"));
        }
        let empty = measures.iter().map(initial_measure_fold).collect::<Result<Vec<_>>>()?;
        // The empty key's one group is bounded by the query's measures alone.
        let groups = if by.is_empty() { BTreeMap::from([(whole_key(), OpenGroup::new(&empty))]) } else { BTreeMap::new() };
        Ok(Self { mode, by, measures, on_predicate: None, matching: None, empty, groups, limit })
    }

    /// Omit the empty global group when `by` is empty and no pair matches
    /// (`empty: "empty"`). Must be configured before folding any pairs.
    pub fn omit_empty_global(mut self) -> Self {
        if self.by.is_empty() {
            self.groups.clear();
        }
        self
    }

    /// Require candidate right partners to satisfy `predicate` before matching.
    /// Unlike [`Self::matching`], a right partner that fails `on_predicate` is
    /// treated as non-matching (so under `Left` or `Anti` a left row whose
    /// candidates all fail emits unmatched, and under `Semi` it emits nothing).
    /// May reference `Side::Right` columns on every join mode including `Semi` and `Anti`.
    pub fn on_predicate(mut self, predicate: TuplePredicate<Column>) -> Result<Self> {
        predicate.check()?;
        self.on_predicate = (!predicate.is_trivial()).then_some(predicate);
        Ok(self)
    }

    /// Fold only the pairs that pass `predicate`. It runs after matching, so it never turns a matched left row into an
    /// unmatched one. A pair it drops admits no group and charges no state, and still counts as folded work.
    pub fn matching(mut self, predicate: TuplePredicate<Column>) -> Result<Self> {
        predicate.check()?;
        let has_right = predicate.columns().iter().any(|column| column.side == Side::Right);
        if !equijoin_step::right_column_allowed(shows_right(self.mode), has_right) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Semi and anti joins test left fields only"));
        }
        self.matching = (!predicate.is_trivial()).then_some(predicate);
        Ok(self)
    }

    /// Groups admitted so far.
    pub fn groups(&self) -> usize {
        self.groups.len()
    }

    /// True iff this reduction carries its own `on_predicate` or `matching` predicate.
    /// When driven by [`super::join_traversal::JoinTraversal`], predicates live on the
    /// traversal alone so fallible expressions are never evaluated twice.
    pub fn has_predicates(&self) -> bool {
        self.on_predicate.is_some() || self.matching.is_some()
    }

    /// Fold one emitted terminal pair directly into this reduction without materializing
    /// an extended tuple. Returns [`Fold::OverBound`] if admitting the pair's group
    /// would exceed the declared group limit.
    pub fn fold_pair(
        &mut self,
        left: &JoinedRow,
        right: Option<&JoinedRow>,
        budget: &mut impl Admission,
    ) -> Result<Fold<()>> {
        if self.pair(left, right, budget)? {
            Ok(Fold::Folded(()))
        } else {
            Ok(Fold::OverBound)
        }
    }

    /// Fold one pair, given its left row and its partner's row, if any.
    fn pair(&mut self, left: &JoinedRow, right: Option<&JoinedRow>, budget: &mut impl Admission) -> Result<bool> {
        fold_pair(
            &self.by,
            &self.measures,
            self.matching.as_ref(),
            &self.empty,
            &mut self.groups,
            self.limit,
            left,
            right,
            budget,
        )
    }

    /// Fold every pair of one settled window, in left-major order. Each
    /// side's `rows` are the disclosed images of its admitted window, in
    /// the same order as its `keys`; a missing field is null. Every probe
    /// of `left` must have its complete right run in `right`.
    pub fn window<K: Ord>(
        &mut self, left: (&[Option<K>], &[&JoinedRow]), right: (&[Option<K>], &[JoinedRow]), scratch_bytes: usize,
        budget: &mut impl Admission,
    ) -> Result<Fold<Receipt>> {
        let ((left_keys, left_rows), (right_keys, right_rows)) = (left, right);
        if !equijoin_step::reduction_window_valid(left_keys.len(), right_keys.len(), left_rows.len(), right_rows.len()) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
        }
        with_scratch(budget, run_workspace(right_keys.len()), |budget| {
            let index = JoinMatches::new(left_keys, right_keys, scratch_bytes);
            let folded = if self.on_predicate.is_some() {
                self.fold_window_filtered(&index, left_rows, right_rows, budget)?
            } else {
                self.fold_window_plain(&index, left_keys.len(), left_rows, right_rows, budget)?
            };
            Ok(match folded {
                Fold::OverBound => Fold::OverBound,
                Fold::Folded(enumerated) => Fold::Folded(Receipt {
                    strategy: index.strategy(), workspace_bytes: index.workspace_bytes(), enumerated, replayed: 0,
                }),
            })
        })
    }

    fn fold_window_plain<K: Ord>(
        &mut self, index: &JoinMatches<'_, K>, left_len: usize,
        left_rows: &[&JoinedRow], right_rows: &[JoinedRow], budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        let mut enumerated = 0;
        for pair in pairs(self.mode, index, left_len) {
            enumerated += 1;
            let right_row = pair.right.map(|ordinal| entry(right_rows, ordinal)).transpose()?;
            if !self.pair(entry(left_rows, pair.left)?, right_row, budget)? {
                return Ok(Fold::OverBound);
            }
        }
        Ok(Fold::Folded(enumerated))
    }

    fn fold_window_filtered<K: Ord>(
        &mut self, index: &JoinMatches<'_, K>,
        left_rows: &[&JoinedRow], right_rows: &[JoinedRow], budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        let mut enumerated = 0;
        for (ordinal, &left_row) in left_rows.iter().enumerate() {
            match self.fold_window_row(index.run(ordinal), left_row, right_rows, budget)? {
                Fold::Folded(seen) => enumerated += seen,
                Fold::OverBound => return Ok(Fold::OverBound),
            }
        }
        Ok(Fold::Folded(enumerated))
    }

    fn fold_window_candidate(
        &mut self, left_row: &JoinedRow, right_row: &JoinedRow, matched_any: &mut bool, budget: &mut impl Admission,
    ) -> Result<bool> {
        let Some(on_pred) = self.on_predicate.as_ref() else { return Ok(true) };
        if !eval_on_pair(on_pred, left_row, right_row)? { return Ok(true); }
        let first = !*matched_any;
        *matched_any = true;
        fold_on_match(
            self.mode, first, &self.by, &self.measures, self.matching.as_ref(),
            &self.empty, &mut self.groups, self.limit, left_row, right_row, budget,
        )
    }

    fn fold_window_row(
        &mut self, run: Run<'_>, left_row: &JoinedRow, right_rows: &[JoinedRow], budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        let Some(on_pred) = self.on_predicate.as_ref() else { return Ok(Fold::Folded(0)); };
        let can_fail = on_pred.can_fail(&|_| Kind::Open);
        let (mut enumerated, mut matched_any) = (0, false);
        for nth in 0..run.len() {
            let Some(right_ord) = run.get(nth) else { break };
            enumerated += 1;
            let right_row = entry(right_rows, right_ord)?;
            if !self.fold_window_candidate(left_row, right_row, &mut matched_any, budget)? {
                return Ok(Fold::OverBound);
            }
            if !reads_on(self.mode, matched_any, can_fail) { break; }
        }
        if equijoin_step::unmatched_emits_at_end(true, matched_any, left_alone(self.mode, false)) {
            enumerated += 1;
            if !self.pair(left_row, None, budget)? { return Ok(Fold::OverBound); }
        }
        Ok(Fold::Folded(enumerated))
    }

    /// Fold one page of a single key's right run, in right index order,
    /// against every left row probing that key. `before` partners of the
    /// run were folded by earlier pages and `ended` says the run ends with
    /// this page. A left or anti row without partners folds only once the
    /// run ended empty; a semi row folds once, at its first partner, so a
    /// semi or anti caller stops after one partner. Returns the pairs folded.
    ///
    /// Refuses if [`Self::on_predicate`] is configured; use [`Self::run_matched`]
    /// to track per-left-row match state across pages.
    pub fn run(
        &mut self, left: &[&JoinedRow], partners: &[JoinedRow], before: usize, ended: bool, budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        if self.on_predicate.is_some() {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "A join with an on-predicate requires run_matched"));
        }
        if !equijoin_step::run_window_valid(false, shows_right(self.mode), left.len(), partners.len(), before) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join run"));
        }
        let alone = alone_on_page(self.mode, before, partners.len(), ended);
        let matched = if shows_right(self.mode) { partners } else { &[] };
        let mut folded = 0;
        for row in left {
            match self.fold_run_row(row, alone, matched, budget)? {
                Fold::Folded(count) => folded += count,
                Fold::OverBound => return Ok(Fold::OverBound),
            }
        }
        Ok(Fold::Folded(folded))
    }

    fn fold_run_row(
        &mut self, row: &JoinedRow, alone: bool, matched: &[JoinedRow], budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        let mut folded = 0;
        for partner in alone.then_some(None).into_iter().chain(matched.iter().map(Some)) {
            folded += 1;
            if !self.pair(row, partner, budget)? {
                return Ok(Fold::OverBound);
            }
        }
        Ok(Fold::Folded(folded))
    }

    /// Fold one page of candidate right partners against `left`, tracking per-slot
    /// match state in `matched` across pages so [`Self::on_predicate`] decides
    /// `Inner`/`Left`/`Semi`/`Anti` matching identically to a single full scan.
    pub fn run_matched(
        &mut self,
        left: &[&JoinedRow],
        partners: &[JoinedRow],
        matched: &mut [bool],
        ended: bool,
        budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        if !equijoin_step::run_matched_window_valid(left.len(), partners.len(), matched.len()) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join run"));
        }
        let mut folded = 0usize;
        let can_fail = self.on_predicate.as_ref().is_some_and(|on| on.can_fail(&|_| Kind::Open));
        for (&row, matched) in left.iter().zip(matched) {
            match self.fold_matched_slot(row, partners, matched, ended, can_fail, budget)? {
                Fold::Folded(count) => folded += count,
                Fold::OverBound => return Ok(Fold::OverBound),
            }
        }
        Ok(Fold::Folded(folded))
    }

    fn fold_matched_slot(
        &mut self, row: &JoinedRow, partners: &[JoinedRow], matched: &mut bool,
        ended: bool, can_fail: bool, budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        let mut folded = 0usize;
        for partner in partners {
            if !reads_on(self.mode, *matched, can_fail) { break; }
            folded += 1;
            if !self.on_predicate.as_ref().map_or(Ok(true), |pred| eval_on_pair(pred, row, partner))? { continue; }
            let first = !*matched;
            *matched = true;
            if !fold_on_match(
                self.mode, first, &self.by, &self.measures, self.matching.as_ref(),
                &self.empty, &mut self.groups, self.limit, row, partner, budget,
            )? { return Ok(Fold::OverBound); }
        }
        if equijoin_step::unmatched_emits_at_end(ended, *matched, left_alone(self.mode, false)) {
            folded += 1;
            if !self.pair(row, None, budget)? { return Ok(Fold::OverBound); }
        }
        Ok(Fold::Folded(folded))
    }

    /// The groups in key order.
    pub fn finish(self) -> Vec<Group> {
        in_key_order(self.groups.into_iter().map(OpenGroup::shown).map(|(key, measures)| Group {
            key, measures: measures.into_iter().map(MeasureFold::finish).collect(),
        }).collect(), |group| &group.key)
    }

    /// The groups in key order, releasing transient accumulator bytes (such as
    /// [`ComputedMeasure::CountDistinct`] sets) back to `budget`.
    pub fn finish_releasing(self, budget: &mut impl Admission) -> Vec<Group> {
        in_key_order(self.groups.into_iter().map(OpenGroup::shown).map(|(key, measures)| Group {
            key,
            measures: measures.into_iter().map(|measure| measure.finish_releasing(budget)).collect(),
        }).collect(), |group| &group.key)
    }

    /// Drop unfinished reduction state and release transient accumulator bytes.
    pub fn release(mut self, budget: &mut impl Admission) {
        for group in self.groups.values_mut() {
            for measure in &mut group.measures {
                measure.release_transient(budget);
            }
        }
    }
}

fn check_reduction_exprs(mode: Mode, by: &[ScalarExpr<Column>], measures: &[ComputedMeasure]) -> Result<()> {
    for expr in by.iter().chain(measures.iter().filter_map(ComputedMeasure::expr)) {
        expr.check().map_err(ScalarError::into_anomaly)?;
        let has_right = expr.columns().into_iter().any(|column| column.side == Side::Right);
        if !equijoin_step::right_column_allowed(shows_right(mode), has_right) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Semi and anti joins group and measure left fields only"));
        }
    }
    Ok(())
}

fn initial_measure_fold(measure: &ComputedMeasure) -> Result<MeasureFold> {
    Ok(match measure {
        ComputedMeasure::Count => MeasureFold::Count(Some(0)),
        ComputedMeasure::CountNonNull(_) => MeasureFold::CountNonNull(Some(0)),
        ComputedMeasure::CountDistinct(_) => MeasureFold::CountDistinct { seen: BTreeSet::new(), bytes: 0 },
        ComputedMeasure::Sum(_) | ComputedMeasure::FloatSum(_) => MeasureFold::Sum(LinearSum::default()),
        ComputedMeasure::DecimalSum { scale, .. } => {
            if !equijoin_step::decimal_sum_scale_valid(*scale) {
                return Err(Anomaly::from_code(INVALID_PREDICATE, "A decimal sum scale exceeds 38"));
            }
            MeasureFold::decimal_sum(*scale)
        }
        ComputedMeasure::Min(_) => MeasureFold::Min(None),
        ComputedMeasure::Max(_) => MeasureFold::Max(None),
    })
}

#[allow(clippy::too_many_arguments)]
fn fold_on_match(
    mode: Mode, first: bool, by: &[ScalarExpr<Column>], measures: &[ComputedMeasure],
    matching: Option<&TuplePredicate<Column>>, empty: &[MeasureFold], groups: &mut OpenGroups,
    limit: usize, left: &JoinedRow, right: &JoinedRow, budget: &mut impl Admission,
) -> Result<bool> {
    match equijoin_step::on_match_emission(shows_right(mode), left_alone(mode, true), first) {
        OnMatchEmit::EmitPair => fold_pair(by, measures, matching, empty, groups, limit, left, Some(right), budget),
        OnMatchEmit::EmitLeftAlone => fold_pair(by, measures, matching, empty, groups, limit, left, None, budget),
        OnMatchEmit::Skip => Ok(true),
    }
}

fn check_typed_sum(is_typed: bool, is_null: bool, ok: bool, msg: &'static str) -> Result<()> {
    if !equijoin_step::measure_value_admitted(is_typed, is_null, ok) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, msg));
    }
    Ok(())
}

fn decimal_scale_ok(value: &Value, max_scale: u8) -> bool {
    matches!(value, Value::Decimal { scale, .. } if *scale <= max_scale)
}

fn validate_measure_value(measure: &ComputedMeasure, value: Option<&Value>) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    let is_null = value.is_null();
    match measure {
        ComputedMeasure::Sum(_) =>
            check_typed_sum(true, is_null, matches!(value, Value::Int64(_)), "A joined sum takes an integer field"),
        ComputedMeasure::FloatSum(_) =>
            check_typed_sum(true, is_null, matches!(value, Value::Float64(_)), "A joined floating sum takes a float field"),
        ComputedMeasure::DecimalSum { scale, .. } => check_typed_sum(
            true, is_null, decimal_scale_ok(value, *scale),
            "A joined decimal sum takes a decimal of its declared scale",
        ),
        _ => check_typed_sum(false, is_null, true, ""),
    }
}

fn eval_measured_values<'v>(measures: &[ComputedMeasure], read: &impl Fn(&Column) -> &'v Value) -> Result<Vec<Option<Value>>> {
    let mut measured = Vec::with_capacity(measures.len());
    for measure in measures {
        let value = measure.expr().map(|expr| expr.eval(read).map_err(ScalarError::into_anomaly)).transpose()?;
        validate_measure_value(measure, value.as_ref())?;
        measured.push(value);
    }
    Ok(measured)
}

#[allow(clippy::too_many_arguments)]
fn fold_pair(
    by: &[ScalarExpr<Column>],
    measures: &[ComputedMeasure],
    matching: Option<&TuplePredicate<Column>>,
    empty: &[MeasureFold],
    groups: &mut OpenGroups,
    limit: usize,
    left: &JoinedRow,
    right: Option<&JoinedRow>,
    budget: &mut impl Admission,
) -> Result<bool> {
    let read = |column: &Column| column.of(left, right);
    if let Some(predicate) = matching
        && !predicate.holds_checked(&read).map_err(ScalarError::into_anomaly)?
    {
        return Ok(true);
    }
    // Evaluate group keys BEFORE measures to match maintained/relational.rs and the guest
    // relation evaluator on deterministic error ordering.
    let key: Vec<Value> = by
        .iter()
        .map(|expr| expr.eval(&read).map_err(ScalarError::into_anomaly))
        .collect::<Result<_>>()?;
    let measured = eval_measured_values(measures, &read)?;
    let Some(group) = admit_group(groups, key.iter(), empty, limit, budget)? else {
        return Ok(false);
    };
    for (fold, value) in group.iter_mut().zip(&measured) {
        fold.push(value.as_ref().filter(|value| !value.is_null()), LiveRows::ONE, budget)?;
    }
    Ok(true)
}

/// A bounded, workspace-charged intermediate right relation sorted by its join key.
/// Duplicate keys preserve their original input order, and every byte is charged before holding.
#[derive(Debug)]
pub struct MaterializedRight {
    keys: Vec<Option<JoinKey>>,
    rows: Vec<JoinedRow>,
    held: u64,
    unkeyed: bool,
    distinct_keys: u64,
    max_key_fanout: u64,
}

fn checked_materialized_entry_bytes(key: Option<&JoinKey>, row: &JoinedRow) -> Result<u64> {
    let slot_key = u64::try_from(size_of::<Option<JoinKey>>()).map_err(|_| exhausted())?;
    let slot_row = u64::try_from(size_of::<JoinedRow>()).map_err(|_| exhausted())?;
    let key_bytes = u64::try_from(key.map_or(0, JoinKey::held_bytes)).map_err(|_| exhausted())?;
    let slots = checked_add_bytes(slot_key, slot_row)?;
    let with_key = checked_add_bytes(slots, key_bytes)?;
    checked_add_bytes(with_key, checked_fields_bytes(row)?)
}

fn check_materialized_key_exprs(
    key_exprs: &[ScalarExpr<String>], types: &impl Fn(&str) -> Option<ColumnType>,
) -> Result<()> {
    for expr in key_exprs {
        expr.check().map_err(ScalarError::into_anomaly)?;
        let look = |name: &String| KeyWithoutOrder::of_column(name, &types(name)?);
        if let Some(refused) = KeyWithoutOrder::of_expr(expr, &look) { return Err(refused.into_anomaly()); }
    }
    Ok(())
}

fn charge_keyed_entries(
    rows: Vec<JoinedRow>, key_exprs: &[ScalarExpr<String>], equality: KeyEquality, budget: &mut impl Admission,
) -> Result<(Vec<(Option<JoinKey>, usize, JoinedRow)>, u64)> {
    let mut entries = Vec::with_capacity(rows.len());
    let mut bytes = 0u64;
    for (ordinal, row) in rows.into_iter().enumerate() {
        let parts = key_exprs.iter().map(|expr| expr.eval(&|name: &String| row.get(name).unwrap_or(&NULL))).collect();
        let charged = (|| -> Result<(Option<JoinKey>, u64)> {
            let key = row_key(parts, equality).map_err(ScalarError::into_anomaly)?;
            let entry_bytes = checked_materialized_entry_bytes(key.as_ref(), &row)?;
            let next_bytes = checked_add_bytes(bytes, entry_bytes)?;
            budget.charge(entry_bytes)?;
            Ok((key, next_bytes))
        })();
        match charged {
            Ok((key, next_bytes)) => { bytes = next_bytes; entries.push((key, ordinal, row)); }
            Err(error) => { budget.release(bytes); return Err(error); }
        }
    }
    Ok((entries, bytes))
}

fn collect_sorted_entries(
    mut entries: Vec<(Option<JoinKey>, usize, JoinedRow)>,
) -> (Vec<Option<JoinKey>>, Vec<JoinedRow>, KeyRunStats) {
    entries.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    let mut keys = Vec::with_capacity(entries.len());
    let mut sorted = Vec::with_capacity(entries.len());
    let mut stats = KeyRunStats { distinct: 0, run_len: 0, max_fanout: 0 };
    for (key, _, row) in entries {
        if let Some(ref k) = key {
            let same = keys.last().and_then(Option::as_ref) == Some(k);
            stats = equijoin_step::step_key_run(same, stats);
        }
        keys.push(key);
        sorted.push(row);
    }
    (keys, sorted, stats)
}

impl MaterializedRight {
    /// Materialize `rows` keyed by evaluating `key_exprs` under `equality`, bounded by `max_rows`.
    /// Charges both keys and rows to `budget` before sorting or holding; on refusal charges nothing.
    /// `types` gives the type of a column where it is known, so a key without an order is refused before any row is read.
    pub fn new(
        rows: Vec<JoinedRow>, key_exprs: &[ScalarExpr<String>], types: &impl Fn(&str) -> Option<ColumnType>,
        equality: KeyEquality, max_rows: usize, budget: &mut impl Admission,
    ) -> Result<Self> {
        if !(1..=MAX_JOIN_KEYS).contains(&key_exprs.len()) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "A join key names 1 to 8 fields"));
        }
        if !equijoin_step::materialized_keys_valid(key_exprs.len(), rows.len(), max_rows) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Intermediate right relation exceeds row bound"));
        }
        check_materialized_key_exprs(key_exprs, types)?;
        let (entries, bytes) = charge_keyed_entries(rows, key_exprs, equality, budget)?;
        let (keys, sorted, stats) = collect_sorted_entries(entries);
        Ok(Self {
            keys, rows: sorted, held: bytes, unkeyed: false,
            distinct_keys: stats.distinct, max_key_fanout: stats.max_fanout,
        })
    }

    /// Materialize an unkeyed right relation for a bounded non-equi / theta join.
    /// Preserves original input order and charges every row to `budget` before holding.
    pub fn new_unkeyed(rows: Vec<JoinedRow>, max_rows: usize, budget: &mut impl Admission) -> Result<Self> {
        if rows.len() > max_rows {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Intermediate right relation exceeds row bound"));
        }
        let mut kept = Vec::with_capacity(rows.len());
        let mut bytes = 0u64;
        let slot_row = u64::try_from(size_of::<JoinedRow>())
            .map_err(|_| exhausted())?;
        for row in rows {
            let entry_bytes = match checked_fields_bytes(&row).and_then(|fields| checked_add_bytes(slot_row, fields)) {
                Ok(entry) => entry,
                Err(error) => {
                    budget.release(bytes);
                    return Err(error);
                }
            };
            let next_bytes = match checked_add_bytes(bytes, entry_bytes) {
                Ok(next) => next,
                Err(error) => {
                    budget.release(bytes);
                    return Err(error);
                }
            };
            if let Err(error) = budget.charge(entry_bytes) {
                budget.release(bytes);
                return Err(error);
            }
            bytes = next_bytes;
            kept.push(row);
        }
        Ok(Self {
            keys: Vec::new(),
            rows: kept,
            held: bytes,
            unkeyed: true,
            distinct_keys: 0,
            max_key_fanout: 0,
        })
    }

    pub fn is_unkeyed(&self) -> bool {
        self.unkeyed
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Exact count of distinct non-null join keys in this materialized right relation,
    /// or `None` when unkeyed. Bijection's kernel orders its joins by it.
    pub fn distinct_key_count(&self) -> Option<u64> {
        (!self.unkeyed).then_some(self.distinct_keys)
    }

    /// Exact maximum multiplicity of any single join key in this materialized right relation,
    /// or `None` when unkeyed or empty of non-null keys.
    pub fn max_key_fanout(&self) -> Option<u64> {
        (!self.unkeyed && self.max_key_fanout > 0).then_some(self.max_key_fanout)
    }

    /// Exact bytes currently held in memory by this materialized right relation.
    pub fn held_bytes(&self) -> u64 {
        self.held
    }

    pub fn rows(&self) -> &[JoinedRow] {
        &self.rows
    }

    /// The contiguous slice of right rows matching `key`, in original input order.
    pub fn range_for(&self, key: &JoinKey) -> Range<usize> {
        let probe = Some(key);
        let start = self.keys.partition_point(|slot| slot.as_ref() < probe);
        let end = self.keys.partition_point(|slot| slot.as_ref() <= probe);
        start..end
    }

    #[allow(clippy::indexing_slicing, reason = "Every row has one key slot, so a range of the keys is a range of the rows.")]
    pub fn run_for(&self, key: &JoinKey) -> &[JoinedRow] {
        &self.rows[self.range_for(key)]
    }

    /// Emit up to `limit` pairs against `left_keys` from `from`, in left-major, right-input order.
    pub fn page_pairs(&self, mode: Mode, left_keys: &[Option<JoinKey>], from: Resume, limit: usize) -> Result<Page> {
        if self.unkeyed {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "An unkeyed materialized right relation requires page_pairs_filtered"));
        }
        if !equijoin_step::materialized_page_valid(false, left_keys.len(), left_keys.len(), limit) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
        }
        let mut page = PairPage::starting(from, left_keys.len(), limit).map_err(stale_equality)?;
        for (ordinal, key) in left_keys.iter().enumerate().skip(from.left) {
            let range = key.as_ref().map_or(0..0, |key| self.range_for(key));
            let right = |nth: usize| (shows_right(mode) && nth < range.len()).then(|| range.start + nth);
            if !page.take(ordinal, emissions(mode, range.len()), right).map_err(stale_equality)? { break; }
        }
        Ok(Page::of(page, JoinStrategy::Seek, 0, 0))
    }

    fn candidate_range(&self, left_keys: &[Option<JoinKey>], ordinal: usize) -> Range<usize> {
        if self.unkeyed {
            0..self.rows.len()
        } else {
            left_keys.get(ordinal).and_then(Option::as_ref).map_or(0..0, |key| self.range_for(key))
        }
    }

    fn filtered_match_slots(
        &self, mode: Mode, left_row: &JoinedRow, range: Range<usize>,
        on_predicate: Option<&TuplePredicate<Column>>, can_fail: bool,
    ) -> Result<Vec<usize>> {
        let mut matched_slots = Vec::new();
        for (slot, right_row) in self.rows.iter().enumerate().take(range.end).skip(range.start) {
            let matched = on_predicate.map_or(Ok(true), |pred| eval_on_pair(pred, left_row, right_row))?;
            if matched && (shows_right(mode) || matched_slots.is_empty()) {
                // A semi or an anti row is decided by its first match, and its later ones are only asked.
                matched_slots.push(slot);
            }
            if !reads_on(mode, !matched_slots.is_empty(), can_fail) { break; }
        }
        Ok(matched_slots)
    }

    /// Emit up to `limit` pairs against `left_rows` (and `left_keys` when keyed),
    /// applying optional `on_predicate` before deciding `Inner`/`Left`/`Semi`/`Anti`
    /// matching. Supports both keyed joins with `on_predicate` and unkeyed non-equi joins.
    pub fn page_pairs_filtered(
        &self,
        mode: Mode,
        left_keys: &[Option<JoinKey>],
        left_rows: &[JoinedRow],
        on_predicate: Option<&TuplePredicate<Column>>,
        from: Resume,
        limit: usize,
    ) -> Result<Page> {
        if !equijoin_step::materialized_page_valid(self.unkeyed, left_keys.len(), left_rows.len(), limit) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid join window"));
        }
        if let Some(predicate) = on_predicate { predicate.check()?; }
        let stale = |_: StalePosition| Anomaly::from_code(INVALID_PREDICATE, "Stale join position");
        let mut page = PairPage::starting(from, left_rows.len(), limit).map_err(stale)?;
        let can_fail = on_predicate.is_some_and(|on| on.can_fail(&|_| Kind::Open));
        for (ordinal, left_row) in left_rows.iter().enumerate().skip(from.left) {
            let range = self.candidate_range(left_keys, ordinal);
            let matched_slots = self.filtered_match_slots(mode, left_row, range, on_predicate, can_fail)?;
            let right = |nth: usize| shows_right(mode).then(|| matched_slots.get(nth).copied()).flatten();
            if !page.take(ordinal, emissions(mode, matched_slots.len()), right).map_err(stale)? { break; }
        }
        Ok(Page::of(page, if self.unkeyed { JoinStrategy::Nested } else { JoinStrategy::Seek }, 0, 0))
    }

    fn candidate_slice(&self, left_keys: &[Option<JoinKey>], idx: usize) -> &[JoinedRow] {
        if self.unkeyed {
            &self.rows[..]
        } else {
            left_keys.get(idx).and_then(Option::as_ref).map_or(&[], |key| self.run_for(key))
        }
    }

    /// Fold one window of left rows directly into `reduction` against this materialized right relation.
    /// Supports both keyed and unkeyed right relations, and honors `reduction.on_predicate` when set.
    pub fn fold_into(
        &self, reduction: &mut JoinReduction, left_keys: &[Option<JoinKey>], left_rows: &[&JoinedRow],
        budget: &mut impl Admission,
    ) -> Result<Fold<usize>> {
        if !equijoin_step::materialized_fold_valid(self.unkeyed, left_keys.len(), left_rows.len()) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
        }
        let existence = !shows_right(reduction.mode);
        let has_on = reduction.on_predicate.is_some();
        let can_fail = reduction.on_predicate.as_ref().is_some_and(|on| on.can_fail(&|_| Kind::Open));
        let mut total = 0usize;
        for (idx, &row) in left_rows.iter().enumerate() {
            let slice = self.candidate_slice(left_keys, idx);
            let step = if has_on {
                fold_slice_with_on(reduction, row, slice, can_fail, budget)?
            } else {
                fold_slice_plain(reduction, row, slice, existence, budget)?
            };
            match step {
                Fold::Folded(pairs) => total += pairs,
                Fold::OverBound => return Ok(Fold::OverBound),
            }
        }
        Ok(Fold::Folded(total))
    }

    /// Drop the materialized relation and return its charged bytes.
    pub fn release(self, budget: &mut impl Admission) {
        budget.release(self.held);
    }
}

fn fold_slice_with_on(
    reduction: &mut JoinReduction, row: &JoinedRow, slice: &[JoinedRow], can_fail: bool, budget: &mut impl Admission,
) -> Result<Fold<usize>> {
    let mut matched = [false];
    if slice.is_empty() {
        return reduction.run_matched(&[row], &[], &mut matched, true, budget);
    }
    let (mut total, mut before) = (0usize, 0usize);
    for chunk in slice.chunks(SIDE_LIMIT) {
        let ended = equijoin_step::chunk_reaches_end(before, chunk.len(), slice.len());
        match reduction.run_matched(&[row], chunk, &mut matched, ended, budget)? {
            Fold::Folded(pairs) => total += pairs,
            Fold::OverBound => return Ok(Fold::OverBound),
        }
        before += chunk.len();
        if !reads_on(reduction.mode, matched[0], can_fail) { break; }
    }
    Ok(Fold::Folded(total))
}

fn fold_slice_plain(
    reduction: &mut JoinReduction, row: &JoinedRow, slice: &[JoinedRow], existence: bool, budget: &mut impl Admission,
) -> Result<Fold<usize>> {
    let Some(first) = slice.first() else {
        return reduction.run(&[row], &[], 0, true, budget);
    };
    if existence {
        return reduction.run(&[row], std::slice::from_ref(first), 0, true, budget);
    }
    let (mut total, mut before) = (0usize, 0usize);
    for chunk in slice.chunks(SIDE_LIMIT) {
        let ended = equijoin_step::chunk_reaches_end(before, chunk.len(), slice.len());
        match reduction.run(&[row], chunk, before, ended, budget)? {
            Fold::Folded(pairs) => total += pairs,
            Fold::OverBound => return Ok(Fold::OverBound),
        }
        before += chunk.len();
    }
    Ok(Fold::Folded(total))
}


/// The entry at a position that a match or a page of the same window gave.
pub(super) fn entry<T>(window: &[T], at: usize) -> Result<&T> {
    window.get(at).ok_or_else(|| Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"))
}

impl JoinKey {
    fn cmp_prefix(&self, other: &Self, width: usize) -> Ordering {
        self.values().iter().zip(other.values()).take(width)
            .map(|(a, b)| compare_values(a, b)).find(|c| c.is_ne()).unwrap_or(Ordering::Equal)
    }
}

fn composite_member_fits(key: &JoinKey, first: &JoinKey, width: usize, points: bool) -> bool {
    !key.values().iter().take(width).any(Value::is_null)
        && (points || key.cmp_prefix(first, width - 1).is_eq())
}

/// One range can enumerate values of its last indexed component under
/// a common prefix. Null prefixes use a separate run seek.
pub fn composite_group(probes: &[&JoinKey], width: usize, points: bool) -> Result<usize> {
    if width == 0 || probes.iter().any(|k| k.values().len() < width) || !probes.is_sorted() {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid composite probe order"));
    }
    let Some(first) = probes.first() else { return Ok(0) };
    Ok(probes.iter().take_while(|key| composite_member_fits(key, first, width, points)).count())
}

fn bad_composite_batch() -> Anomaly { Anomaly::from_code(INVALID_PREDICATE, "Invalid composite batch") }

fn validate_composite_batch(probes: &[&JoinKey], width: usize, least: &JoinKey, keys: &[Option<JoinKey>], rows_len: usize) -> Result<()> {
    let valid_window = equijoin_step::composite_window_valid(width, least.values().len(), keys.len(), rows_len);
    let len_mismatch = keys.iter().any(|k| k.as_ref().is_none_or(|k| k.values().len() != least.values().len()));
    let ordered = keys.is_sorted_by(|a, b| matches!((a, b), (Some(a), Some(b)) if a.cmp_prefix(b, width).is_le()));
    if !valid_window || !probes.is_sorted() || len_mismatch || !ordered {
        return Err(bad_composite_batch());
    }
    Ok(())
}

fn composite_batch_below(probes: &[&JoinKey], width: usize, done: bool, least: &JoinKey, keys: &[Option<JoinKey>]) -> Result<Option<JoinKey>> {
    if done { return Ok(None); }
    let last = keys.last().and_then(Option::as_ref).unwrap_or(least);
    Ok(Some(probes.iter().copied().find(|p| p.cmp_prefix(last, width).is_ge()).ok_or_else(bad_composite_batch)?.clone()))
}

fn collect_composite_matches<T>(
    probes: &[&JoinKey], width: usize, full_len: usize, end: usize, keys: Vec<Option<JoinKey>>, rows: Vec<T>,
) -> Result<(Vec<Option<JoinKey>>, Vec<T>)> {
    let mut matched = Vec::new();
    for (key, row) in keys.into_iter().zip(rows).take(end) {
        let key = key.ok_or_else(bad_composite_batch)?;
        if probes.binary_search(&&key).is_ok() {
            matched.push((Some(key), row));
        } else if width == full_len {
            return Err(bad_composite_batch());
        }
    }
    if width < full_len { matched.sort_by(|a, b| a.0.cmp(&b.0)); }
    Ok(matched.into_iter().unzip())
}

/// Keys retain even null suffixes here so an unmatched row still bounds
/// the indexed prefix. Only complete prefixes can settle a batch. Preserve
/// index order among equal full keys. The row payload stays opaque.
pub fn composite_batch<T>(
    probes: &[&JoinKey], width: usize, done: bool, keys: Vec<Option<JoinKey>>, rows: Vec<T>,
) -> Result<(Vec<Option<JoinKey>>, Vec<T>, Option<JoinKey>)> {
    let least = *probes.first().ok_or_else(bad_composite_batch)?;
    validate_composite_batch(probes, width, least, &keys, rows.len())?;
    let below = composite_batch_below(probes, width, done, least, &keys)?;
    let behind: Vec<bool> = keys.iter().flatten()
        .map(|key| below.as_ref().is_some_and(|below| key.cmp_prefix(below, width).is_ge())).collect();
    let end = key_reach::reach(&behind).ok_or_else(bad_composite_batch)?;
    let (keys, rows) = collect_composite_matches(probes, width, least.values().len(), end, keys, rows)?;
    Ok((keys, rows, below))
}

fn unpack_composite_run_keys(probe: &JoinKey, width: usize, keys: Vec<Option<JoinKey>>, bad: impl Fn() -> Anomaly) -> Result<Vec<JoinKey>> {
    let exact = width == probe.values().len() && !probe.values().iter().any(Value::is_null);
    let keys: Vec<JoinKey> = keys.into_iter().collect::<Option<_>>().ok_or_else(&bad)?;
    if keys.iter().any(|key| key.values().len() != probe.values().len() || (exact && key != probe)) { return Err(bad()); }
    Ok(keys)
}

/// A filtered page with no exact matches can still be inside the run.
pub fn composite_run<T>(
    probe: &JoinKey, width: usize, done: bool, keys: Vec<Option<JoinKey>>, rows: Vec<T>,
) -> Result<(Vec<T>, bool)> {
    let bad = || Anomaly::from_code(INVALID_PREDICATE, "Invalid composite run");
    if !equijoin_step::composite_window_valid(width, probe.values().len(), keys.len(), rows.len()) {
        return Err(bad());
    }
    let keys = unpack_composite_run_keys(probe, width, keys, bad)?;
    let behind: Vec<bool> = keys.iter().map(|key| key.cmp_prefix(probe, width).is_gt()).collect();
    let end = key_reach::reach(&behind).ok_or_else(bad)?;
    let kept = keys.iter().zip(rows).take(end).filter(|(key, _)| *key == probe).map(|(_, row)| row).collect();
    Ok((kept, equijoin_step::composite_run_finished(done, end, keys.len())))
}

#[cfg(test)]
mod tests {
    use super::{Column, ComputedMeasure, Fold, JoinReduction, JoinedGroup, JoinedMeasure, Mode, Pair, Receipt, Resume, SIDE_LIMIT, Side, page, probes};
    use crate::query::tuple_expr::{ScalarExpr, ScalarOp};
    use crate::{filter::Compare, query::{Group, tuple_predicate::{Operand, TuplePredicate}}};
    use crate::{
        model::Value, planning::{JOIN_SCRATCH_BYTES, JoinStrategy}, read::Admission, workspace::{OPERATOR_STATE_BYTES, Workspace},
    };
    use rtdb_value::error::{BusyKind, Kind};
    use std::collections::BTreeMap;

    fn all(mode: Mode, left: &[Option<&str>], right: &[Option<&str>], size: usize, bytes: &[usize]) -> Vec<Pair> {
        let mut out = Vec::new();
        let mut from = Resume::default();
        for step in 0.. {
            let next = page(mode, left, right, from, size, bytes[step % bytes.len()]).unwrap();
            out.extend(next.pairs);
            match next.resume {
                Some(resume) => from = resume,
                None => return out,
            }
        }
        unreachable!()
    }

    #[test]
    fn duplicate_product_preserves_left_and_right_order() {
        let left = [Some("a"), None, Some("a"), Some("b")];
        let right = [Some("a"), None, Some("a")];
        assert_eq!(probes(&left).unwrap(), ["a", "b"]);
        for (mode, expected) in [
            (Mode::Inner, vec![(0, Some(0)), (0, Some(2)), (2, Some(0)), (2, Some(2))]),
            (Mode::Left, vec![(0, Some(0)), (0, Some(2)), (1, None), (2, Some(0)), (2, Some(2)), (3, None)]),
            (Mode::Semi, vec![(0, None), (2, None)]),
            (Mode::Anti, vec![(1, None), (3, None)]),
        ] {
            let expected: Vec<_> = expected.into_iter().map(|(left, right)| Pair { left, right }).collect();
            assert_eq!(all(mode, &left, &right, 1, &[0, JOIN_SCRATCH_BYTES]), expected);
            assert_eq!(all(mode, &left, &right, 64, &[JOIN_SCRATCH_BYTES]), expected);
        }
    }

    #[test]
    fn typed_keys_compare_by_value_and_null_never_matches() {
        // Integer keys in index order: -1 sorts before 2, unlike their text.
        let left = [Some(2_i64), None, Some(-1), Some(7)];
        let right = [Some(-1_i64), Some(2), Some(2)];
        assert_eq!(probes(&left).unwrap(), [-1, 2, 7]);
        for bytes in [0, JOIN_SCRATCH_BYTES] {
            let inner = page(Mode::Inner, &left, &right, Resume::default(), 8, bytes).unwrap();
            assert_eq!(inner.pairs, [
                Pair { left: 0, right: Some(1) }, Pair { left: 0, right: Some(2) }, Pair { left: 2, right: Some(0) },
            ]);
            let anti = page(Mode::Anti, &left, &right, Resume::default(), 8, bytes).unwrap();
            assert_eq!(anti.pairs, [Pair { left: 1, right: None }, Pair { left: 3, right: None }]);
        }
    }

    #[test]
    fn one_key_past_the_old_ceiling_pages_without_refusal() {
        // 65 and 1024 visible partners of one key under a one-row left window.
        for width in [65, SIDE_LIMIT] {
            let right = vec![Some("hot"); width];
            let left = [Some("hot")];
            let pairs = all(Mode::Inner, &left, &right, 7, &[0, JOIN_SCRATCH_BYTES]);
            assert_eq!(pairs.len(), width);
            assert!(pairs.iter().enumerate().all(|(nth, pair)| pair.right == Some(nth)));
            assert_eq!(all(Mode::Anti, &left, &right, 1, &[0]), []);
            assert_eq!(all(Mode::Semi, &left, &right, 1, &[0]), [Pair { left: 0, right: None }]);
        }
    }

    #[test]
    fn changing_strategy_inside_a_dense_product() {
        let keys = [Some("a"); 64];
        let first = page(Mode::Inner, &keys, &keys, Resume::default(), 63, 0).unwrap();
        assert_eq!(first.resume, Some(Resume { left: 0, emitted: 63 }));
        let next = page(Mode::Inner, &keys, &keys, first.resume.unwrap(), 2, JOIN_SCRATCH_BYTES).unwrap();
        assert_eq!(next.pairs, [Pair { left: 0, right: Some(63) }, Pair { left: 1, right: Some(0) }]);
        assert_eq!(next.resume, Some(Resume { left: 1, emitted: 1 }));
        assert_eq!(first.receipt.strategy, JoinStrategy::Merge);
        assert_eq!((next.receipt.enumerated, next.receipt.replayed, next.receipt.workspace_bytes), (2, 0, 0));
        // Only a direct scan re-enumerates the emitted prefix of its run.
        let (left, right) = ([Some("b"), Some("a")], [Some("b"), Some("a"), Some("b")]);
        let first = page(Mode::Inner, &left, &right, Resume::default(), 1, 0).unwrap();
        let rest = page(Mode::Inner, &left, &right, first.resume.unwrap(), 2, 0).unwrap();
        assert_eq!(rest.receipt.strategy, JoinStrategy::Nested);
        assert_eq!(rest.pairs, [Pair { left: 0, right: Some(2) }, Pair { left: 1, right: Some(1) }]);
        assert_eq!((rest.receipt.enumerated, rest.receipt.replayed), (3, 1));
        let wide = vec![Some("a"); SIDE_LIMIT];
        let split = all(Mode::Inner, &wide[..64], &wide, SIDE_LIMIT, &[0, JOIN_SCRATCH_BYTES]);
        assert_eq!(split.len(), 64 * SIDE_LIMIT);
        assert_eq!(split[SIDE_LIMIT], Pair { left: 1, right: Some(0) });
    }

    #[test]
    fn positions_name_a_pair_still_to_emit() {
        let left = [Some("x")];
        assert!(page(Mode::Anti, &left, &left, Resume::default(), 1, 0).unwrap().pairs.is_empty());
        assert_eq!(page(Mode::Anti, &left, &[], Resume::default(), 1, 0).unwrap().pairs.len(), 1);
        assert!(page(Mode::Inner, &left, &[], Resume { left: 0, emitted: 1 }, 1, 0).is_err());
        assert!(page(Mode::Inner, &left, &left, Resume { left: 1, emitted: 0 }, 1, 0).is_err());
        assert!(page(Mode::Semi, &left, &left, Resume { left: 0, emitted: 1 }, 1, 0).is_err());
        assert!(page(Mode::Left, &left, &vec![None; SIDE_LIMIT + 1], Resume::default(), 1, 0).is_err());
        assert!(page(Mode::Left, &left, &left, Resume::default(), SIDE_LIMIT + 1, 0).is_err());
    }

    fn rows(values: &[(&str, Value)]) -> Vec<BTreeMap<String, Value>> {
        values.iter().map(|(name, value)| BTreeMap::from([(name.to_string(), value.clone())])).collect()
    }

    type Row = BTreeMap<String, Value>;

    /// One complete window, as the kernel folds a join that fits it.
    fn fold(mode: Mode, left: (&[Option<&str>], &[Row]), right: (&[Option<&str>], &[Row]), group: JoinedGroup<'_>, bytes: usize)
        -> rtdb_value::error::Result<(Vec<Group>, Receipt)> {
        let mut reduction = JoinReduction::new(mode, group, SIDE_LIMIT)?;
        let mut state = Workspace::default();
        let rows: Vec<&Row> = left.1.iter().collect();
        let Fold::Folded(receipt) = reduction.window((left.0, &rows), right, bytes, &mut state)? else { panic!("over bound") };
        Ok((reduction.finish(), receipt))
    }

    #[test]
    fn grouped_join_counts_pairs_and_skips_absent_partners() {
        let left_keys = [Some("c1"), Some("c2"), Some("c3"), None];
        let left = vec![
            BTreeMap::from([("region".to_string(), Value::Utf8("east".into()))]),
            BTreeMap::from([("region".to_string(), Value::Utf8("east".into()))]),
            BTreeMap::from([("region".to_string(), Value::Utf8("west".into()))]),
            BTreeMap::from([("region".to_string(), Value::Utf8("west".into()))]),
        ];
        let right_keys = [Some("c1"), Some("c1"), Some("c3"), Some("gone")];
        let right = rows(&[("spend", Value::Int64(4)), ("spend", Value::Int64(6)), ("spend", Value::Null), ("spend", Value::Int64(100))]);
        let by = [Column { side: Side::Left, name: "region".into() }];
        let measures = [JoinedMeasure::Count, JoinedMeasure::Sum(Column { side: Side::Right, name: "spend".into() })];
        let group = JoinedGroup { by: &by, measures: &measures };
        let east = Value::Utf8("east".into());
        let west = Value::Utf8("west".into());
        let (inner, receipt) = fold(Mode::Inner, (&left_keys, &left), (&right_keys, &right), group, 0).unwrap();
        assert_eq!((receipt.enumerated, receipt.replayed), (3, 0));
        assert_eq!(inner.iter().map(|group| (group.key.clone(), group.measures.clone())).collect::<Vec<_>>(), [
            (vec![east.clone()], vec![Value::Int64(2), Value::Int64(10)]),
            (vec![west.clone()], vec![Value::Int64(1), Value::Null]),
        ]);
        let (outer, _) = fold(Mode::Left, (&left_keys, &left), (&right_keys, &right), group, 65536).unwrap();
        assert_eq!(outer.iter().map(|group| group.measures.clone()).collect::<Vec<_>>(), [
            vec![Value::Int64(3), Value::Int64(10)],
            vec![Value::Int64(2), Value::Null],
        ]);
        assert!(JoinReduction::new(Mode::Semi, group, SIDE_LIMIT).is_err());
        let (anti, _) = fold(Mode::Anti, (&left_keys, &left), (&right_keys, &right),
            JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] }, 0).unwrap();
        assert_eq!(anti.iter().map(|group| (group.key.clone(), group.measures.clone())).collect::<Vec<_>>(), [
            (vec![east], vec![Value::Int64(1)]),
            (vec![west], vec![Value::Int64(1)]),
        ]);
    }

    #[test]
    fn grouped_join_refuses_float_sums_and_keeps_the_empty_group() {
        let keys = [Some("k")];
        let left = rows(&[("n", Value::Null)]);
        let right = rows(&[("x", Value::Float64(crate::model::F64(1.5)))]);
        let sum = [JoinedMeasure::Sum(Column { side: Side::Right, name: "x".into() })];
        assert!(fold(Mode::Inner, (&keys, &left), (&keys, &right), JoinedGroup { by: &[], measures: &sum }, 0).is_err());
        let none: [Option<&str>; 0] = [];
        let (empty, receipt) = fold(Mode::Inner, (&keys, &left), (&none, &[]), JoinedGroup { by: &[], measures: &[JoinedMeasure::Count] }, 0).unwrap();
        assert_eq!(receipt.enumerated, 0);
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].measures, [Value::Int64(0)]);
        // No input at all still answers the one empty-key group.
        let nothing = JoinReduction::new(Mode::Left, JoinedGroup { by: &[], measures: &[JoinedMeasure::Count] }, 1).unwrap();
        assert_eq!(nothing.finish()[0].measures, [Value::Int64(0)]);
    }

    /// Fold one key's whole run in pages of `size`, as the kernel reads it.
    fn fold_run(reduction: &mut JoinReduction, mode: Mode, left: &[&Row], run: &[Row], size: usize) {
        let size = if matches!(mode, Mode::Semi | Mode::Anti) { 1 } else { size };
        let mut before = 0;
        loop {
            let chunk = &run[before..(before + size).min(run.len())];
            let ended = before + chunk.len() == run.len() || matches!(mode, Mode::Semi | Mode::Anti);
            assert!(matches!(reduction.run(left, chunk, before, ended, &mut Workspace::default()).unwrap(), Fold::Folded(_)));
            before += chunk.len();
            if ended { return }
        }
    }

    /// A hot key whose run spans several right pages, and a left side split
    /// over windows, fold to the same groups however the input is cut.
    #[test]
    fn runs_and_windows_reduce_to_the_complete_fold() {
        let by = [Column { side: Side::Left, name: "region".into() }];
        let right_sum = [JoinedMeasure::Count, JoinedMeasure::Sum(Column { side: Side::Right, name: "cents".into() }),
            JoinedMeasure::Min(Column { side: Side::Right, name: "cents".into() })];
        let left_only = [JoinedMeasure::Count, JoinedMeasure::Max(Column { side: Side::Left, name: "region".into() })];
        let region = |name: &str| BTreeMap::from([("region".to_string(), Value::Utf8(name.into()))]);
        // Three left rows probe the hot key, one probes an absent key and one is null.
        let left_keys = [Some("hot"), Some("absent"), Some("hot"), None, Some("hot")];
        let left = vec![region("east"), region("west"), region("west"), region("east"), region("east")];
        let width = SIDE_LIMIT + 1;
        // Alternating extremes: the running sum leaves Int64 and comes back.
        let right: Vec<Row> = (0..width).map(|at| BTreeMap::from([("cents".to_string(),
            Value::Int64(if at % 2 == 0 { i64::MAX } else { -i64::MAX }))])).collect();
        for (mode, measures) in [(Mode::Inner, &right_sum[..]), (Mode::Left, &right_sum[..]),
            (Mode::Semi, &left_only[..]), (Mode::Anti, &left_only[..])] {
            let group = JoinedGroup { by: &by, measures };
            // One slot at a time, each run in pages of the full window.
            let mut slots = JoinReduction::new(mode, group, SIDE_LIMIT).unwrap();
            for (slot, key) in left_keys.iter().enumerate() {
                match key {
                    Some("hot") => fold_run(&mut slots, mode, &[&left[slot]], &right, SIDE_LIMIT),
                    Some(_) => fold_run(&mut slots, mode, &[&left[slot]], &[], SIDE_LIMIT),
                    None => assert!(matches!(slots.window((&[*key], &[&left[slot]]), (&[], &[]), 0, &mut Workspace::default()).unwrap(), Fold::Folded(_))),
                }
            }
            // Settled slots as one window, every hot row against pages of 7.
            let mut streamed = JoinReduction::new(mode, group, SIDE_LIMIT).unwrap();
            let settled_keys = [left_keys[1], left_keys[3]];
            let settled_rows = [&left[1], &left[3]];
            assert!(matches!(streamed.window((&settled_keys, &settled_rows), (&[], &[]), 0, &mut Workspace::default()).unwrap(), Fold::Folded(_)));
            let hot: Vec<&Row> = [0, 2, 4].iter().map(|&slot| &left[slot]).collect();
            fold_run(&mut streamed, mode, &hot, &right, 7);
            let streamed = streamed.finish();
            assert_eq!(slots.finish(), streamed);
            let measures = |at: usize| streamed[at].measures.clone();
            let east_west = (measures(0), measures(1));
            let max = Value::Int64(i64::MAX);
            let min = Value::Int64(-i64::MAX);
            match mode {
                // East: 2 hot rows x 1025 partners, each netting one maximum.
                // Twice i64::MAX is unrepresentable: null, never wrapped.
                Mode::Inner => assert_eq!(east_west, (vec![Value::Int64(2 * width as i64), Value::Null, min.clone()],
                    vec![Value::Int64(width as i64), max, min])),
                // Left adds east's null key and west's absent probe, unmatched.
                Mode::Left => assert_eq!((east_west.0[0].clone(), east_west.1[0].clone()),
                    (Value::Int64(2 * width as i64 + 1), Value::Int64(width as i64 + 1))),
                Mode::Semi => assert_eq!((east_west.0[0].clone(), east_west.1[0].clone()), (Value::Int64(2), Value::Int64(1))),
                Mode::Anti => assert_eq!((east_west.0[0].clone(), east_west.1[0].clone()), (Value::Int64(1), Value::Int64(1))),
            }
        }
    }

    #[test]
    fn a_new_group_past_the_bound_refuses_the_reduction() {
        let by = [Column { side: Side::Right, name: "id".into() }];
        let group = JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] };
        let mut reduction = JoinReduction::new(Mode::Inner, group, 2).unwrap();
        let state = &mut Workspace::default();
        let left = rows(&[("x", Value::Null)]);
        let partners = rows(&[("id", Value::Int64(1)), ("id", Value::Int64(2)), ("id", Value::Int64(1))]);
        assert_eq!(reduction.run(&[&left[0]], &partners, 0, false, state).unwrap(), Fold::Folded(3));
        let held = state.charged();
        assert_eq!(reduction.run(&[&left[0]], &rows(&[("id", Value::Int64(3))]), 3, true, state).unwrap(), Fold::OverBound);
        assert_eq!(state.charged(), held);
        assert_eq!(reduction.groups(), 2);
        assert!(JoinReduction::new(Mode::Inner, group, 0).is_err());
        let mut semi = JoinReduction::new(Mode::Semi, JoinedGroup { by: &[], measures: &[JoinedMeasure::Count] }, 1).unwrap();
        assert!(semi.run(&[&left[0]], &partners, 0, false, state).is_err());
    }

    /// A condition after a left join drops pairs. The same condition on the right read only removes partners.
    #[test]
    fn a_tuple_predicate_runs_after_matching() {
        let by = [Column { side: Side::Left, name: "id".into() }];
        let group = JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] };
        let test = |op, value| TuplePredicate::Compare {
            left: Column { side: Side::Right, name: "x".into() }, op, right: Operand::Value(value),
        };
        let absent = || TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::IsNull, args: vec![ScalarExpr::Column(Column { side: Side::Right, name: "x".into() })],
        });
        let left = rows(&[("id", Value::Int64(1)), ("id", Value::Int64(2)), ("id", Value::Int64(3))]);
        let left: Vec<&Row> = left.iter().collect();
        let left_keys = [Some("a"), Some("b"), None];
        let right = rows(&[("x", Value::Int64(7)), ("x", Value::Int64(9))]);
        let right_keys = [Some("a"), Some("a")];
        let kept = |predicate: TuplePredicate<Column>| {
            let state = &mut Workspace::default();
            let mut reduction = JoinReduction::new(Mode::Left, group, 8).unwrap().matching(predicate).unwrap();
            let Fold::Folded(receipt) = reduction.window((&left_keys, &left), (&right_keys, &right), 0, state).unwrap() else { panic!() };
            assert_eq!(receipt.enumerated, 4);
            reduction.finish().into_iter().map(|group| (group.key[0].clone(), group.measures[0].clone())).collect::<Vec<_>>()
        };
        let counted = |id, pairs| (Value::Int64(id), Value::Int64(pairs));
        assert_eq!(kept(absent()), [counted(2, 1), counted(3, 1)]);
        assert_eq!(kept(TuplePredicate::Not(Box::new(absent()))), [counted(1, 2)]);
        assert_eq!(kept(test(Compare::Eq, Value::Null)), []);
        assert_eq!(kept(test(Compare::Lt, Value::Int64(9))), [counted(1, 1)]);
        assert_eq!(kept(test(Compare::Gt, Value::Int64(7))), [counted(1, 1)]);
        assert_eq!(kept(TuplePredicate::All(vec![])), [counted(1, 2), counted(2, 1), counted(3, 1)]);
        // A run read by itself tests its one unmatched pair the same way, once it ended empty.
        for (predicate, groups) in [(absent(), 1), (test(Compare::Ne, Value::Int64(7)), 0)] {
            let state = &mut Workspace::default();
            let mut reduction = JoinReduction::new(Mode::Left, group, 8).unwrap().matching(predicate).unwrap();
            assert_eq!(reduction.run(&left[..1], &[], 0, false, state).unwrap(), Fold::Folded(0));
            assert_eq!(reduction.run(&left[..1], &[], 0, true, state).unwrap(), Fold::Folded(1));
            assert_eq!(reduction.groups(), groups);
        }
        let semi = JoinReduction::new(Mode::Semi, group, 8).unwrap();
        assert!(semi.matching(absent()).is_err());
    }

    /// A dropped pair admits no group, so it neither fills the bound nor charges state.
    #[test]
    fn a_dropped_pair_holds_nothing() {
        let by = [Column { side: Side::Right, name: "id".into() }];
        let group = JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] };
        let predicate = TuplePredicate::Compare { left: by[0].clone(), op: Compare::Eq, right: Operand::Value(Value::Int64(5)) };
        let mut reduction = JoinReduction::new(Mode::Inner, group, 1).unwrap().matching(predicate).unwrap();
        let partners = rows(&[("id", Value::Int64(1)), ("id", Value::Int64(2))]);
        let state = &mut Workspace::default();
        assert_eq!(reduction.run(&[&Row::new()], &partners, 0, true, state).unwrap(), Fold::Folded(2));
        assert_eq!((reduction.groups(), state.charged()), (0, 0));
    }

    /// One partner per group, each key `width` bytes wide, from eight on. A format width ends at 65,535.
    fn keyed(groups: usize, width: usize) -> Vec<Row> {
        (0..groups).map(|at| BTreeMap::from([("id".to_string(), Value::Utf8(format!("{at:08}{}", "x".repeat(width - 8))))])).collect()
    }

    #[test]
    fn small_groups_past_1024_fold_and_huge_keys_refuse_on_bytes_not_count() {
        let by = [Column { side: Side::Right, name: "id".into() }];
        let group = JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] };
        let left = BTreeMap::new();
        let exhausted = Kind::Busy(BusyKind::ResourceExhausted);
        // 1,024 and 1,025 groups differ by one group's bytes and by nothing else.
        let small = keyed(SIDE_LIMIT + 1, 8);
        let held = |groups: usize| {
            let mut state = Workspace::default();
            let mut reduction = JoinReduction::new(Mode::Inner, group, 8191).unwrap();
            for (page, chunk) in small[..groups].chunks(SIDE_LIMIT).enumerate() {
                assert!(matches!(reduction.run(&[&left], chunk, page * SIDE_LIMIT, false, &mut state).unwrap(), Fold::Folded(_)));
            }
            assert_eq!(reduction.finish().len(), groups);
            state.charged()
        };
        assert_eq!(held(1025) - held(1024), held(1));

        // As many rows with 1 MiB keys refuse long before the count bound.
        let huge = keyed(80, 1 << 20);
        let mut state = Workspace::default();
        let mut reduction = JoinReduction::new(Mode::Inner, group, 8191).unwrap();
        let refused = reduction.run(&[&left], &huge, 0, true, &mut state).unwrap_err();
        assert!(refused.is(&exhausted));
        assert!(reduction.groups() < 64);
        assert!(state.peak() <= OPERATOR_STATE_BYTES);
        // The same groups fit a larger account.
        let mut state = Workspace::new(256 << 20);
        let mut reduction = JoinReduction::new(Mode::Inner, group, 8191).unwrap();
        assert_eq!(reduction.run(&[&left], &huge, 0, true, &mut state).unwrap(), Fold::Folded(80));
    }

    #[test]
    fn pairs_of_held_groups_keep_no_state_and_scratch_is_returned() {
        let by = [Column { side: Side::Left, name: "region".into() }];
        let group = JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] };
        let left = rows(&[("region", Value::Utf8("east".into()))]);
        let left: Vec<&Row> = left.iter().collect();
        let right = keyed(SIDE_LIMIT, 8);
        let keys = vec![Some("hot"); SIDE_LIMIT];
        for bytes in [0, JOIN_SCRATCH_BYTES] {
            let mut state = Workspace::default();
            let mut reduction = JoinReduction::new(Mode::Inner, group, 1).unwrap();
            reduction.window((&[Some("hot")], &left), (&keys, &right), bytes, &mut state).unwrap();
            let held = state.charged();
            assert!(state.peak() > held);
            for _ in 0..3 {
                reduction.window((&[Some("hot")], &left), (&keys, &right), bytes, &mut state).unwrap();
                assert_eq!(state.charged(), held);
            }
        }
    }

    #[test]
    fn two_operators_of_one_request_share_one_account() {
        let by = [Column { side: Side::Right, name: "id".into() }];
        let group = JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] };
        let (left, partners) = (BTreeMap::new(), keyed(4, 64 << 10));
        let mut state = Workspace::new(400 << 10);
        let mut first = JoinReduction::new(Mode::Inner, group, 64).unwrap();
        let mut second = JoinReduction::new(Mode::Inner, group, 64).unwrap();
        assert_eq!(first.run(&[&left], &partners, 0, true, &mut state).unwrap(), Fold::Folded(4));
        assert!(second.run(&[&left], &partners, 0, true, &mut state).is_err());
    }

    #[test]
    fn composite_keys_separate_boundary_strings_and_honor_standard_vs_exact_nulls() {
        use super::{JoinKey, KeyEquality, key_of};
        let ab_c = JoinKey::new(vec![Value::Utf8("ab".into()), Value::Utf8("c".into())]).unwrap();
        let a_bc = JoinKey::new(vec![Value::Utf8("a".into()), Value::Utf8("bc".into())]).unwrap();
        assert_ne!(ab_c, a_bc);

        let mixed = || vec![Value::Int64(1), Value::Null];
        let empty_str = || vec![Value::Int64(1), Value::Utf8(String::new())];
        // Standard equality: any null component produces None and never matches.
        let std_left = [key_of(mixed(), KeyEquality::Standard).unwrap(), key_of(empty_str(), KeyEquality::Standard).unwrap()];
        let std_right = [key_of(mixed(), KeyEquality::Standard).unwrap(), key_of(mixed(), KeyEquality::Standard).unwrap()];
        let std_page = page(Mode::Inner, &std_left, &std_right, Resume::default(), 16, JOIN_SCRATCH_BYTES).unwrap();
        assert!(std_page.pairs.is_empty());

        // Exact null-safe equality: (1, null) matches (1, null) with M * N multiplicity and never equals (1, "").
        let exact_left = [
            key_of(mixed(), KeyEquality::Exact).unwrap(),
            key_of(mixed(), KeyEquality::Exact).unwrap(),
            key_of(empty_str(), KeyEquality::Exact).unwrap(),
        ];
        let exact_right = [
            key_of(mixed(), KeyEquality::Exact).unwrap(),
            key_of(mixed(), KeyEquality::Exact).unwrap(),
            key_of(mixed(), KeyEquality::Exact).unwrap(),
        ];
        let exact_page = page(Mode::Inner, &exact_left, &exact_right, Resume::default(), 16, JOIN_SCRATCH_BYTES).unwrap();
        assert_eq!(exact_page.pairs.len(), 6);
        assert!(exact_page.pairs.iter().all(|pair| pair.left < 2));
    }

    #[test]
    fn a_key_type_without_an_order_is_refused_before_any_row_is_read() {
        use super::{KeyEquality, MaterializedRight};
        use crate::{model::ColumnType, query::tuple_expr::{ScalarExpr, ScalarOp}};

        let types = |name: &str| (name == "tags").then(|| ColumnType::List(Box::new(ColumnType::Utf8)));
        let tags = || ScalarExpr::Column("tags".to_string());
        let either = ScalarExpr::Apply { op: ScalarOp::Coalesce, args: vec![ScalarExpr::Column("name".into()), tags()] };
        for key in [tags(), either] {
            let budget = &mut Workspace::default();
            let refused = MaterializedRight::new(vec![], &[key], &types, KeyEquality::Standard, 1, budget).unwrap_err();
            assert_eq!(refused.code(), INVALID_PREDICATE);
            assert!(refused.to_string().contains("tags"), "{refused}");
        }
        let known = ScalarExpr::Apply { op: ScalarOp::IsNull, args: vec![tags()] };
        MaterializedRight::new(vec![], &[known], &types, KeyEquality::Standard, 1, &mut Workspace::default()).unwrap();
        // A type that nobody knows is told by the value, live and fresh by one rule.
        let row = BTreeMap::from([("list".to_string(), Value::List(vec![]))]);
        let key = ScalarExpr::Column("list".to_string());
        assert!(MaterializedRight::new(vec![row], &[key], &types, KeyEquality::Exact, 1, &mut Workspace::default()).is_err());
    }

    #[test]
    fn computed_measures_and_materialized_right_charge_and_release_workspace() {
        use super::{ComputedMeasure, KeyEquality, MaterializedRight, key_of};
        use crate::query::tuple_expr::{ScalarExpr, ScalarOp};

        let left_rows: Vec<Row> = vec![
            BTreeMap::from([("a".into(), Value::Int64(1)), ("b".into(), Value::Null), ("qty".into(), Value::Int64(2))]),
            BTreeMap::from([("a".into(), Value::Int64(2)), ("b".into(), Value::Int64(5)), ("qty".into(), Value::Int64(3))]),
        ];
        let right_rows: Vec<Row> = vec![
            BTreeMap::from([("x".into(), Value::Int64(1)), ("y".into(), Value::Null), ("price".into(), Value::Int64(10))]),
            BTreeMap::from([("x".into(), Value::Int64(1)), ("y".into(), Value::Null), ("price".into(), Value::Int64(20))]),
        ];
        let budget = &mut Workspace::default();
        let right = MaterializedRight::new(
            right_rows,
            &[ScalarExpr::Column("x".into()), ScalarExpr::Column("y".into())],
            &|_| None,
            KeyEquality::Exact,
            64,
            budget,
        )
        .unwrap();
        let held = budget.charged();
        assert!(held > 0);
        // Compute net = qty * coalesce(price, 0) per left key a.
        let by = vec![ScalarExpr::Column(Column { side: Side::Left, name: "a".into() })];
        let price = ScalarExpr::Apply {
            op: ScalarOp::Coalesce,
            args: vec![ScalarExpr::Column(Column { side: Side::Right, name: "price".into() }), ScalarExpr::Literal(Value::Int64(0))],
        };
        let net = ScalarExpr::Apply {
            op: ScalarOp::Multiply,
            args: vec![ScalarExpr::Column(Column { side: Side::Left, name: "qty".into() }), price],
        };
        let measures = vec![ComputedMeasure::Count, ComputedMeasure::Sum(net)];
        let mut reduction = JoinReduction::new_expr(Mode::Left, by, measures, 16).unwrap();
        let left_keys = vec![
            key_of(vec![Value::Int64(1), Value::Null], KeyEquality::Exact).unwrap(),
            key_of(vec![Value::Int64(2), Value::Int64(5)], KeyEquality::Exact).unwrap(),
        ];
        let left_refs: Vec<&Row> = left_rows.iter().collect();
        assert_eq!(right.fold_into(&mut reduction, &left_keys, &left_refs, budget).unwrap(), Fold::Folded(3));
        let finished = reduction.finish();
        assert_eq!(finished, vec![
            Group { key: vec![Value::Int64(1)], measures: vec![Value::Int64(2), Value::Int64(60)] },
            Group { key: vec![Value::Int64(2)], measures: vec![Value::Int64(1), Value::Int64(0)] },
        ]);
        right.release(budget);
        assert!(budget.charged() < held);
    }

    #[test]
    fn count_distinct_counts_canonical_values_and_releases_its_budget() {
        use super::ComputedMeasure;
        use crate::{model::F64, query::tuple_expr::ScalarExpr};

        let left_rows: Vec<Row> = vec![
            BTreeMap::from([
                ("g".into(), Value::Utf8("a".into())),
                ("dec".into(), Value::Decimal { scale: 1, unscaled: 125 }), // 12.5
                ("flt".into(), Value::Float64(F64(-0.0))),
                ("tag".into(), Value::Utf8("x".into())),
            ]),
            BTreeMap::from([
                ("g".into(), Value::Utf8("a".into())),
                ("dec".into(), Value::Decimal { scale: 2, unscaled: 1250 }), // 12.50 == 12.5
                ("flt".into(), Value::Float64(F64(0.0))), // Another value than -0.0
                ("tag".into(), Value::Null),
            ]),
            BTreeMap::from([
                ("g".into(), Value::Utf8("a".into())),
                ("dec".into(), Value::Null),
                ("flt".into(), Value::Float64(F64(f64::NAN))),
                ("tag".into(), Value::Utf8("x".into())),
            ]),
            BTreeMap::from([
                ("g".into(), Value::Utf8("b".into())),
                ("dec".into(), Value::Null),
                ("flt".into(), Value::Null),
                ("tag".into(), Value::Null),
            ]),
        ];
        let budget = &mut Workspace::default();
        let by = vec![ScalarExpr::Column(Column { side: Side::Left, name: "g".into() })];
        let measures = vec![
            ComputedMeasure::Count,
            ComputedMeasure::CountNonNull(ScalarExpr::Column(Column { side: Side::Left, name: "tag".into() })),
            ComputedMeasure::CountDistinct(ScalarExpr::Column(Column { side: Side::Left, name: "dec".into() })),
            ComputedMeasure::CountDistinct(ScalarExpr::Column(Column { side: Side::Left, name: "flt".into() })),
            ComputedMeasure::CountDistinct(ScalarExpr::Column(Column { side: Side::Left, name: "tag".into() })),
        ];
        let mut reduction = JoinReduction::new_expr(Mode::Left, by, measures, 16).unwrap();
        let refs: Vec<&Row> = left_rows.iter().collect();
        assert_eq!(reduction.run(&refs, &[], 0, true, budget).unwrap(), Fold::Folded(4));
        let charged_with_sets = budget.charged();
        let groups = reduction.finish_releasing(budget);
        assert!(budget.charged() < charged_with_sets);
        assert_eq!(groups, vec![
            Group {
                key: vec![Value::Utf8("a".into())],
                measures: vec![Value::Int64(3), Value::Int64(2), Value::Int64(1), Value::Int64(3), Value::Int64(1)],
            },
            Group {
                key: vec![Value::Utf8("b".into())],
                measures: vec![Value::Int64(1), Value::Int64(0), Value::Int64(0), Value::Int64(0), Value::Int64(0)],
            },
        ]);

        // Global empty group returns 0 for Count, CountNonNull, and CountDistinct.
        let empty_global = JoinReduction::new_expr(
            Mode::Left,
            vec![],
            vec![
                ComputedMeasure::Count,
                ComputedMeasure::CountNonNull(ScalarExpr::Column(Column { side: Side::Left, name: "tag".into() })),
                ComputedMeasure::CountDistinct(ScalarExpr::Column(Column { side: Side::Left, name: "tag".into() })),
            ],
            16,
        )
        .unwrap();
        assert_eq!(
            empty_global.finish_releasing(budget),
            vec![Group { key: vec![], measures: vec![Value::Int64(0), Value::Int64(0), Value::Int64(0)] }]
        );

        // Tight workspace refuses wide distinct values before inserting.
        let wide: Vec<Row> = (0..16)
            .map(|i| BTreeMap::from([("s".into(), Value::Utf8(format!("{i:04}{}", "d".repeat(4096))))]))
            .collect();
        let wide_refs: Vec<&Row> = wide.iter().collect();
        let mut tight = Workspace::new(8192);
        let mut bounded = JoinReduction::new_expr(
            Mode::Left,
            vec![],
            vec![ComputedMeasure::CountDistinct(ScalarExpr::Column(Column { side: Side::Left, name: "s".into() }))],
            4,
        )
        .unwrap();
        let err = bounded.run(&wide_refs, &[], 0, true, &mut tight).unwrap_err();
        assert!(err.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        bounded.release(&mut tight);
        assert_eq!(tight.charged(), 0);
    }

    #[test]
    fn on_predicate_decides_left_semi_anti_and_unkeyed_theta_joins() {
        use super::{ComputedMeasure, MaterializedRight};
        use crate::query::tuple_expr::{ScalarExpr, ScalarOp};

        let left_rows: Vec<Row> = vec![
            BTreeMap::from([("id".into(), Value::Int64(1)), ("k".into(), Value::Int64(10)), ("amt".into(), Value::Int64(50))]),
            BTreeMap::from([("id".into(), Value::Int64(2)), ("k".into(), Value::Int64(10)), ("amt".into(), Value::Int64(5))]),
        ];
        let right_rows: Vec<Row> = vec![
            BTreeMap::from([("k".into(), Value::Int64(10)), ("lim".into(), Value::Int64(20)), ("r".into(), Value::Int64(100))]),
            BTreeMap::from([("k".into(), Value::Int64(10)), ("lim".into(), Value::Int64(40)), ("r".into(), Value::Int64(200))]),
        ];
        // on_predicate: left.amt > right.lim
        let on_pred = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Column(Column { side: Side::Left, name: "amt".into() }),
                ScalarExpr::Column(Column { side: Side::Right, name: "lim".into() }),
            ],
        });
        let left_refs: Vec<&Row> = left_rows.iter().collect();
        let keys = [Some(10_i64), Some(10_i64)];
        let budget = &mut Workspace::default();

        // Mode::Left: id=1 matches both right rows (sum r = 300); id=2 fails on_predicate on both -> emits unmatched (r = null, count = 1).
        let mut left_red = JoinReduction::new_expr(
            Mode::Left,
            vec![ScalarExpr::Column(Column { side: Side::Left, name: "id".into() })],
            vec![ComputedMeasure::Count, ComputedMeasure::Sum(ScalarExpr::Column(Column { side: Side::Right, name: "r".into() }))],
            16,
        )
        .unwrap()
        .on_predicate(on_pred.clone())
        .unwrap();
        assert!(matches!(
            left_red.window((&keys, &left_refs), (&keys, &right_rows), JOIN_SCRATCH_BYTES, budget).unwrap(),
            Fold::Folded(_)
        ));
        assert_eq!(left_red.finish_releasing(budget), vec![
            Group { key: vec![Value::Int64(1)], measures: vec![Value::Int64(2), Value::Int64(300)] },
            Group { key: vec![Value::Int64(2)], measures: vec![Value::Int64(1), Value::Null] },
        ]);

        // Mode::Semi via multi-page run_matched: id=1 matches on page 1 (emits once); id=2 never matches (omitted).
        let mut semi_red = JoinReduction::new_expr(
            Mode::Semi,
            vec![ScalarExpr::Column(Column { side: Side::Left, name: "id".into() })],
            vec![ComputedMeasure::Count],
            16,
        )
        .unwrap()
        .on_predicate(on_pred.clone())
        .unwrap();
        let mut matched = [false, false];
        semi_red.run_matched(&left_refs, &right_rows[..1], &mut matched, false, budget).unwrap();
        semi_red.run_matched(&left_refs, &right_rows[1..], &mut matched, true, budget).unwrap();
        assert_eq!(semi_red.finish_releasing(budget), vec![
            Group { key: vec![Value::Int64(1)], measures: vec![Value::Int64(1)] },
        ]);

        // An ON that fails for one partner fails the query, before a match or behind it, by each way to read.
        let sum = |fields: [&str; 2]| ScalarExpr::Apply {
            op: ScalarOp::Add,
            args: vec![
                ScalarExpr::Column(Column { side: Side::Left, name: fields[0].into() }),
                ScalarExpr::Column(Column { side: Side::Right, name: fields[1].into() }),
            ],
        };
        let failing: TuplePredicate<Column> = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt, args: vec![sum(["n", "m"]), ScalarExpr::Literal(Value::Int64(0))],
        });
        let one = BTreeMap::from([("n".to_string(), Value::Int64(1))]);
        let partner = |m| BTreeMap::from([("m".to_string(), Value::Int64(m))]);
        for mode in [Mode::Inner, Mode::Left, Mode::Semi, Mode::Anti] {
            for (partners, fails) in [
                (vec![partner(1), partner(i64::MAX)], true),
                (vec![partner(i64::MAX), partner(1)], true),
                (vec![partner(1), partner(2)], false),
            ] {
                let budget = &mut Workspace::default();
                let reduction = || JoinReduction::new_expr(mode, vec![], vec![ComputedMeasure::Count], 16).unwrap()
                    .on_predicate(failing.clone()).unwrap();
                let keys = [Some(1)];
                let run = reduction().run_matched(&[&one], &partners, &mut [false], true, budget);
                assert_eq!(run.is_err(), fails, "{mode:?}");
                let window = reduction().window((&keys, &[&one]), (&[Some(1), Some(1)], &partners), 1 << 20, budget);
                assert_eq!(window.is_err(), fails, "{mode:?}");
                let right = MaterializedRight::new_unkeyed(partners.clone(), 64, budget).unwrap();
                let mut folded = reduction();
                assert_eq!(right.fold_into(&mut folded, &[], &[&one], budget).is_err(), fails, "{mode:?}");
                if !fails {
                    let rows = match mode { Mode::Inner | Mode::Left => 2, Mode::Semi => 1, Mode::Anti => 0 };
                    let groups = folded.finish_releasing(budget);
                    let counted = groups.first().map_or(0, |group| match group.measures[..] { [Value::Int64(n)] => n, _ => -1 });
                    assert_eq!(counted, rows, "{mode:?}");
                }
                let page = right.page_pairs_filtered(mode, &[], std::slice::from_ref(&one), Some(&failing), Resume::default(), 8);
                assert_eq!(page.is_err(), fails, "{mode:?}");
            }
        }

        // Mode::Anti via unkeyed MaterializedRight (pure theta join): only id=2 survives.
        let unkeyed = MaterializedRight::new_unkeyed(right_rows.clone(), 64, budget).unwrap();
        assert!(unkeyed.is_unkeyed());
        let mut anti_red = JoinReduction::new_expr(
            Mode::Anti,
            vec![ScalarExpr::Column(Column { side: Side::Left, name: "id".into() })],
            vec![ComputedMeasure::Count],
            16,
        )
        .unwrap()
        .on_predicate(on_pred.clone())
        .unwrap();
        unkeyed.fold_into(&mut anti_red, &[], &left_refs, budget).unwrap();
        assert_eq!(anti_red.finish_releasing(budget), vec![
            Group { key: vec![Value::Int64(2)], measures: vec![Value::Int64(1)] },
        ]);

        // Paged non-last unkeyed pairing with on_predicate across page boundaries.
        let p1 = unkeyed.page_pairs_filtered(Mode::Left, &[], &left_rows, Some(&on_pred), Resume::default(), 2).unwrap();
        assert_eq!(p1.pairs, vec![Pair { left: 0, right: Some(0) }, Pair { left: 0, right: Some(1) }]);
        let p2 = unkeyed.page_pairs_filtered(Mode::Left, &[], &left_rows, Some(&on_pred), p1.resume.unwrap(), 2).unwrap();
        assert_eq!(p2.pairs, vec![Pair { left: 1, right: None }]);
        assert_eq!(p2.resume, None);
        unkeyed.release(budget);
    }

    #[test]
    fn fold_pair_evaluates_matching_then_group_keys_then_measures_and_propagates_empty_membership_errors() {
        use super::ComputedMeasure;
        use crate::errors::SCALAR_OVERFLOW;
        use crate::query::tuple_expr::{CheckedDecimalCast, ScalarExpr, ScalarOp};

        let left_rows: Vec<Row> = vec![
            BTreeMap::from([
                ("keep".into(), Value::Bool(false)),
                ("x".into(), Value::Int64(i64::MAX)),
                ("d".into(), Value::Decimal { scale: 2, unscaled: 5 }),
            ]),
            BTreeMap::from([
                ("keep".into(), Value::Bool(true)),
                ("x".into(), Value::Int64(i64::MAX)),
                ("d".into(), Value::Decimal { scale: 2, unscaled: 5 }),
            ]),
        ];
        let budget = &mut Workspace::default();
        let overflow_key = ScalarExpr::Apply {
            op: ScalarOp::Add,
            args: vec![
                ScalarExpr::Column(Column { side: Side::Left, name: "x".into() }),
                ScalarExpr::Literal(Value::Int64(1)),
            ],
        };
        let inexact_measure = ScalarExpr::CastDecimal {
            value: Box::new(ScalarExpr::Column(Column { side: Side::Left, name: "d".into() })),
            target: CheckedDecimalCast { precision: 4, scale: 1 },
        };
        let keep_pred = TuplePredicate::Expr(ScalarExpr::Column(Column { side: Side::Left, name: "keep".into() }));

        // Row 0 is filtered out by `matching`, so neither overflow key nor inexact measure fires.
        let mut filtered = JoinReduction::new_expr(
            Mode::Left,
            vec![overflow_key.clone()],
            vec![ComputedMeasure::DecimalSum { expr: inexact_measure.clone(), scale: 1 }],
            16,
        )
        .unwrap()
        .matching(keep_pred.clone())
        .unwrap();
        let row0: Vec<&Row> = vec![&left_rows[0]];
        assert_eq!(filtered.run(&row0, &[], 0, true, budget).unwrap(), Fold::Folded(1));
        assert!(filtered.finish_releasing(budget).is_empty());

        // Row 1 passes `matching`: group key (`SCALAR_OVERFLOW`) must fire BEFORE measure (`SCALAR_INEXACT`).
        let mut ordered_err = JoinReduction::new_expr(
            Mode::Left,
            vec![overflow_key.clone()],
            vec![ComputedMeasure::DecimalSum { expr: inexact_measure, scale: 1 }],
            16,
        )
        .unwrap()
        .matching(keep_pred)
        .unwrap();
        let row1: Vec<&Row> = vec![&left_rows[1]];
        let err = ordered_err.run(&row1, &[], 0, true, budget).unwrap_err();
        assert_eq!(err.code, SCALAR_OVERFLOW);
        ordered_err.release(budget);

        // Empty membership in `matching` still evaluates its tested expression and surfaces `SCALAR_OVERFLOW`.
        let empty_in_matching = TuplePredicate::Expr(ScalarExpr::Membership {
            value: Box::new(overflow_key),
            members: vec![],
        });
        let mut empty_in_red = JoinReduction::new_expr(Mode::Left, vec![], vec![ComputedMeasure::Count], 16)
            .unwrap()
            .matching(empty_in_matching)
            .unwrap();
        let err = empty_in_red.run(&row1, &[], 0, true, budget).unwrap_err();
        assert_eq!(err.code, SCALAR_OVERFLOW);
        empty_in_red.release(budget);
    }

    #[test]
    fn decimal_sum_partial_cancellation_is_order_independent_and_cross_scale_group_keys_merge() {
        let max_dec = 10_i128.pow(38) - 1;
        let permutations = [
            [max_dec, 100, -100],
            [100, max_dec, -100],
            [-100, max_dec, 100],
        ];
        for perm in permutations {
            let rows: Vec<Row> = perm
                .iter()
                .enumerate()
                .map(|(i, &unscaled)| {
                    // Alternating scale 1 (12.5) and scale 2 (12.50) group keys must fold into ONE group.
                    let key = if i % 2 == 0 {
                        Value::Decimal { scale: 1, unscaled: 125 }
                    } else {
                        Value::Decimal { scale: 2, unscaled: 1250 }
                    };
                    BTreeMap::from([
                        ("k".into(), key),
                        ("amt".into(), Value::Decimal { scale: 2, unscaled }),
                    ])
                })
                .collect();
            let refs: Vec<&Row> = rows.iter().collect();
            let budget = &mut Workspace::default();
            let mut red = JoinReduction::new_expr(
                Mode::Left,
                vec![ScalarExpr::Column(Column { side: Side::Left, name: "k".into() })],
                vec![ComputedMeasure::DecimalSum {
                    expr: ScalarExpr::Column(Column { side: Side::Left, name: "amt".into() }),
                    scale: 2,
                }],
                8,
            )
            .unwrap();
            red.run(&refs, &[], 0, true, budget).unwrap();
            let groups = red.finish_releasing(budget);
            assert_eq!(groups.len(), 1);
            assert_eq!(groups[0].measures, vec![Value::Decimal { scale: 2, unscaled: max_dec }]);
        }

        // omit_empty_global omits empty zero row when no pairs fold, and emits once a pair folds.
        let budget = &mut Workspace::default();
        let empty_red = JoinReduction::new_expr(Mode::Left, vec![], vec![ComputedMeasure::Count], 8)
            .unwrap()
            .omit_empty_global();
        assert!(empty_red.finish_releasing(budget).is_empty());
    }
}
