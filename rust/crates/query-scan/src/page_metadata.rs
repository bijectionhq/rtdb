//! Page metadata tests for a scan's comparisons between a column and a constant, after the reference's metadata selector,
//! together with scope-label and erasure-unit pruning tests over leaf statistics and `RTDBDIR3` zone maps.
//! A test that returns false proves that no row of the page satisfies the scan predicates or visibility scope.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_metadata_step;

use std::{borrow::Cow, convert::Infallible, future::Future, ops::Bound};
use rtdb_columnar::may_have_date64;

use rtdb_format::{
    bloom::{BLOOM_K, BloomFilter}, held::Held,
    metadata::{ColumnStatistics, LeafStatistics, byte_bound_prefix, byte_bounds_admit, byte_bounds_contain, byte_bounds_meet},
    trie::TemporalSummary, zone_map::PageZoneMap,
};
use rtdb_schema_vocab::SystemColumn;
use rtdb_plan::{BinaryOp, Expr, Field, Scan, UnaryOp};
use rtdb_storage_encoding::{id::StatsSeed, index_key::prefix_range, time::EventHeader, key_id::KeyId};
use {
    rtdb_value::{
        error::Result,
        timestamp::Timestamp,
    },
    rtdb_scalar::truth::Relation,
    rtdb_storage_encoding::{
        flat_truth::mirrored,
        logical::{LogicalType, ScalarType},
        value::Value,
        zone::{FixedOffset, ZoneId},
    },
};

use self::page_metadata_step::{Clock, Side, Times};
use crate::{RowVisibility, page_skip::{Seen, SkipTest, all, any, holds_every_row, may_match}};

#[cfg(test)]
pub(crate) const TENANT: &str = "tenant";
pub(crate) const COL_UNITS: &str = rtdb_storage_encoding::key_id::UNITS;

/// How far, in seconds, a session zone can move a date or local timestamp from a zoned one: it becomes an instant at one
/// of the zone's offsets, and each offset is at most eighteen hours.
const ZONE_SLACK: f64 = 36.0 * 3_600.0;

/// What a comparison needs to know about its column and session besides the page.
#[derive(Clone, Copy)]
struct Compared<'a> { name: &'a str, data_type: &'a LogicalType, zone: ZoneId }

impl<'a> Compared<'a> {
    fn of(column: &'a Field, zone: ZoneId) -> Self { Self { name: &column.name, data_type: &column.data_type, zone } }
}

/// A passive value built once per scan, with its constant operands already evaluated.
pub type PageTest = SkipTest<ColumnTest>;

/// Sort by the page's prefix, retaining distinct whole-value probes even where prefixes coincide.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub struct ByteProbe {
    prefix: Box<[u8]>,
    positions: [u32; BLOOM_K as usize],
}

/// The test of one column.
pub enum ColumnTest {
    /// The closed range that holds every accepted number, date-time, time or duration on the summary's rounded scale.
    /// An `ordering` accepts values of other kinds too, because the engine orders kinds among themselves.
    Numeric { column: String, flavour: &'static str, least: f64, greatest: f64, ordering: bool, may_have_legacy_date64: bool },
    /// Ordered, non-NaN choices on the summary's numeric scale.
    NumericChoices { column: String, values: Vec<f64> },
    /// Ordered comparison `column op value` over a root byte-backed column's truncated prefix bounds.
    ByteRange { column: String, relation: Relation, value: Vec<u8> },
    /// Half-open range of the initial literal bytes of a positive, case-sensitive text pattern.
    BytePrefix { column: String, start: Vec<u8>, end: Vec<u8> },
    /// Equality probe over a root byte-backed column's prefix bounds and Bloom filter.
    ByteEq { column: String, bytes: Vec<u8>, positions: [u32; BLOOM_K as usize] },
    ByteChoices { column: String, probes: Vec<ByteProbe> },
    /// Element equality probe over a root list/set column's byte-backed child summary (such as `_units`).
    ListElementByteEq {
        column: String,
        bytes: Vec<u8>,
        positions: [u32; BLOOM_K as usize],
        unit_digest: Option<[u8; 32]>,
    },
    Presence { column: String, leg: &'static str },
    /// The row has a stored value of any kind.
    Present { column: String },
    /// The row has no value in the column.
    Missing { column: String },
}

impl PageTest {
    /// `seed` is the stats seed the scanned database's meta-file blooms were written under.
    /// `zone` is the session zone, in which the residual filter places a date or local timestamp beside a zoned one.
    pub async fn for_scan<'scan, F>(scan: &'scan Scan, seed: StatsSeed, zone: ZoneId, evaluate: impl Fn(&'scan Expr) -> F) -> Result<Self>
    where F: Future<Output = Result<Cow<'scan, Value>>> {
        let mut tests = Vec::with_capacity(scan.predicates.len());
        for predicate in &scan.predicates { tests.push(Box::pin(Self::build(predicate, scan, seed, zone, &evaluate)).await?); }
        Ok(all(tests))
    }

    pub fn for_visibility(visibility: &RowVisibility, _seed: StatsSeed) -> Self {
        if visibility.is_hidden() { Self::Never } else { Self::Always }
    }

    async fn build<'scan, F>(expr: &'scan Expr, scan: &'scan Scan, seed: StatsSeed, zone: ZoneId, evaluate: &impl Fn(&'scan Expr) -> F) -> Result<Self>
    where F: Future<Output = Result<Cow<'scan, Value>>> {
        if let Some(decided) = Self::constant(expr, evaluate).await { return Ok(decided); }
        match expr {
            Expr::Unary { op: UnaryOp::IsNull, expr } =>
                Ok(Self::null_test(scan, expr, |column| ColumnTest::Missing { column })),
            Expr::Unary { op: UnaryOp::IsNotNull, expr } =>
                Ok(Self::null_test(scan, expr, |column| ColumnTest::Present { column })),
            Expr::Like { expr, pattern, escape: None, case_insensitive: false, negated: false } =>
                Self::like(tested_column(scan, expr), pattern, seed, zone, evaluate).await,
            Expr::In { expr, values, negated: false } => Self::member(tested_column(scan, expr), values, seed, zone, evaluate).await,
            Expr::Binary { op, left, right } => Self::binary(*op, left, right, scan, seed, zone, evaluate).await,
            _ => Ok(Self::Always),
        }
    }

    async fn binary<'scan, F>(
        op: BinaryOp, left: &'scan Expr, right: &'scan Expr, scan: &'scan Scan, seed: StatsSeed, zone: ZoneId,
        evaluate: &impl Fn(&'scan Expr) -> F,
    ) -> Result<Self>
    where F: Future<Output = Result<Cow<'scan, Value>>> {
        if is_ordering(op) { return Self::sided(op, left, right, scan, seed, zone, evaluate).await; }
        if !matches!(op, BinaryOp::And | BinaryOp::Or) { return Ok(Self::Always); }
        let left = Box::pin(Self::build(left, scan, seed, zone, evaluate)).await?;
        let right = Box::pin(Self::build(right, scan, seed, zone, evaluate)).await?;
        let both = vec![left, right];
        Ok(if op == BinaryOp::And { all(both) } else { any(both) })
    }

    /// The test of a comparison between constants, or `None` for any other predicate. A comparison that fails is left to the
    /// rows, since a table without rows never makes it.
    async fn constant<'scan, F>(expr: &'scan Expr, evaluate: &impl Fn(&'scan Expr) -> F) -> Option<Self>
    where F: Future<Output = Result<Cow<'scan, Value>>> {
        if !compares_constants(expr) { return None; }
        let truth = page_metadata_step::known_truth(evaluate(expr).await.map(|value| matches!(value.as_ref(), Value::Bool(true))));
        Some(if page_metadata_step::leaves_rows(truth) { Self::Always } else { Self::Never })
    }

    /// Resolve a direct stored field once. A computed value has no corresponding root count.
    fn null_test(scan: &Scan, expr: &Expr, test: impl FnOnce(String) -> ColumnTest) -> Self {
        let Some(id) = expr.direct_column_id() else { return Self::Always };
        let mut fields = scan.columns.iter().filter(|field| field.id == id);
        let Some(field) = page_metadata_step::unique(fields.next(), fields.next().is_some()) else { return Self::Always };
        if !page_counts_nulls(field) { return Self::Always; }
        Self::Column(test(field.name.clone()))
    }

    /// A matching string starts with the literal run before the first wildcard.
    /// Bound that run on the same prefix scale as the page, even if the cut splits a UTF-8 character.
    /// Only a whole string can probe a Bloom filter.
    async fn like<'scan, F>(
        column: Option<&'scan Field>, pattern: &'scan Expr, seed: StatsSeed, zone: ZoneId, evaluate: &impl Fn(&'scan Expr) -> F,
    ) -> Result<Self>
    where F: Future<Output = Result<Cow<'scan, Value>>> {
        let Some(column) = column else { return Ok(Self::Always) };
        let ty = match &column.data_type { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        if *ty != LogicalType::Scalar(ScalarType::Utf8) { return Ok(Self::Always); }
        let bound;
        let value = match pattern {
            Expr::Literal(value) => value,
            Expr::Parameter { .. } => {
                bound = evaluate(pattern).await?;
                bound.as_ref()
            }
            _ => return Ok(Self::Always),
        };
        let Value::Utf8(text) = value else { return Ok(Self::Always) };
        use page_metadata_step::LikeProbe;
        let run = text.split_once(['%', '_']).map(|(prefix, _)| prefix.as_bytes());
        let prefix = match page_metadata_step::like_probe(run) {
            LikeProbe::Exact => return Self::equal(Compared::of(column, zone), value, seed),
            LikeProbe::Unbounded => return Ok(Self::Always),
            LikeProbe::Prefix(bytes) => bytes,
        };
        let (start, end) = prefix_range(byte_bound_prefix(prefix).to_vec());
        Ok(Self::Column(ColumnTest::BytePrefix { column: column.name.clone(), start, end }))
    }

    /// The test of `column IN (values)`.
    async fn member<'scan, F>(
        column: Option<&'scan Field>, values: &'scan [Expr], seed: StatsSeed, zone: ZoneId, evaluate: &impl Fn(&'scan Expr) -> F,
    ) -> Result<Self>
    where F: Future<Output = Result<Cow<'scan, Value>>> {
        let Some(column) = column else { return Ok(Self::Always) };
        if !values.iter().all(is_constant) { return Ok(Self::Always); }
        let mut tests = Vec::new();
        for item in values {
            let value = evaluate(item).await?;
            if matches!(value.as_ref(), Value::Null | Value::Undefined) { continue; }
            Self::add_choice(&mut tests, Compared::of(column, zone), &value, seed)?;
        }
        for test in &mut tests {
            match test {
                Self::Column(ColumnTest::NumericChoices { values, .. }) => {
                    values.sort_unstable_by(f64::total_cmp);
                    values.dedup();
                }
                Self::Column(ColumnTest::ByteChoices { probes, .. }) => {
                    probes.sort_unstable();
                    probes.dedup();
                }
                _ => {}
            }
        }
        Ok(any(tests))
    }

    /// Combine adjacent probes of the same summary so other arms still short-circuit in the same order.
    fn add_choice(tests: &mut Vec<Self>, compared: Compared<'_>, value: &Value, seed: StatsSeed) -> Result<()> {
        if let Some(number) = number_double(value).filter(|n| !n.is_nan()) {
            match tests.last_mut() {
                Some(Self::Column(ColumnTest::NumericChoices { values, .. })) => values.push(number),
                _ => tests.push(Self::Column(ColumnTest::NumericChoices { column: compared.name.to_owned(), values: vec![number] })),
            }
        } else if let Some(bytes) = page_metadata_step::choice_bytes(byte_slice(value), matches!(value, Value::Uri(_))) {
            let probe = ByteProbe { prefix: byte_bound_prefix(bytes).into(), positions: BloomFilter::byte_value_positions(value, seed)? };
            match tests.last_mut() {
                Some(Self::Column(ColumnTest::ByteChoices { probes, .. })) => probes.push(probe),
                _ => tests.push(Self::Column(ColumnTest::ByteChoices { column: compared.name.to_owned(), probes: vec![probe] })),
            }
        } else {
            tests.push(Self::equality(compared, value, seed)?);
        }
        Ok(())
    }

    /// The test of `left op right`, where one of them is a column and the other a constant.
    async fn sided<'scan, F>(
        op: BinaryOp, left: &'scan Expr, right: &'scan Expr, scan: &'scan Scan, seed: StatsSeed, zone: ZoneId,
        evaluate: &impl Fn(&'scan Expr) -> F,
    ) -> Result<Self>
    where F: Future<Output = Result<Cow<'scan, Value>>> {
        let (first, second) = (tested_column(scan, left), tested_column(scan, right));
        let side = page_metadata_step::tested_side(first.is_some(), second.is_some(), is_constant(left), is_constant(right));
        let (column, value, column_first) = match side {
            Side::Left => (first, right, true),
            Side::Right => (second, left, false),
            Side::Neither => return Ok(Self::Always),
        };
        let Some(column) = column else { return Ok(Self::Always) };
        let value = evaluate(value).await?;
        Self::comparison(op, Compared::of(column, zone), value, column_first, seed)
    }

    /// The test of `column op value`, or of `value op column`.
    fn comparison(op: BinaryOp, compared: Compared<'_>, value: Cow<'_, Value>, column_first: bool, seed: StatsSeed) -> Result<Self> {
        // The summary of a page says nothing against `<>`.
        let Some(relation) = op.relation().filter(|relation| *relation != Relation::NotEq) else { return Ok(Self::Always) };
        let relation = if column_first { relation } else { mirrored(relation) };
        if relation != Relation::Eq { return Ok(Self::ordered(relation, compared, value)); }
        Self::equality(compared, &value, seed)
    }

    fn equality(compared: Compared<'_>, value: &Value, seed: StatsSeed) -> Result<Self> {
        Ok(match value {
            // A URI equals every other spelling of itself, and the page records spellings.
            Value::Uri(_) => Self::Always,
            Value::List(items) | Value::FixedSizeList(items) =>
                Self::elements(compared.name, items.iter(), seed)?,
            value => Self::equal(compared, value, seed)?,
        })
    }

    /// The test of `column relation value`, where the relation is not equality.
    fn ordered(relation: Relation, compared: Compared<'_>, value: Cow<'_, Value>) -> Self {
        let Some(bytes) = ordered_bytes(&value) else { return Self::numeric(relation, compared, &value) };
        // Two kinds of bytes compare as signed bytes in the shared order, which no stored bound orders.
        if compared.data_type.any_scalar_leg(|leg| is_byte_backed(leg) && !same_byte_kind(leg, &value)) { return Self::Always; }
        Self::Column(ColumnTest::ByteRange { column: compared.name.to_owned(), relation, value: bytes.to_vec() })
    }

    /// The test of `column = value`, where the value is no list.
    fn equal(compared: Compared<'_>, value: &Value, seed: StatsSeed) -> Result<Self> {
        let column = compared.name.to_owned();
        Ok(match (byte_slice(value), presence_leg(value)) {
            (Some(bytes), _) => Self::Column(ColumnTest::ByteEq {
                column, bytes: byte_bound_prefix(bytes).to_vec(), positions: BloomFilter::byte_value_positions(value, seed)?,
            }),
            (None, Some(leg)) => Self::Column(ColumnTest::Presence { column, leg }),
            (None, None) => Self::numeric(Relation::Eq, compared, value),
        })
    }

    /// The test of a column that equals a list of these `items`, or holds each of them.
    fn elements(column: &str, items: impl Iterator<Item = impl AsRef<Value>>, seed: StatsSeed) -> Result<Self> {
        let mut tests = Vec::new();
        for item in items {
            let item = item.as_ref();
            if matches!(item, Value::Uri(_)) { continue; }
            let Some(bytes) = byte_slice(item) else { continue };
            tests.push(Self::element(column, item, bytes, seed)?);
        }
        Ok(all(tests))
    }

    fn element(column: &str, item: &Value, bytes: &[u8], seed: StatsSeed) -> Result<Self> {
        let digest = page_metadata_step::digest_element(column == COL_UNITS, matches!(item, Value::Binary(_)));
        Ok(Self::Column(ColumnTest::ListElementByteEq {
            column: column.to_owned(),
            bytes: byte_bound_prefix(bytes).to_vec(),
            positions: BloomFilter::byte_value_positions(item, seed)?,
            unit_digest: digest.then(|| KeyId::of(bytes).0),
        }))
    }

    /// The test of a number, date-time, time or duration on the summary's scale of doubles.
    ///
    /// Premise DOUBLE-SCALE of the law `a_skipped_page_has_no_match`: a cell that the comparison accepts has its double
    /// between `least` and `greatest`, both included. No proof discharges it. Its reasons are these.
    /// - The writer and `meta_double` round integers, floats and decimals to the nearest double. That keeps their order, so a
    ///   cell on the accepted side of the constant stays there or meets it, and the bounds are closed.
    /// - `meta_double` gives no double for a decimal or unsigned constant, so such a constant tests nothing.
    /// - A time is its count divided by the units of a second: two roundings, each within half a unit in the last place. Equal
    ///   times in two units can so differ, by less than the `rounding` of four epsilons.
    /// - A zone moves a date or local timestamp beside a zoned one by at most eighteen hours for each reading, so by less than
    ///   `ZONE_SLACK`.
    /// - A legacy Date64 bound was rounded toward zero, by less than a day (`ColumnTest::meets`).
    /// - A NaN has no order, so a NaN bound or constant separates nothing (`Held::may_meet`).
    /// - An ordering also accepts values of other kinds. A page that may hold one is kept (`ColumnTest::seen`).
    fn numeric(relation: Relation, compared: Compared<'_>, value: &Value) -> Self {
        let Some((flavour, seconds)) = meta_double(value) else { return Self::Always };
        let slack = slack_of(flavour, seconds, compared, value);
        let (least, greatest) = match relation {
            Relation::Lt | Relation::LtEq => (f64::NEG_INFINITY, seconds + slack),
            Relation::Gt | Relation::GtEq => (seconds - slack, f64::INFINITY),
            _ => (seconds - slack, seconds + slack),
        };
        Self::Column(ColumnTest::Numeric { column: compared.name.to_owned(), flavour, least, greatest,
            ordering: relation != Relation::Eq, may_have_legacy_date64: may_have_date64(compared.data_type) })
    }

    /// `columns` is a page's column metadata; an empty summary conservatively matches, while a summarized page
    /// missing the tested root column satisfies no test.
    pub fn matches(&self, columns: &LeafStatistics<'_>) -> Result<bool> {
        if rtdb_buggify::buggify!("query_scan.page_metadata.bypass_leaf_prune", 100_000) {
            return Ok(true);
        }
        may_match(self, |test| test.seen(columns), |test, column| test.meets(column))
    }

    /// Evaluates this test against an `RTDBDIR3` [`PageZoneMap`] under its per-run `salt`.
    /// Returns `false` only when the zone map proves no row on the page can satisfy the test;
    /// conservatively returns `true` whenever the zone map does not summarize the tested column.
    pub fn matches_zone_map(&self, zm: &PageZoneMap, salt: &[u8; 32]) -> bool {
        if zm.is_empty() { return false; }
        if rtdb_buggify::buggify!("query_scan.page_metadata.bypass_zone_map_prune", 100_000) {
            return true;
        }
        let Ok(kept) = may_match(
            self,
            |_| Seen { summarized: true, column: Some(()), empty: false, beside: false },
            |test, ()| Ok::<_, Infallible>(test.meets_zone_map(zm, salt)),
        );
        kept
    }
}

fn value_summary<'page>(
    columns: &'page LeafStatistics<'_>, root: Option<ColumnStatistics<'page>>, column: Option<ColumnStatistics<'page>>, beside: bool,
) -> Seen<ColumnStatistics<'page>> {
    let empty = page_metadata_step::holds_nothing(Some(root.is_some()), root.and_then(|column| column.count()));
    Seen { summarized: !columns.is_empty(), column, empty, beside }
}

fn element_summary<'page>(
    columns: &'page LeafStatistics<'_>, root: Option<ColumnStatistics<'page>>, name: &str,
) -> (Option<ColumnStatistics<'page>>, bool) {
    let element = columns.list_element_column(name);
    (element.or(root), element.is_none())
}

fn holds_beside(root: Option<ColumnStatistics<'_>>, flavour: &str) -> bool {
    root.is_some_and(|column| !column.holds_only(flavour))
}

impl ColumnTest {
    /// What the page's `columns` say to this test.
    fn seen<'page>(&self, columns: &'page LeafStatistics<'_>) -> Seen<ColumnStatistics<'page>> {
        let (root, beside) = match self {
            Self::Missing { column } => return missing_of(columns, columns.root_column(column)),
            Self::Present { column } => return present_of(columns, column),
            Self::Numeric { column, flavour, ordering, .. } => {
                let root = columns.root_column(column);
                (root, page_metadata_step::numeric_beside(*ordering, holds_beside(root, flavour)))
            }
            Self::ByteRange { column, .. } | Self::BytePrefix { column, .. } => {
                let root = columns.root_column(column);
                (root, holds_beside(root, "bytes"))
            }
            Self::ListElementByteEq { column, .. } => {
                let root = columns.root_column(column);
                let (element, beside) = element_summary(columns, root, column);
                return value_summary(columns, root, element, beside);
            }
            Self::NumericChoices { column, .. } | Self::ByteChoices { column, .. }
                | Self::ByteEq { column, .. } | Self::Presence { column, .. } => (columns.root_column(column), false),
        };
        value_summary(columns, root, root, beside)
    }

    /// Whether the values of the tested kind that `column` summarizes may satisfy this test.
    fn meets(&self, column: ColumnStatistics<'_>) -> Result<bool> {
        Ok(match self {
            // Even distinct i64s can round to the same f64. The residual owns strictness.
            Self::Numeric { flavour, least, greatest, may_have_legacy_date64, .. } =>
                numeric_held(column, flavour, *may_have_legacy_date64).may_meet(Bound::Included(*least), Bound::Included(*greatest)),
            Self::NumericChoices { values, .. } => may_hold_numbers(column.numeric("numbers"), values),
            Self::ByteRange { relation, value, .. } => may_hold_ordered(column, *relation, value),
            Self::BytePrefix { start, end, .. } => match column.bytes() {
                Held::Absent => false,
                Held::Unbounded => true,
                Held::Within(least, greatest) => byte_bounds_meet((least, greatest), start, end),
            },
            Self::ByteEq { bytes, positions, .. } | Self::ListElementByteEq { bytes, positions, .. } =>
                may_hold_bytes(column, bytes, positions)?,
            Self::ByteChoices { probes, .. } => may_hold_probes(column, probes)?,
            Self::Presence { leg, .. } => column.may_hold(leg),
            Self::Missing { .. } | Self::Present { .. } => true,
        })
    }

    fn meets_zone_map(&self, zm: &PageZoneMap, salt: &[u8; 32]) -> bool {
        match self {
            Self::ListElementByteEq { column, unit_digest, .. } =>
                page_metadata_step::unit_probe(column == COL_UNITS, unit_digest.as_ref())
                    .is_none_or(|digest| zm.may_contain_any_erasure_unit(salt, std::slice::from_ref(digest))),
            Self::Numeric { .. } | Self::ByteRange { .. } | Self::BytePrefix { .. } | Self::ByteEq { .. }
                | Self::NumericChoices { .. } | Self::ByteChoices { .. }
                | Self::Presence { .. } | Self::Missing { .. } | Self::Present { .. } => true,
        }
    }
}

fn is_constant(expr: &Expr) -> bool { matches!(expr, Expr::Literal(_) | Expr::Parameter { .. }) }

fn is_ordering(op: BinaryOp) -> bool {
    matches!(op, BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq)
}

fn compares_constants(expr: &Expr) -> bool {
    match expr {
        Expr::Binary { op, left, right } => page_metadata_step::constant_order(is_ordering(*op), is_constant(left), is_constant(right)),
        Expr::In { expr, values, .. } => is_constant(expr) && values.iter().all(is_constant),
        _ => false,
    }
}

/// The column that `expr` names, unless the reader has to resolve it.
fn tested_column<'scan>(scan: &'scan Scan, expr: &Expr) -> Option<&'scan Field> {
    match expr {
        Expr::Column { id, .. } => scan.columns.iter().find(|field| field.id == *id)
            .filter(|field| !SystemColumn::from_name(&field.name).is_some_and(SystemColumn::requires_resolution)),
        _ => None,
    }
}

fn page_counts_nulls(column: &Field) -> bool {
    page_metadata_step::counts_nulls(SystemColumn::is_reserved_name(&column.name), column.name == "_recency")
}

/// What a page says to the test of `IS NULL`: whether its `root` column has a value in every row.
fn missing_of<'page>(columns: &LeafStatistics<'_>, root: Option<ColumnStatistics<'page>>) -> Seen<ColumnStatistics<'page>> {
    let every = holds_every_row(columns.rows(), root.and_then(|column| column.count()));
    Seen { summarized: every, column: None, empty: false, beside: false }
}

/// Only one unambiguous root with a known count of zero can refute IS NOT NULL.
fn present_of<'page>(columns: &'page LeafStatistics<'_>, name: &str) -> Seen<ColumnStatistics<'page>> {
    let empty = if rtdb_buggify::buggify!("query_scan.page_metadata.bypass_not_null_prune", 120_000) {
        false
    } else {
        let mut matching = columns.named(name).filter(|column| page_metadata_step::may_be_root(column.flag("root-col?")));
        page_metadata_step::unique(matching.next(), matching.next().is_some())
            .is_some_and(|column| page_metadata_step::holds_nothing(column.flag("root-col?"), column.count()))
    };
    Seen { summarized: empty, column: None, empty: false, beside: false }
}

/// The bounds of a column on the summary's scale. Legacy Date64 extrema rounded partial pre-epoch days toward zero.
fn numeric_held(column: ColumnStatistics<'_>, flavour: &str, legacy: bool) -> Held<f64> {
    match column.numeric(flavour) {
        Held::Within(min, max) if page_metadata_step::rounded_up(legacy, flavour == "date-times", min <= 0.0) =>
            Held::Within(min - 86_400.0, max),
        held => held,
    }
}

fn may_hold_ordered(column: ColumnStatistics<'_>, relation: Relation, value: &[u8]) -> bool {
    match column.bytes() {
        Held::Absent => false,
        Held::Unbounded => true,
        Held::Within(least, greatest) => byte_bounds_admit((least, greatest), relation, value),
    }
}

/// The first choice not below the minimum decides whether any point meets the closed interval.
/// A NaN minimum separates no point, so the search starts at the least choice.
fn may_hold_numbers(bounds: Held<f64>, values: &[f64]) -> bool {
    match bounds {
        Held::Absent => false,
        Held::Unbounded => true,
        Held::Within(min, _) => {
            let first = values.partition_point(|value| *value < min);
            values.get(first).is_some_and(|&n| bounds.may_meet(Bound::Included(n), Bound::Included(n)))
        }
    }
}

fn may_hold_probes(column: ColumnStatistics<'_>, probes: &[ByteProbe]) -> Result<bool> {
    let bounds = column.bytes();
    let first = match bounds {
        Held::Absent => return Ok(false),
        Held::Unbounded => 0,
        Held::Within(min, _) => probes.partition_point(|probe| probe.prefix.as_ref() < min),
    };
    let bloom = column.bloom();
    for probe in probes.iter().skip(first) {
        if let Held::Within(min, max) = bounds && !byte_bounds_contain((min, max), &probe.prefix) { break; }
        let hit = bloom.map(|bytes| BloomFilter::contains_serialized_positions(bytes, &probe.positions)).transpose()?;
        if page_metadata_step::bloom_admits(hit) { return Ok(true); }
    }
    Ok(false)
}

/// How far a stored value that meets the constant can lie from it on the summary's scale.
fn slack_of(flavour: &str, seconds: f64, compared: Compared<'_>, value: &Value) -> f64 {
    if flavour == "numbers" { return 0.0; }
    // Two dates or local timestamps compare as stored, and so do two zoned ones.
    let zoned = matches!(value, Value::Timestamp { timezone: Some(_), .. });
    let mixed = compared.data_type.any_scalar_leg(|leg| page_metadata_step::crosses_zone(clock_of(leg), zoned));
    // Equal readings in two units can round apart, so only a separation beyond rounding counts.
    let rounding = seconds.abs() * f64::EPSILON * 4.0;
    let placed = page_metadata_step::needs_zone_room(
        flavour == "date-times", mixed, compared.zone.fixed_offset() == Some(FixedOffset::UTC),
    );
    if placed { rounding + ZONE_SLACK } else { rounding }
}

fn clock_of(leg: &ScalarType) -> Clock {
    match leg {
        ScalarType::Timestamp { timezone: Some(_), .. } => Clock::Zoned,
        ScalarType::DateDay | ScalarType::DateMilli | ScalarType::Timestamp { timezone: None, .. } => Clock::Local,
        _ => Clock::Timeless,
    }
}

/// Whether the column may hold a value of these bytes: its prefix bounds (the verified
/// [`byte_bounds_contain`]) and its Bloom filter must both admit them.
fn may_hold_bytes(column: ColumnStatistics<'_>, bytes: &[u8], positions: &[u32; BLOOM_K as usize]) -> Result<bool> {
    let bounded = match column.bytes() {
        Held::Absent => false,
        Held::Unbounded => true,
        Held::Within(least, greatest) => byte_bounds_contain((least, greatest), bytes),
    };
    if !bounded { return Ok(false); }
    column.bloom().map_or(Ok(true), |bloom| BloomFilter::contains_serialized_positions(bloom, positions))
}

/// Only byte-backed scalar legs can contribute a Bloom to a leaf's column statistics.
pub fn can_hold_page_bloom(data_type: &LogicalType) -> bool {
    data_type.any_scalar_leg(is_byte_backed)
}

fn is_byte_backed(leg: &ScalarType) -> bool {
    matches!(leg, ScalarType::Utf8 | ScalarType::Keyword | ScalarType::Uuid | ScalarType::Uri | ScalarType::Binary | ScalarType::FixedSizeBinary(_))
}

/// Whether the engine orders the leg's values and `value` as unsigned bytes of one kind.
fn same_byte_kind(leg: &ScalarType, value: &Value) -> bool {
    matches!((leg, value), (ScalarType::Utf8, Value::Utf8(_)) | (ScalarType::Uuid, Value::Uuid(_))
        | (ScalarType::Binary | ScalarType::FixedSizeBinary(_), Value::Binary(_) | Value::FixedSizeBinary(_)))
}

/// The reference's `_meta_double`: the flavour column a value's bounds live in, and the value on that column's scale.
fn meta_double(value: &Value) -> Option<(&'static str, f64)> {
    number_double(value).map(|number| ("numbers", number)).or_else(|| time_double(value))
}

fn number_double(value: &Value) -> Option<f64> {
    Some(match value {
        Value::I8(v) => f64::from(*v),
        Value::I16(v) => f64::from(*v),
        Value::I32(v) => f64::from(*v),
        Value::I64(v) => *v as f64,
        other => return float_double(other),
    })
}

fn float_double(value: &Value) -> Option<f64> {
    Some(match value {
        Value::F32(v) => f64::from(*v),
        Value::F64(v) => *v,
        _ => return None,
    })
}

fn time_double(value: &Value) -> Option<(&'static str, f64)> {
    let per_second = |unit: rtdb_storage_encoding::logical::TimeUnit| unit.units_per_second() as f64;
    Some(match value {
        Value::Timestamp { value, unit, .. } => ("date-times", *value as f64 / per_second(*unit)),
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => ("date-times", value.date_days()? as f64 * 86_400.0),
        Value::Time { value, unit, .. } => ("times-of-day", *value as f64 / per_second(*unit)),
        Value::Duration { value, unit } => ("durations", *value as f64 / per_second(*unit)),
        _ => return None,
    })
}

fn byte_slice(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Utf8(value) | Value::Uri(value) => Some(value.as_bytes()),
        Value::Keyword(value) => Some(value.as_str().as_bytes()),
        Value::Binary(value) | Value::FixedSizeBinary(value) => Some(value.as_slice()),
        Value::Uuid(value) => Some(value.as_slice()),
        _ => None,
    }
}

fn ordered_bytes(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Utf8(value) => Some(value.as_bytes()),
        Value::Binary(value) | Value::FixedSizeBinary(value) => Some(value.as_slice()),
        Value::Uuid(value) => Some(value.as_slice()),
        _ => None,
    }
}
fn presence_leg(value: &Value) -> Option<&'static str> {
    match value { Value::Bool(_) => Some("bool"), _ => None }
}

pub fn summarize_headers(headers: impl IntoIterator<Item = EventHeader>) -> Option<TemporalSummary> {
    headers.into_iter().map(times_of).reduce(page_metadata_step::widened).map(|times| TemporalSummary {
        min_valid_from: Timestamp(times.least_valid), max_valid_to: Timestamp(times.greatest_valid),
        min_system_from: Timestamp(times.least_system), max_system_from: Timestamp(times.greatest_system),
    })
}

fn times_of(event: EventHeader) -> Times {
    Times {
        least_valid: event.valid_time.lower().0, greatest_valid: event.valid_time.upper().0,
        least_system: event.system_from.0, greatest_system: event.system_from.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::metadata::{BYTE_BOUND_PREFIX, LeafColumns};
    use rtdb_storage_encoding::{id::Keyword, ordered::StructFields};

    fn comparison(op: BinaryOp, name: &str, data_type: &LogicalType, value: Value, column_first: bool) -> PageTest {
        PageTest::comparison(op, Compared { name, data_type, zone: ZoneId::utc() }, Cow::Owned(value), column_first,
            rtdb_keys::memory::stats_seed()).unwrap()
    }

    /// The page test's verdict on one page of `cells`, beside the engine's own verdict on each of them.
    fn verdicts(op: BinaryOp, cells: &[Value], value: &Value, zone: ZoneId) -> (bool, bool) {
        use rtdb_storage_encoding::order::{OrderKey, compare_predicate_values};
        let ty = LogicalType::from_legs(cells.iter().flat_map(|cell| cell.logical_type().legs()));
        let field = rtdb_columnar::to_field("x", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, cells).unwrap();
        let mut columns = Vec::new();
        let seed = rtdb_keys::memory::stats_seed();
        rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, true, seed, &mut columns).unwrap();
        let page = LeafColumns::new(columns);
        let kept = PageTest::comparison(op, Compared { name: "x", data_type: &ty, zone }, Cow::Borrowed(value), true, seed).unwrap()
            .matches(&page.statistics().unwrap()).unwrap();
        let accepts = |cell: &Value| {
            if matches!(cell, Value::Null) { return false; }
            if op == BinaryOp::Eq {
                return OrderKey::from_value(cell, zone).unwrap().sql_eq(&OrderKey::from_value(value, zone).unwrap()) == Some(true);
            }
            compare_predicate_values(cell, value, zone).is_ok_and(|order| match op {
                BinaryOp::Lt => order.is_lt(), BinaryOp::LtEq => order.is_le(), BinaryOp::Gt => order.is_gt(), _ => order.is_ge(),
            })
        };
        (kept, cells.iter().any(accepts))
    }

    #[test]
    fn a_page_holding_a_row_the_engine_accepts_is_never_excluded() {
        use rtdb_storage_encoding::logical::TimeUnit::{Microsecond, Nanosecond, Second};
        let at = |value, unit, zoned: bool| Value::timestamp(value, unit, zoned.then(|| "UTC".into())).unwrap();
        let instant = 1_835_899_331_714_642;
        let midnight = 1_767_193_200; // 2025-12-31T15:00:00Z, the start of 2026 in Tokyo.
        let values = [
            Value::Null, Value::I64(5), Value::I64(-3), Value::I64((1 << 53) + 1), Value::F64(-0.0), Value::F64(0.0),
            Value::F64(f64::INFINITY), Value::F64(f64::NEG_INFINITY), Value::F64(f64::NAN),
            Value::F64(f64::from_bits(0xfff8_0000_0000_0123)), Value::F64(1.5),
            Value::Utf8("".into()), Value::Utf8("m".into()), Value::Utf8("\u{e9}".into()), Value::Utf8("k".repeat(80)),
            Value::Binary(b"m".to_vec()), Value::Binary(vec![0xc3]), Value::Uuid([0xff; 16]), Value::Uuid([1; 16]),
            Value::Keyword(Keyword::from_name("m")),
            Value::Uri("http://example.test/%ab".into()), Value::Uri("HTTP://EXAMPLE.test/%AB".into()),
            at(instant, Microsecond, true), at(instant * 1000, Nanosecond, true), at(midnight, Second, true),
            at(midnight, Second, false), at(1_774_751_400, Second, false), at(1_774_754_100, Second, false),
            // 02:30 and 03:30 on the day New York skipped the first, and the instant of both.
            at(1_772_937_000, Second, false), at(1_772_940_600, Second, false), at(1_772_955_000, Second, true),
            Value::DateDay(20_454), Value::DateDay(20_453), Value::Bool(true), Value::Bool(false),
        ];
        let mut excluded = 0;
        for zone in ["UTC", "Asia/Tokyo", "Europe/Paris", "America/New_York"] {
            let zone = ZoneId::parse(zone).unwrap();
            for op in [BinaryOp::Eq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq] {
                for value in values.iter().filter(|value| !matches!(value, Value::Null)) {
                    for (index, first) in values.iter().enumerate() {
                        for second in &values[index..] {
                            let cells = [first.clone(), second.clone()];
                            let (kept, accepted) = verdicts(op, &cells, value, zone);
                            assert!(kept || !accepted, "{op:?} {value:?} over {cells:?} in {zone:?}");
                            excluded += usize::from(!kept);
                        }
                    }
                }
            }
        }
        assert!(excluded > 1_000, "the tests still exclude pages");
    }

    #[tokio::test]
    async fn a_page_is_kept_for_a_backfilled_column_where_a_shown_cell_passes_the_filter() {
        use rtdb_plan::{Binder, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
        use rtdb_storage_encoding::id::TableRef;

        let seed = rtdb_keys::memory::stats_seed();
        let ty = LogicalType::Scalar(ScalarType::I64).maybe();
        let stored = Binder::default().field("late", None, ty.clone()).unwrap();
        let summary = |cells: &[Value]| {
            let mut columns = Vec::new();
            let iids = vec![Value::I64(1); cells.len()];
            for (name, cells) in [("_iid", iids.as_slice()), ("late", cells)] {
                let array = rtdb_columnar::build_array(&ty, cells).unwrap();
                rtdb_format::metadata::column_metadata(&rtdb_columnar::to_field(name, &ty).unwrap(), array.as_ref(), true, false, seed, &mut columns).unwrap();
            }
            LeafColumns::new(columns)
        };
        let equal = |cell: Expr, value| Expr::binary(BinaryOp::Eq, cell, Expr::Literal(Value::I64(value)));
        for (cells, wanted, kept) in [
            (vec![Value::Null, Value::Null], 7, true), (vec![Value::Null, Value::Null], 8, false),
            (vec![Value::Null, Value::I64(8)], 7, true), (vec![Value::Null, Value::I64(8)], 8, true),
            (vec![Value::Null, Value::I64(8)], 9, false), (vec![Value::I64(1), Value::I64(8)], 9, false),
            (vec![Value::I64(8), Value::I64(9)], 7, false), (vec![Value::I64(6), Value::I64(9)], 7, true),
        ] {
            let missing = Expr::binary(BinaryOp::And, Expr::unary(UnaryOp::IsNull, stored.expression()), equal(Expr::Literal(Value::I64(7)), wanted));
            let scan = Scan {
                table: TableBinding::new(QualifiedTable { database: "db".into(), table: TableRef::new("app", "t") }, None, StructFields::new()),
                columns: vec![stored.clone()], nullness: Default::default(), includes_expired: false,
                access: ScanAccess::Full { claim: None }, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
                clamp_valid_time: false, predicates: vec![Expr::binary(BinaryOp::Or, equal(stored.expression(), wanted), missing)],
            };
            async fn evaluate(expr: &Expr) -> Result<Cow<'_, Value>> {
                Ok(match expr {
                    Expr::Literal(value) => Cow::Borrowed(value),
                    Expr::Binary { left, right, .. } => Cow::Owned(Value::Bool(left == right)),
                    other => panic!("{other:?}"),
                })
            }
            let test = PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap();
            assert_eq!(test.matches(&summary(&cells).statistics().unwrap()).unwrap(), kept, "{cells:?} = {wanted}");
        }
    }

    #[test]
    fn a_page_of_narrow_floats_decimals_times_or_durations_is_never_excluded_wrongly() {
        use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::TimeUnit::{Millisecond, Nanosecond, Second}};
        let decimal = |unscaled: i128, scale| Value::Decimal(DecimalValue {
            unscaled: unscaled.to_be_bytes().to_vec(), precision: 38, scale, bit_width: 128,
        });
        let families = [
            vec![
                Value::Null, Value::F32(0.1), Value::F64(0.1), Value::F64(f64::from(0.1_f32)), Value::F32(f32::NAN), Value::F32(-0.0),
                Value::I64((1 << 53) + 1), Value::F64(9_007_199_254_740_992.0), decimal(1, 1), decimal(-1, 1), decimal((1 << 53) + 1, 0),
                decimal(i128::from(i64::MAX) * 10 + 5, 1),
            ],
            vec![
                Value::Null, Value::Time { value: 43_200, unit: Second, bit_width: 32 },
                Value::Time { value: 43_200_000_000_001, unit: Nanosecond, bit_width: 64 },
                Value::Time { value: 43_200_000_000_000, unit: Nanosecond, bit_width: 64 },
            ],
            vec![
                Value::Null, Value::Duration { value: -1, unit: Second }, Value::Duration { value: -1_000, unit: Millisecond },
                Value::Duration { value: i64::MAX, unit: Nanosecond }, Value::Duration { value: i64::MAX - 1, unit: Nanosecond },
            ],
        ];
        for values in &families {
            for op in [BinaryOp::Eq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq] {
                for value in values.iter().filter(|value| !matches!(value, Value::Null)) {
                    for (index, first) in values.iter().enumerate() {
                        for second in &values[index..] {
                            let cells = [first.clone(), second.clone()];
                            let (kept, accepted) = verdicts(op, &cells, value, ZoneId::utc());
                            assert!(kept || !accepted, "{op:?} {value:?} over {cells:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_bound_excludes_only_what_the_full_comparison_excludes() {
        use rtdb_storage_encoding::logical::TimeUnit::{Microsecond, Nanosecond, Second};
        let utc = ZoneId::utc();
        let tokyo = ZoneId::parse("Asia/Tokyo").unwrap();
        let zoned = |value, unit| Value::instant(value, unit, "UTC");
        let local = |value| Value::timestamp(value, Second, None).unwrap();
        let infinite = Value::F64(f64::INFINITY);
        for (op, cell, value, zone) in [
            // The page's least value is infinite, not missing.
            (BinaryOp::Eq, infinite.clone(), infinite.clone(), utc),
            (BinaryOp::LtEq, infinite.clone(), infinite, utc),
            // Text follows every number in the engine's order.
            (BinaryOp::Gt, Value::Utf8("a".into()), Value::I64(5), utc),
            // 2026 starts in Tokyo nine hours before it starts in UTC.
            (BinaryOp::GtEq, zoned(1_767_211_200, Second), Value::DateDay(20_454), tokyo),
            // One instant in two units rounds to two neighbouring doubles.
            (BinaryOp::Eq, zoned(1_835_899_331_714_642_000, Nanosecond), zoned(1_835_899_331_714_642, Microsecond), utc),
            // Text and binary compare as signed bytes.
            (BinaryOp::Lt, Value::Utf8("\u{e9}".into()), Value::Binary(b"m".to_vec()), utc),
            // One URI, two spellings.
            (BinaryOp::Eq, Value::Uri("http://example.test/a".into()), Value::Uri("HTTP://EXAMPLE.test/a".into()), utc),
        ] {
            assert_eq!(verdicts(op, std::slice::from_ref(&cell), &value, zone), (true, true), "{cell:?} {op:?} {value:?}");
        }
        for (op, cell, value) in [
            (BinaryOp::Gt, Value::F64(1.0), Value::F64(f64::INFINITY)),
            (BinaryOp::Gt, Value::I64(5), Value::I64(6)),
            (BinaryOp::Eq, Value::Utf8("a".into()), Value::I64(5)),
            (BinaryOp::GtEq, zoned(1_767_211_199, Second), zoned(1_767_211_200, Second)),
            // Two units whose common ticks no 64-bit count holds: the row differs too, and refuses nothing.
            (BinaryOp::Eq, zoned(i64::MAX, Second), zoned(0, Nanosecond)),
            // Two local times or dates need no zone, so the page excludes them exactly.
            (BinaryOp::GtEq, local(1_772_937_000), local(1_772_940_600)),
            (BinaryOp::Eq, Value::DateDay(20_453), Value::DateDay(20_454)),
            (BinaryOp::Lt, Value::Utf8("z".into()), Value::Utf8("m".into())),
            (BinaryOp::Gt, Value::Null, Value::I64(0)),
        ] {
            assert_eq!(verdicts(op, std::slice::from_ref(&cell), &value, tokyo), (false, false), "{cell:?} {op:?} {value:?}");
        }
    }

    #[test]
    fn two_kinds_of_list_in_one_column_are_not_summarized_by_either() {
        let text = |value: &str| Value::Utf8(value.into());
        let cells = [Value::List(vec![text("a")].into()), Value::FixedSizeList(vec![text("y"), text("z")].into())];
        for cell in &cells {
            assert_eq!(verdicts(BinaryOp::Eq, &cells, cell, ZoneId::utc()), (true, true), "{cell:?}");
        }
        assert_eq!(verdicts(BinaryOp::Eq, &cells[..1], &cells[1], ZoneId::utc()), (false, false));
    }

    fn byte_statistics(column: &str, bloom: Option<Vec<u8>>) -> Value {
        let mut fields = StructFields::from([
            ("col-name".into(), Value::Utf8(column.into())),
            ("root-col?".into(), Value::Bool(true)),
        ]);
        if let Some(bloom) = bloom {
            fields.insert("bytes".into(), Value::Struct(StructFields::from([
                ("bloom".into(), Value::Binary(bloom)),
            ])));
        }
        Value::Struct(fields)
    }

    #[tokio::test]
    async fn ordered_membership_probes_agree_with_individual_equalities() {
        async fn evaluate(expr: &Expr) -> Result<Cow<'_, Value>> {
            Ok(match expr {
                Expr::Literal(value) => Cow::Borrowed(value),
                Expr::Parameter { index: 0, .. } => Cow::Owned(Value::I64(7)),
                _ => unreachable!(),
            })
        }
        let seed = rtdb_keys::memory::stats_seed();
        let zone = ZoneId::utc();
        let integer = LogicalType::Scalar(ScalarType::I64);
        let field = rtdb_plan::Binder::default().field("x", None, integer.clone()).unwrap();
        let large = 1_i64 << 53;
        let prefix = "a".repeat(BYTE_BOUND_PREFIX);
        let a = Value::Utf8(format!("{prefix}a"));
        let b = Value::Utf8(format!("{prefix}b"));
        let mut pages = vec![
            LeafColumns::new(vec![]),
            LeafColumns::new(vec![byte_statistics("other", None)]),
            LeafColumns::new(vec![byte_statistics("x", None)]),
            LeafColumns::new(vec![byte_statistics("x", Some(vec![0]))]),
        ];
        for cell in [
            Value::I64(-7), Value::I64(7), Value::I64(large + 1), Value::F64(-0.0), Value::F64(0.0), Value::F64(f64::NAN),
            Value::F64(f64::INFINITY), Value::F64(f64::NEG_INFINITY), a.clone(), b.clone(), Value::Utf8(format!("{prefix}c")),
            Value::Utf8("z".into()), Value::Bool(true), Value::DateDay(-1),
        ] {
            let ty = cell.logical_type();
            let array = rtdb_columnar::build_array(&ty, &[cell]).unwrap();
            let mut columns = Vec::new();
            rtdb_format::metadata::column_metadata(&rtdb_columnar::to_field("x", &ty).unwrap(), array.as_ref(), true, true, seed, &mut columns).unwrap();
            pages.push(LeafColumns::new(columns));
        }
        let lists = [
            vec![Value::I64(large), Value::F64(0.0), Value::Null, Value::I64(large + 1), Value::F64(-0.0)],
            vec![b.clone(), a.clone(), b.clone(), Value::Null],
            vec![Value::Null, Value::Undefined],
            vec![Value::F64(f64::INFINITY), Value::F64(f64::NEG_INFINITY)],
            vec![Value::I64(3), Value::F64(f64::NAN), Value::I64(-7)],
            vec![Value::Bool(true), a.clone(), Value::I64(7), Value::DateDay(-1), b.clone()],
            vec![a, Value::Uri("https://example.test/".into()), b],
        ];
        for (index, list) in lists.into_iter().enumerate() {
            let mut choices: Vec<_> = list.into_iter().map(Expr::Literal).collect();
            if index == 0 { choices.push(Expr::Parameter { index: 0, data_type: integer.clone() }); }
            let test = PageTest::member(Some(&field), &choices, seed, zone, &evaluate).await.unwrap();
            if index == 0 {
                let PageTest::Column(ColumnTest::NumericChoices { values, .. }) = &test else { panic!() };
                assert_eq!(values.as_slice(), &[0.0, 7.0, large as f64]);
            }
            if index == 1 {
                let PageTest::Column(ColumnTest::ByteChoices { probes, .. }) = &test else { panic!() };
                assert_eq!(probes.len(), 2);
                assert_eq!(probes[0].prefix, probes[1].prefix);
                assert_ne!(probes[0].positions, probes[1].positions);
            }
            let mut singles = Vec::new();
            for choice in &choices {
                let value = evaluate(choice).await.unwrap();
                if matches!(value.as_ref(), Value::Null | Value::Undefined) { continue; }
                singles.push(PageTest::equality(Compared::of(&field, zone), &value, seed).unwrap());
            }
            let oracle = any(singles);
            for (page, columns) in pages.iter().enumerate() {
                let stats = columns.statistics().unwrap();
                let verdict = |test: &PageTest| test.matches(&stats).map_err(|error| error.code.name);
                assert_eq!(verdict(&test), verdict(&oracle), "list {index} on page {page}");
            }
        }
        for (lo, hi) in [(0.0, 7.0), (f64::NAN, -7.0), (-1.0, f64::NAN), (f64::NAN, f64::NAN)] {
            let bounds = Held::Within(lo, hi);
            let choices = [-7.0, -0.0, 7.0];
            assert_eq!(may_hold_numbers(bounds, &choices), choices.iter().any(|&v| bounds.may_meet(Bound::Included(v), Bound::Included(v))));
        }
    }

    #[tokio::test]
    async fn stored_presence_prunes_nested_predicates_only_with_a_unique_zero_root() {
        use rtdb_plan::{Binder, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
        use rtdb_storage_encoding::id::TableRef;

        let seed = rtdb_keys::memory::stats_seed();
        let mut binder = Binder::default();
        let mut field = |name| binder.field(name, None, LogicalType::Scalar(ScalarType::I64).maybe()).unwrap();
        let (x, y) = (field("x"), field("y"));
        let present = |field: &Field| Expr::unary(UnaryOp::IsNotNull, field.expression());
        let scan = |predicates| Scan {
            table: TableBinding::new(QualifiedTable { database: "db".into(), table: TableRef::new("app", "t") }, None, StructFields::new()),
            columns: vec![x.clone(), y.clone()], nullness: Default::default(), includes_expired: false,
            access: ScanAccess::Full { claim: None }, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, predicates,
        };
        async fn evaluate(_: &Expr) -> Result<Cow<'_, Value>> { unreachable!() }
        let count = |name: &str, root: Value, cells: Value| Value::Struct(StructFields::from([
            ("col-name".into(), Value::Utf8(name.into())), ("root-col?".into(), root), ("count".into(), cells),
        ]));
        let root = |name: &str, n| count(name, Value::Bool(true), Value::I64(n));
        let x_empty = LeafColumns::new(vec![root("x", 0), root("y", 1)]);
        let both_empty = LeafColumns::new(vec![root("x", 0), root("y", 0)]);
        for (predicates, keep) in [
            (vec![present(&x)], false),
            (vec![present(&x), present(&y)], false),
            (vec![Expr::binary(BinaryOp::And, present(&y), present(&x))], false),
            (vec![Expr::binary(BinaryOp::Or, present(&x), present(&y))], true),
        ] {
            let scan = scan(predicates);
            let test = PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap();
            assert_eq!(test.matches(&x_empty.statistics().unwrap()).unwrap(), keep);
            assert!(!test.matches(&both_empty.statistics().unwrap()).unwrap());
        }
        let mut scan = scan(vec![present(&x)]);
        let test = PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap();
        for columns in [
            vec![], vec![root("y", 0)], vec![root("x", 0), root("x", 1)],
            vec![count("x", Value::Null, Value::I64(0))], vec![count("x", Value::Bool(false), Value::I64(0))],
            vec![count("x", Value::Bool(true), Value::Null)],
        ] {
            assert!(test.matches(&LeafColumns::new(columns).statistics().unwrap()).unwrap());
        }
        scan.columns.push(x.clone());
        assert!(matches!(PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap(), PageTest::Always));
        scan.columns = vec![Field { name: "_valid_to".into(), ..x }];
        assert!(matches!(PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap(), PageTest::Always));
    }

    #[tokio::test]
    async fn like_excludes_only_pages_outside_the_initial_literal_run() {
        use rtdb_plan::{Binder, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
        use rtdb_storage_encoding::id::TableRef;

        let seed = rtdb_keys::memory::stats_seed();
        let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
        let field = Binder::default().field("x", None, ty.clone()).unwrap();
        let scan = |pattern: Expr, escape, case_insensitive, negated| Scan {
            table: TableBinding::new(QualifiedTable { database: "db".into(), table: TableRef::new("app", "t") }, None, StructFields::new()),
            columns: vec![field.clone()], nullness: Default::default(), includes_expired: false,
            access: ScanAccess::Full { claim: None }, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, predicates: vec![Expr::Like {
                expr: Box::new(field.expression()), pattern: Box::new(pattern), escape, case_insensitive, negated,
            }],
        };
        let page = |text: &str| {
            let mut columns = Vec::new();
            let array = rtdb_columnar::build_array(&ty, &[Value::Null, Value::Utf8(text.into())]).unwrap();
            rtdb_format::metadata::column_metadata(&rtdb_columnar::to_field("x", &ty).unwrap(), array.as_ref(), true, true, seed, &mut columns).unwrap();
            LeafColumns::new(columns)
        };
        let literal = |text: &str| Expr::Literal(Value::Utf8(text.into()));
        async fn evaluate(expr: &Expr) -> Result<Cow<'_, Value>> {
            assert!(matches!(expr, Expr::Parameter { index: 0, .. }));
            Ok(Cow::Owned(Value::Utf8("café_%".into())))
        }
        let long = "x".repeat(BYTE_BOUND_PREFIX - 1);
        for (pattern, cells) in [
            (literal("ab%cd"), vec![("aa", false), ("ab", true), ("ab-cd", true), ("ac", false)]),
            (literal("ab"), vec![("ab", true), ("aba", false)]),
            (Expr::Parameter { index: 0, data_type: ty.clone() }, vec![("cafe", false), ("café☀", true), ("cafê", false)]),
        ] {
            let scan = scan(pattern, None, false, false);
            let test = PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap();
            for (text, kept) in cells {
                assert_eq!(test.matches(&page(text).statistics().unwrap()).unwrap(), kept, "{text}");
            }
            assert!(test.matches(&LeafColumns::new(vec![]).statistics().unwrap()).unwrap());
            assert!(test.matches(&LeafColumns::new(vec![byte_statistics("x", None)]).statistics().unwrap()).unwrap());
        }
        let cut = scan(literal(&format!("{long}é%")), None, false, false);
        let test = PageTest::for_scan(&cut, seed, ZoneId::utc(), evaluate).await.unwrap();
        for text in [format!("{long}é"), format!("{long}ê")] {
            assert!(test.matches(&page(&text).statistics().unwrap()).unwrap());
        }
        assert!(!test.matches(&page("z").statistics().unwrap()).unwrap());
        for (text, escape, insensitive, negated) in [
            ("a%", Some('!'), false, false), ("a%", None, true, false), ("a%", None, false, true),
            ("%a", None, false, false), ("_a", None, false, false),
        ] {
            let scan = scan(literal(text), escape, insensitive, negated);
            assert!(matches!(PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap(), PageTest::Always));
        }
    }

    #[test]
    fn byte_equality_probes_match_persisted_column_blooms() {
        let empty = BloomFilter::default().to_bytes().unwrap();
        let miss = LeafColumns::new(vec![byte_statistics("payload", Some(empty))]);
        for value in [
            Value::Utf8("café".into()),
            Value::Utf8("a".repeat(BYTE_BOUND_PREFIX + 1)),
            Value::Binary(vec![0, 255, 8]),
            Value::FixedSizeBinary(vec![7, 0, 255]),
            Value::Keyword(Keyword::from_name("ns/café")),
            Value::Uuid([9; 16]),
        ] {
            let ty = value.logical_type();
            let field = rtdb_columnar::to_field("payload", &ty).unwrap();
            let array = rtdb_columnar::build_array(&ty, std::slice::from_ref(&value)).unwrap();
            let mut columns = Vec::new();
            rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, true, rtdb_keys::memory::stats_seed(), &mut columns).unwrap();
            let page = LeafColumns::new(columns);
            let stats = page.statistics().unwrap();
            assert!(stats.root_column("payload").unwrap().bloom().is_some(), "{value:?}");
            for column_first in [false, true] {
                let test = comparison(BinaryOp::Eq, "payload", &ty, value.clone(), column_first);
                let PageTest::Column(ColumnTest::ByteEq { bytes, positions, .. }) = &test else { panic!() };
                assert_eq!(bytes.as_slice(), byte_bound_prefix(byte_slice(&value).unwrap()));
                assert_eq!(*positions, BloomFilter::byte_value_positions(&value, rtdb_keys::memory::stats_seed()).unwrap());
                assert!(test.matches(&stats).unwrap(), "{value:?}");
                assert!(!test.matches(&miss.statistics().unwrap()).unwrap(), "{value:?}");
            }
        }
    }

    #[test]
    fn byte_equality_validates_blooms_only_when_reached() {
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let equality = |column: &str| comparison(BinaryOp::Eq, column, &text, Value::Utf8("needle".into()), true);
        let mut trailing = BloomFilter::default().to_bytes().unwrap();
        trailing.push(0);
        let mut bloom = BloomFilter::default();
        bloom.insert_sorted_positions([0, 65_536, 65_793]);
        let mut duplicate_in_last_container = bloom.to_bytes().unwrap();
        let last_low = duplicate_in_last_container.len() - 2;
        duplicate_in_last_container[last_low..].copy_from_slice(&0u16.to_le_bytes());
        for bytes in [vec![0], trailing, duplicate_in_last_container] {
            let page = LeafColumns::new(vec![
                byte_statistics("unfiltered", None),
                byte_statistics("payload", Some(bytes)),
            ]);
            let stats = page.statistics().unwrap();
            assert!(!equality("missing").matches(&stats).unwrap());
            assert!(equality("unfiltered").matches(&stats).unwrap());
            let all = PageTest::All(vec![equality("missing"), equality("payload")]);
            let any = PageTest::Any(vec![equality("unfiltered"), equality("payload")]);
            assert!(!all.matches(&stats).unwrap());
            assert!(any.matches(&stats).unwrap());
            assert_eq!(equality("payload").matches(&stats).unwrap_err().code.name, "rtdb.format/corrupt-bloom");
        }
    }

    #[test]
    fn strict_ranges_keep_adjacent_integers_with_identical_double_bounds() {
        let low = 1_i64 << 53;
        let high = low + 1;
        let seed = rtdb_keys::memory::stats_seed();
        for (stored, limit, direct, reverse) in [
            (high, low, BinaryOp::Gt, BinaryOp::Lt),
            (low, high, BinaryOp::Lt, BinaryOp::Gt),
        ] {
            let value = Value::I64(stored);
            let ty = value.logical_type();
            let field = rtdb_columnar::to_field("v", &ty).unwrap();
            let array = rtdb_columnar::build_array(&ty, &[value]).unwrap();
            let mut columns = Vec::new();
            rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, true, seed, &mut columns).unwrap();
            let page = LeafColumns::new(columns);
            let stats = page.statistics().unwrap();
            for (op, first) in [(direct, true), (reverse, false)] {
                let test = comparison(op, "v", &ty, Value::I64(limit), first);
                assert!(test.matches(&stats).unwrap());
            }
        }
    }

    #[test]
    fn previous_date64_statistics_keep_pre_epoch_partial_days_eligible() {
        let page = LeafColumns::new(vec![Value::Struct(StructFields::from([
            ("col-name".into(), Value::Utf8("d".into())),
            ("root-col?".into(), Value::Bool(true)),
            ("date-times".into(), Value::Struct(StructFields::from([
                ("min".into(), Value::F64(0.0)),
                ("max".into(), Value::F64(0.0)),
            ]))),
        ]))]);
        let stats = page.statistics().unwrap();
        let matches = |date, compatibility| {
            let ty = LogicalType::Scalar(if compatibility { ScalarType::DateMilli } else { ScalarType::DateDay });
            comparison(BinaryOp::Eq, "d", &ty, date, true).matches(&stats).unwrap()
        };
        assert!(matches(Value::DateDay(-1), true));
        assert!(!matches(Value::DateDay(-1), false));
        assert!(!matches(Value::DateDay(-2), true));
        assert!(!matches(Value::DateDay(1), true));
    }


    /// A page that a scoped reader's scan passes over holds no row that the reader may read, for every page of up to three
    /// labels, with a missing one, an empty one, and long ones that share the bytes that a bound keeps.

    #[tokio::test]
    async fn leaf_statistics_prune_tenants_and_units_but_zone_maps_only_prune_units() {
        use std::collections::BTreeSet;
        use rtdb_format::{
            batch::build_event_batch,
            event::{StoredEvent, StoredOperation},
            metadata::MetadataBuilder,
            zone_map::{PageZoneMap, derive_zone_map_salt},
        };
        use rtdb_plan::{ColumnId, Field, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
        use rtdb_storage_encoding::id::Iid;
        use {rtdb_storage_encoding::{id::TableRef, logical::{ListKind, LogicalType, ScalarType}}, rtdb_value::{time::Interval, timestamp::Timestamp}};

        let seed = rtdb_keys::memory::stats_seed();
        let salt = derive_zone_map_salt(&[0x55; 32]);
        let make_event = |id: u8, place: &[u8], units: &[&[u8]]| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([id; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                (TENANT.into(), Value::Binary(place.to_vec())),
                (COL_UNITS.into(), Value::list(units.iter().map(|u| Value::Binary(u.to_vec())).collect())),
            ])),
        };
        let put_fields = StructFields::from([
            (TENANT.into(), Value::Binary(Vec::new()).logical_type()),
            (COL_UNITS.into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
        ]);
        let ev_a = [make_event(1, b"place-a", &[b"unit-1"])];
        let ev_b = [make_event(2, b"place-b", &[b"unit-2", b"unit-3"])];
        let batch_a = build_event_batch(&ev_a, Some(put_fields.clone()), None).unwrap();
        let batch_b = build_event_batch(&ev_b, Some(put_fields), None).unwrap();

        let mut builder = MetadataBuilder::new(false, true, seed);
        let l0 = builder.write_leaf(&batch_a).unwrap();
        let l1 = builder.write_leaf(&batch_b).unwrap();
        builder.write_iid_branch([Some(l0), Some(l1), None, None]).unwrap();
        let (meta_file, _) = builder.finish(35 * 86_400_000_000).unwrap();
        let leaves: Vec<_> = meta_file.nodes().iter().filter_map(|n| match n {
            rtdb_format::metadata::MetadataNode::Leaf { columns, .. } => Some(columns.statistics().unwrap()),
            _ => None,
        }).collect();
        let zm_a = PageZoneMap::from_stored_events(&ev_a, &salt, None);
        let zm_b = PageZoneMap::from_stored_events(&ev_b, &salt, None);

        let place_col = Field {
            id: ColumnId(0), name: TENANT.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::Binary),
        };
        let units_col = Field {
            id: ColumnId(1), name: COL_UNITS.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) },
        };
        let make_scan = |predicates: Vec<Expr>| Scan {
            table: TableBinding::new(
                QualifiedTable { database: "db".into(), table: TableRef::new("app", "t") },
                None,
                StructFields::new(),
            ),
            columns: vec![place_col.clone(), units_col.clone()],
            nullness: BTreeSet::new(),
            includes_expired: false,
            access: ScanAccess::Full { claim: None },
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            predicates,
        };
        async fn eval_const(expr: &Expr) -> Result<Cow<'_, Value>> {
            let Expr::Literal(value) = expr else { unreachable!() };
            Ok(Cow::Borrowed(value))
        }

        for column in [SystemColumn::ValidFrom, SystemColumn::ValidTo, SystemColumn::SystemTo] {
            let field = Field { name: column.name().into(), data_type: column.logical_type().unwrap(), ..place_col.clone() };
            let edge = Expr::Literal(Value::instant(42, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC"));
            let mut scan = make_scan(vec![Expr::binary(BinaryOp::Eq, field.expression(), edge)]);
            scan.columns = vec![field];
            let test = PageTest::for_scan(&scan, seed, ZoneId::utc(), eval_const).await.unwrap();
            assert!(matches!(test, PageTest::Always));
        }

        let in_scan = make_scan(vec![Expr::In {
            expr: Box::new(place_col.expression()),
            values: vec![Expr::Literal(Value::Binary(b"place-b".to_vec())), Expr::Literal(Value::Binary(b"place-c".to_vec()))],
            negated: false,
        }]);
        let in_test = PageTest::for_scan(&in_scan, seed, ZoneId::utc(), eval_const).await.unwrap();
        assert!(!in_test.matches(&leaves[0]).unwrap());
        assert!(in_test.matches(&leaves[1]).unwrap());
        assert!(in_test.matches_zone_map(&zm_a, &salt));
        assert!(in_test.matches_zone_map(&zm_b, &salt));

        let gt_scan = make_scan(vec![Expr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(place_col.expression()),
            right: Box::new(Expr::Literal(Value::Binary(b"place-a".to_vec()))),
        }]);
        let gt_test = PageTest::for_scan(&gt_scan, seed, ZoneId::utc(), eval_const).await.unwrap();
        assert!(!gt_test.matches(&leaves[0]).unwrap());
        assert!(gt_test.matches(&leaves[1]).unwrap());
        assert!(gt_test.matches_zone_map(&zm_a, &salt));
        assert!(gt_test.matches_zone_map(&zm_b, &salt));

        let units_scan = make_scan(vec![Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(units_col.expression()),
            right: Box::new(Expr::Literal(Value::list(vec![
                Value::Binary(b"unit-2".to_vec()),
                Value::Binary(b"unit-3".to_vec()),
            ]))),
        }]);
        let units_test = PageTest::for_scan(&units_scan, seed, ZoneId::utc(), eval_const).await.unwrap();
        assert!(!units_test.matches(&leaves[0]).unwrap());
        assert!(units_test.matches(&leaves[1]).unwrap());
        assert!(!units_test.matches_zone_map(&zm_a, &salt));
        assert!(units_test.matches_zone_map(&zm_b, &salt));
    }
}
