//! Page metadata tests for a scan's comparisons between a column and a constant, after the reference's metadata selector,
//! together with scope-label and erasure-unit pruning tests over leaf statistics and `RTDBDIR3` zone maps.
//! A test that returns false proves that no row of the page satisfies the scan predicates or visibility scope.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_metadata_step;

use std::{convert::Infallible, future::Future, ops::Bound};
use rtdb_columnar::may_have_date64;

use rtdb_format::{
    bloom::{BLOOM_K, BloomFilter}, held::Held, metadata::{ColumnStatistics, LeafStatistics, byte_bounds_admit, byte_bounds_contain},
    trie::TemporalSummary, zone_map::{FLAG_HAS_UNLABELED_OR_CONTROL, FLAG_PLACE_LABELS, PageZoneMap},
};
use rtdb_schema_vocab::SystemColumn;
use rtdb_plan::{BinaryOp, Expr, Field, Scan, UnaryOp};
use rtdb_value::{
    error::Result,
    flat_truth::mirrored,
    id::StatsSeed,
    logical::{LogicalType, ScalarType},
    time::EventHeader,
    timestamp::Timestamp,
    truth::Relation,
    key_id::KeyId,
    value::Value,
    zone::{FixedOffset, ZoneId},
    zone_label::label_bit,
};

use self::page_metadata_step::{Clock, Side, Times};
use crate::{RowVisibility, page_skip::{Seen, SkipTest, all, any, holds_every_row, may_match, one_of}};

pub(crate) const COL_PLACE: &str = "_place";
pub(crate) const COL_UNITS: &str = "_units";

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

/// The test of one column.
pub enum ColumnTest {
    /// The closed range that holds every accepted number, date-time, time or duration on the summary's rounded scale.
    /// An `ordering` accepts values of other kinds too, because the engine orders kinds among themselves.
    Numeric { column: String, flavour: &'static str, least: f64, greatest: f64, ordering: bool, may_have_legacy_date64: bool },
    /// Ordered comparison `column op value` over a root byte-backed column's truncated prefix bounds.
    ByteRange { column: String, relation: Relation, value: Vec<u8> },
    /// Equality probe over a root byte-backed column's prefix bounds and Bloom filter.
    ByteEq { column: String, bytes: Vec<u8>, positions: [u32; BLOOM_K as usize] },
    /// Element equality probe over a root list/set column's byte-backed child summary (such as `_units`).
    ListElementByteEq {
        column: String,
        bytes: Vec<u8>,
        positions: [u32; BLOOM_K as usize],
        unit_digest: Option<[u8; 32]>,
    },
    Presence { column: String, leg: &'static str },
    /// The row has no value in the column.
    Missing { column: String },
}

impl PageTest {
    /// `seed` is the stats seed the scanned database's meta-file blooms were written under.
    /// `zone` is the session zone, in which the residual filter places a date or local timestamp beside a zoned one.
    pub async fn for_scan<'scan, F>(scan: &'scan Scan, seed: StatsSeed, zone: ZoneId, evaluate: impl Fn(&'scan Expr) -> F) -> Result<Self>
    where F: Future<Output = Result<Value>> {
        let mut tests = Vec::with_capacity(scan.predicates.len());
        for predicate in &scan.predicates { tests.push(Box::pin(Self::build(predicate, scan, seed, zone, &evaluate)).await?); }
        Ok(all(tests))
    }

    /// Builds a sound page-level pruning test from the partition scan's [`RowVisibility`].
    ///
    /// For restricted query scopes on governed tables, proves that a page contains at least one
    /// non-empty allowed label in the declared label column before decompressing the page.
    /// Returns [`PageTest::Always`] for ungoverned tables, unrestricted queries, and transaction
    /// decisions (which must fail with `ProtectedRowUnreadable` instead of skipping unreadable rows).
    pub fn for_visibility(visibility: &RowVisibility, seed: StatsSeed) -> Self {
        if visibility.is_hidden() {
            return Self::Never;
        }
        let Some((column, allowed)) = visibility.filter_labels() else {
            return Self::Always;
        };
        let allowed: Vec<&[u8]> = allowed.iter().map(Vec::as_slice).collect();
        // An empty label lets nobody read a row (`RowAccess::admits`).
        one_of(&allowed, |label| (!label.is_empty()).then(|| ColumnTest::ByteEq {
            column: column.to_owned(), bytes: label.to_vec(), positions: BloomFilter::byte_positions(label, seed),
        }))
    }

    async fn build<'scan, F>(expr: &'scan Expr, scan: &'scan Scan, seed: StatsSeed, zone: ZoneId, evaluate: &impl Fn(&'scan Expr) -> F) -> Result<Self>
    where F: Future<Output = Result<Value>> {
        if let Some(decided) = Self::constant(expr, evaluate).await { return Ok(decided); }
        match expr {
            Expr::Unary { op: UnaryOp::IsNull, expr } => Ok(Self::missing(tested_column(scan, expr))),
            Expr::In { expr, values, negated: false } => Self::member(tested_column(scan, expr), values, seed, zone, evaluate).await,
            Expr::Binary { op: op @ (BinaryOp::And | BinaryOp::Or), left, right } => {
                let left = Box::pin(Self::build(left, scan, seed, zone, evaluate)).await?;
                let right = Box::pin(Self::build(right, scan, seed, zone, evaluate)).await?;
                let both = vec![left, right];
                Ok(if *op == BinaryOp::And { all(both) } else { any(both) })
            }
            Expr::Binary { op, left, right } if is_ordering(*op) => Self::sided(*op, left, right, scan, seed, zone, evaluate).await,
            _ => Ok(Self::Always),
        }
    }

    /// The test of a comparison between constants, or `None` for any other predicate. A comparison that fails is left to the
    /// rows, since a table without rows never makes it.
    async fn constant<'scan, F>(expr: &'scan Expr, evaluate: &impl Fn(&'scan Expr) -> F) -> Option<Self>
    where F: Future<Output = Result<Value>> {
        if !compares_constants(expr) { return None; }
        let truth = match evaluate(expr).await {
            Ok(value) => Some(matches!(value, Value::Bool(true))),
            Err(_) => None,
        };
        Some(if page_metadata_step::leaves_rows(truth) { Self::Always } else { Self::Never })
    }

    /// The test of `column IS NULL`.
    fn missing(column: Option<&Field>) -> Self {
        match column {
            Some(column) if page_counts_nulls(column) => Self::Column(ColumnTest::Missing { column: column.name.clone() }),
            _ => Self::Always,
        }
    }

    /// The test of `column IN (values)`.
    async fn member<'scan, F>(
        column: Option<&'scan Field>, values: &'scan [Expr], seed: StatsSeed, zone: ZoneId, evaluate: &impl Fn(&'scan Expr) -> F,
    ) -> Result<Self>
    where F: Future<Output = Result<Value>> {
        let Some(column) = column else { return Ok(Self::Always) };
        if !values.iter().all(is_constant) { return Ok(Self::Always); }
        let mut tests = Vec::with_capacity(values.len());
        for item in values {
            let value = evaluate(item).await?;
            if matches!(value, Value::Null | Value::Undefined) {
                tests.push(Self::Never);
            } else {
                tests.push(Self::comparison(BinaryOp::Eq, Compared::of(column, zone), value, true, seed)?);
            }
        }
        Ok(any(tests))
    }

    /// The test of `left op right`, where one of them is a column and the other a constant.
    async fn sided<'scan, F>(
        op: BinaryOp, left: &'scan Expr, right: &'scan Expr, scan: &'scan Scan, seed: StatsSeed, zone: ZoneId,
        evaluate: &impl Fn(&'scan Expr) -> F,
    ) -> Result<Self>
    where F: Future<Output = Result<Value>> {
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
    fn comparison(op: BinaryOp, compared: Compared<'_>, value: Value, column_first: bool, seed: StatsSeed) -> Result<Self> {
        // The summary of a page says nothing against `<>`.
        let Some(relation) = op.relation().filter(|relation| *relation != Relation::NotEq) else { return Ok(Self::Always) };
        let relation = if column_first { relation } else { mirrored(relation) };
        if relation != Relation::Eq { return Ok(Self::ordered(relation, compared, value)); }
        Ok(match &value {
            // A URI equals every other spelling of itself, and the page records spellings.
            Value::Uri(_) => Self::Always,
            Value::List(items) | Value::FixedSizeList(items) =>
                Self::elements(compared.name, items.iter(), seed)?,
            value => Self::equal(compared, value, seed)?,
        })
    }

    /// The test of `column relation value`, where the relation is not equality.
    fn ordered(relation: Relation, compared: Compared<'_>, value: Value) -> Self {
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
                column, bytes: bytes.to_vec(), positions: BloomFilter::byte_value_positions(value, seed)?,
            }),
            (None, Some(leg)) => Self::Column(ColumnTest::Presence { column, leg }),
            (None, None) => Self::numeric(Relation::Eq, compared, value),
        })
    }

    /// The test of a column that equals a list of these `items`, or holds each of them.
    fn elements(column: &str, items: impl Iterator<Item = impl AsRef<Value>>, seed: StatsSeed) -> Result<Self> {
        let is_units = column == COL_UNITS;
        let mut tests = Vec::new();
        for item in items {
            let item = item.as_ref();
            if matches!(item, Value::Uri(_)) { continue; }
            let Some(bytes) = byte_slice(item) else { continue };
            tests.push(Self::Column(ColumnTest::ListElementByteEq {
                column: column.to_owned(),
                bytes: bytes.to_vec(),
                positions: BloomFilter::byte_value_positions(item, seed)?,
                unit_digest: (is_units && matches!(item, Value::Binary(_))).then(|| KeyId::of(bytes).0),
            }));
        }
        Ok(all(tests))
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

impl ColumnTest {
    /// What the page's `columns` say to this test.
    fn seen<'page>(&self, columns: &'page LeafStatistics<'_>) -> Seen<ColumnStatistics<'page>> {
        let root = columns.root_column(self.column());
        let holds_beside = |flavour: &str| root.is_some_and(|column| !column.holds_only(flavour));
        let (column, beside) = match self {
            Self::Missing { .. } => return missing_of(columns, root),
            Self::Numeric { flavour, ordering, .. } => (root, *ordering && holds_beside(flavour)),
            Self::ByteRange { .. } => (root, holds_beside("bytes")),
            Self::ListElementByteEq { column, .. } => {
                let element = columns.list_element_column(column);
                (element.or(root), element.is_none())
            }
            Self::ByteEq { .. } | Self::Presence { .. } => (root, false),
        };
        let empty = page_metadata_step::holds_nothing(Some(root.is_some()), root.and_then(|column| column.count()));
        Seen { summarized: !columns.is_empty(), column, empty, beside }
    }

    /// The name of the tested column.
    fn column(&self) -> &str {
        let (Self::Numeric { column, .. } | Self::ByteRange { column, .. } | Self::ByteEq { column, .. }
            | Self::ListElementByteEq { column, .. } | Self::Presence { column, .. } | Self::Missing { column }) = self;
        column
    }

    /// Whether the values of the tested kind that `column` summarizes may satisfy this test.
    fn meets(&self, column: ColumnStatistics<'_>) -> Result<bool> {
        Ok(match self {
            Self::Numeric { flavour, least, greatest, may_have_legacy_date64, .. } => {
                let held = numeric_held(column, flavour, *may_have_legacy_date64);
                // Even distinct i64s can round to the same f64. The residual owns strictness.
                held.may_meet(Bound::Included(*least), Bound::Included(*greatest))
            }
            Self::ByteRange { relation, value, .. } => may_hold_ordered(column, *relation, value),
            Self::ByteEq { bytes, positions, .. } | Self::ListElementByteEq { bytes, positions, .. } =>
                may_hold_bytes(column, bytes, positions)?,
            Self::Presence { leg, .. } => column.may_hold(leg),
            Self::Missing { .. } => true,
        })
    }

    fn meets_zone_map(&self, zm: &PageZoneMap, salt: &[u8; 32]) -> bool {
        match self {
            Self::ByteEq { column, bytes, .. } if labels_cover(column, zm) =>
                page_metadata_step::may_hold_label(bytes.len(), zm.label_bloom_or_bitset & label_bit(salt, bytes)),
            Self::ListElementByteEq { column, unit_digest: Some(digest), .. } if column == COL_UNITS => {
                zm.may_contain_any_erasure_unit(salt, &[*digest])
            }
            Self::Numeric { .. } | Self::ByteRange { .. } | Self::ByteEq { .. } | Self::ListElementByteEq { .. }
                | Self::Presence { .. } | Self::Missing { .. } => true,
        }
    }
}

/// Whether the labels of `zm` are those of `column`, for every row of the page.
fn labels_cover(column: &str, zm: &PageZoneMap) -> bool {
    page_metadata_step::labels_cover(
        column == COL_PLACE, (zm.flags & FLAG_PLACE_LABELS) != 0, (zm.flags & FLAG_HAS_UNLABELED_OR_CONTROL) != 0,
    )
}

fn is_constant(expr: &Expr) -> bool { matches!(expr, Expr::Literal(_) | Expr::Parameter { .. }) }

fn is_ordering(op: BinaryOp) -> bool {
    matches!(op, BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq)
}

fn compares_constants(expr: &Expr) -> bool {
    match expr {
        Expr::Binary { op, left, right } => is_ordering(*op) && is_constant(left) && is_constant(right),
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
        Value::F32(v) => f64::from(*v),
        Value::F64(v) => *v,
        _ => return None,
    })
}

fn time_double(value: &Value) -> Option<(&'static str, f64)> {
    let per_second = |unit: rtdb_value::logical::TimeUnit| unit.units_per_second() as f64;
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

/// The one column of which the scan keeps only the rows with a value, where the counts of a page speak of its nulls.
fn required_column(scan: &Scan) -> Option<&Field> {
    let [Expr::Unary { op: UnaryOp::IsNotNull, expr }] = scan.predicates.as_slice() else { return None };
    let Expr::Column { id, .. } = expr.as_ref() else { return None };
    let mut fields = scan.columns.iter().filter(|field| field.id == *id);
    let (Some(field), None) = (fields.next(), fields.next()) else { return None };
    page_counts_nulls(field).then_some(field)
}

pub fn may_satisfy_not_null(scan: &Scan, columns: &rtdb_format::metadata::LeafStatistics<'_>) -> bool {
    if rtdb_buggify::buggify!("query_scan.page_metadata.bypass_not_null_prune", 120_000) {
        return true;
    }
    let Some(field) = required_column(scan) else { return true };
    let mut matching = columns.named(&field.name).filter(|column| page_metadata_step::may_be_root(column.flag("root-col?")));
    let (Some(column), None) = (matching.next(), matching.next()) else {
        return true;
    };
    let empty = page_metadata_step::holds_nothing(column.flag("root-col?"), column.count());
    let Ok(kept) = may_match(
        &SkipTest::Column(()),
        |()| Seen { summarized: true, column: Some(()), empty, beside: true },
        |(), ()| Ok::<_, Infallible>(true),
    );
    kept
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::metadata::{BYTE_BOUND_PREFIX, LeafColumns};
    use rtdb_value::{id::Keyword, ordered::StructFields};

    fn comparison(op: BinaryOp, name: &str, data_type: &LogicalType, value: Value, column_first: bool) -> PageTest {
        PageTest::comparison(op, Compared { name, data_type, zone: ZoneId::utc() }, value, column_first,
            rtdb_keys::memory::stats_seed()).unwrap()
    }

    /// The page test's verdict on one page of `cells`, beside the engine's own verdict on each of them.
    fn verdicts(op: BinaryOp, cells: &[Value], value: &Value, zone: ZoneId) -> (bool, bool) {
        use rtdb_value::order::{OrderKey, compare_predicate_values};
        let ty = LogicalType::from_legs(cells.iter().flat_map(|cell| cell.logical_type().legs()));
        let field = rtdb_columnar::to_field("x", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, cells).unwrap();
        let mut columns = Vec::new();
        let seed = rtdb_keys::memory::stats_seed();
        rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, true, seed, &mut columns).unwrap();
        let page = LeafColumns::new(columns);
        let kept = PageTest::comparison(op, Compared { name: "x", data_type: &ty, zone }, value.clone(), true, seed).unwrap()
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
        use rtdb_value::logical::TimeUnit::{Microsecond, Nanosecond, Second};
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
        use rtdb_value::id::TableRef;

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
            let evaluate = |expr: &Expr| {
                let value = match expr {
                    Expr::Literal(value) => value.clone(),
                    Expr::Binary { left, right, .. } => Value::Bool(left == right),
                    other => panic!("{other:?}"),
                };
                async move { Ok(value) }
            };
            let test = PageTest::for_scan(&scan, seed, ZoneId::utc(), evaluate).await.unwrap();
            assert_eq!(test.matches(&summary(&cells).statistics().unwrap()).unwrap(), kept, "{cells:?} = {wanted}");
        }
    }

    #[test]
    fn a_page_of_narrow_floats_decimals_times_or_durations_is_never_excluded_wrongly() {
        use rtdb_value::{decimal_text::DecimalValue, logical::TimeUnit::{Millisecond, Nanosecond, Second}};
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
        use rtdb_value::logical::TimeUnit::{Microsecond, Nanosecond, Second};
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

    #[test]
    fn byte_equality_probes_match_persisted_column_blooms() {
        let empty = BloomFilter::default().to_bytes().unwrap();
        let miss = LeafColumns::new(vec![byte_statistics("payload", Some(empty))]);
        for value in [
            Value::Utf8("café".into()),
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

    #[test]
    fn visibility_page_test_prunes_unreadable_labels_on_l0_bounds_and_l1_blooms_without_false_negatives() {
        use std::collections::{BTreeMap, BTreeSet};
        use rtdb_fold_persisted::{live::LiveIndex, snapshot::Snapshot};
        use {rtdb_value::id::TableRef, rtdb_domain::scope::{ScopeGrant, StatementScope, ScopeFilter}};

        let seed = rtdb_keys::memory::stats_seed();
        let table = TableRef::new("app", "docs");
        let governed_snapshot = Snapshot::new(
            std::sync::Arc::default(),
            std::sync::Arc::default(),
            std::sync::Arc::new(LiveIndex::new(None, Default::default())),
            rtdb_keys::memory::lineage_keys(),
        ).with_label_columns(BTreeMap::from([(table.clone(), COL_PLACE.to_owned())]));
        let ungoverned_snapshot = Snapshot::new(
            std::sync::Arc::default(),
            std::sync::Arc::default(),
            std::sync::Arc::new(LiveIndex::new(None, Default::default())),
            rtdb_keys::memory::lineage_keys(),
        );

        let build_leaf = |places: &[&[u8]], calculate_blooms: bool| -> LeafColumns {
            let values: Vec<Value> = places.iter().map(|p| Value::Binary(p.to_vec())).collect();
            let ty = Value::Binary(Vec::new()).logical_type();
            let field = rtdb_columnar::to_field(COL_PLACE, &ty).unwrap();
            let array = rtdb_columnar::build_array(&ty, &values).unwrap();
            let mut columns = Vec::new();
            rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, calculate_blooms, seed, &mut columns).unwrap();
            LeafColumns::new(columns)
        };

        let scoped = |allowed: &[&[u8]]| -> RowVisibility {
            let read: BTreeSet<Vec<u8>> = allowed.iter().map(|l| l.to_vec()).collect();
            RowVisibility::for_partition(
                &governed_snapshot,
                &table,
                &StatementScope::from(ScopeFilter::scoped(ScopeGrant { read, write: BTreeSet::new() })),
            )
        };

        let only_b_l0 = build_leaf(&[b"tenant-b"], false);
        let only_b_l1 = build_leaf(&[b"tenant-b"], true);
        let bracket_ac_l0 = build_leaf(&[b"tenant-a", b"tenant-c"], false);
        let bracket_ac_l1 = build_leaf(&[b"tenant-a", b"tenant-c"], true);
        let mixed_ab_l0 = build_leaf(&[b"tenant-a", b"tenant-b"], false);
        let mixed_ab_l1 = build_leaf(&[b"tenant-a", b"tenant-b"], true);
        let long_label = vec![b'x'; BYTE_BOUND_PREFIX + 12];
        let long_l0 = build_leaf(&[long_label.as_slice()], false);
        let long_l1 = build_leaf(&[long_label.as_slice()], true);
        let empty_summary = LeafColumns::new(vec![]);
        let legacy_no_bounds_no_bloom = LeafColumns::new(vec![byte_statistics(COL_PLACE, None)]);

        // Scoped to tenant-a: skips only_b on BOTH L0 (byte_bounds) and L1 (bounds+bloom).
        let test_a = PageTest::for_visibility(&scoped(&[b"tenant-a"]), seed);
        assert!(!test_a.matches(&only_b_l0.statistics().unwrap()).unwrap());
        assert!(!test_a.matches(&only_b_l1.statistics().unwrap()).unwrap());
        assert!(test_a.matches(&mixed_ab_l0.statistics().unwrap()).unwrap());
        assert!(test_a.matches(&mixed_ab_l1.statistics().unwrap()).unwrap());
        assert!(test_a.matches(&empty_summary.statistics().unwrap()).unwrap());
        assert!(test_a.matches(&legacy_no_bounds_no_bloom.statistics().unwrap()).unwrap());

        // Scoped to tenant-b against [tenant-a, tenant-c]: L0 conservatively keeps (in range), L1 prunes via bloom.
        let test_b = PageTest::for_visibility(&scoped(&[b"tenant-b"]), seed);
        assert!(test_b.matches(&bracket_ac_l0.statistics().unwrap()).unwrap());
        assert!(!test_b.matches(&bracket_ac_l1.statistics().unwrap()).unwrap());

        // Long (> BYTE_BOUND_PREFIX) label never false-negatives on L0 or L1.
        let test_long = PageTest::for_visibility(&scoped(&[long_label.as_slice()]), seed);
        assert!(test_long.matches(&long_l0.statistics().unwrap()).unwrap());
        assert!(test_long.matches(&long_l1.statistics().unwrap()).unwrap());

        // Empty allowed set and PublicOnly on governed table yield Never.
        assert!(!PageTest::for_visibility(&scoped(&[]), seed).matches(&only_b_l0.statistics().unwrap()).unwrap());
        assert!(!PageTest::for_visibility(&scoped(&[b""]), seed).matches(&only_b_l0.statistics().unwrap()).unwrap());
        let public_vis = RowVisibility::for_partition(&governed_snapshot, &table, &StatementScope::from(ScopeFilter::PublicOnly));
        assert!(!PageTest::for_visibility(&public_vis, seed).matches(&only_b_l0.statistics().unwrap()).unwrap());

        // Decision visibility NEVER prunes unreadable labels (must surface ProtectedRowUnreadable).
        let decision = ScopeFilter::scoped(ScopeGrant {
            read: BTreeSet::from([b"tenant-a".to_vec()]),
            write: BTreeSet::new(),
        }).for_decision();
        let decision_vis = RowVisibility::for_partition(&governed_snapshot, &table, &StatementScope::from(decision));
        assert!(PageTest::for_visibility(&decision_vis, seed).matches(&only_b_l1.statistics().unwrap()).unwrap());

        // Unrestricted and ungoverned tables never prune via visibility.
        let unres_vis = RowVisibility::for_partition(&governed_snapshot, &table, &StatementScope::from(ScopeFilter::Unrestricted));
        let ungov_vis = RowVisibility::for_partition(
            &ungoverned_snapshot,
            &table,
            &StatementScope::from(ScopeFilter::scoped(ScopeGrant::default())),
        );
        assert!(PageTest::for_visibility(&unres_vis, seed).matches(&only_b_l1.statistics().unwrap()).unwrap());
        assert!(PageTest::for_visibility(&ungov_vis, seed).matches(&only_b_l1.statistics().unwrap()).unwrap());
    }

    /// A page that a scoped reader's scan passes over holds no row that the reader may read, for every page of up to three
    /// labels, with a missing one, an empty one, and long ones that share the bytes that a bound keeps.
    #[test]
    fn a_page_skipped_for_its_labels_holds_no_row_that_the_reader_may_read() {
        use rtdb_fold_persisted::{live::LiveIndex, snapshot::Snapshot};
        use {rtdb_value::id::TableRef, rtdb_domain::scope::{ScopeGrant, StatementScope, ScopeFilter, RowAccess}};
        use std::collections::{BTreeMap, BTreeSet};

        let seed = rtdb_keys::memory::stats_seed();
        let table = TableRef::new("public", "docs");
        let snapshot = Snapshot::new(
            std::sync::Arc::default(), std::sync::Arc::default(), std::sync::Arc::new(LiveIndex::new(None, Default::default())),
            rtdb_keys::memory::lineage_keys(),
        ).with_label_columns(BTreeMap::from([(table.clone(), COL_PLACE.to_owned())]));
        let long = |last: u8| [vec![b'x'; BYTE_BOUND_PREFIX], vec![last; 3]].concat();
        let labels = [None, Some(Vec::new()), Some(b"a".to_vec()), Some(b"b".to_vec()), Some(vec![255; BYTE_BOUND_PREFIX + 1]), Some(long(1)), Some(long(2))];
        let ty = Value::Binary(Vec::new()).logical_type().maybe();
        let field = rtdb_columnar::to_field(COL_PLACE, &ty).unwrap();
        let allowed: Vec<BTreeSet<Vec<u8>>> = labels.iter().flatten().flat_map(|first| {
            labels.iter().flatten().map(move |second| BTreeSet::from([first.clone(), second.clone()]))
        }).chain([BTreeSet::new()]).collect();
        let mut skipped = 0;
        for at in 0..labels.len().pow(3) {
            let page = [at % labels.len(), at / labels.len() % labels.len(), at / labels.len().pow(2)].map(|label| labels[label].clone());
            let cells: Vec<Value> = page.iter().map(|label| label.clone().map_or(Value::Null, Value::Binary)).collect();
            let array = rtdb_columnar::build_array(&ty, &cells).unwrap();
            for blooms in [false, true] {
                let mut columns = Vec::new();
                rtdb_format::metadata::column_metadata(&field, array.as_ref(), true, blooms, seed, &mut columns).unwrap();
                let leaf = LeafColumns::new(columns);
                for read in &allowed {
                    let scope = ScopeFilter::scoped(ScopeGrant { read: read.clone(), write: BTreeSet::new() });
                    let visibility = RowVisibility::for_partition(&snapshot, &table, &StatementScope::from(scope));
                    let read_page = PageTest::for_visibility(&visibility, seed).matches(&leaf.statistics().unwrap()).unwrap();
                    let shows = page.iter().any(|label| RowAccess::Labels(read).admits(label.as_deref()));
                    assert!(read_page || !shows, "{page:?} {read:?} {blooms}");
                    skipped += usize::from(!read_page);
                }
            }
        }
        assert!(skipped > 0);
    }

    #[tokio::test]
    async fn place_in_range_and_units_predicates_prune_leaf_statistics_and_zone_maps_soundly() {
        use std::collections::BTreeSet;
        use rtdb_format::{
            batch::build_event_batch,
            event::{StoredEvent, StoredOperation},
            metadata::MetadataBuilder,
            zone_map::{PageZoneMap, derive_zone_map_salt},
        };
        use rtdb_plan::{ColumnId, Field, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
        use rtdb_value::{
            id::{Iid, TableRef},
            logical::{ListKind, LogicalType, ScalarType},
            time::Interval,
            timestamp::Timestamp,
        };

        let seed = rtdb_keys::memory::stats_seed();
        let salt = derive_zone_map_salt(&[0x55; 32]);
        let make_event = |id: u8, place: &[u8], units: &[&[u8]]| StoredEvent {
            admission: None, position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([id; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                (COL_PLACE.into(), Value::Binary(place.to_vec())),
                (COL_UNITS.into(), Value::list(units.iter().map(|u| Value::Binary(u.to_vec())).collect())),
            ])),
        };
        let put_fields = StructFields::from([
            (COL_PLACE.into(), Value::Binary(Vec::new()).logical_type()),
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
            id: ColumnId(0), name: COL_PLACE.into(), qualifier: None, qualified_only: false, unnamed: false,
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
        let eval_const = |expr: &Expr| {
            let val = match expr { Expr::Literal(v) => v.clone(), _ => Value::Null };
            async move { Ok(val) }
        };

        for column in [SystemColumn::ValidFrom, SystemColumn::ValidTo, SystemColumn::SystemTo] {
            let field = Field { name: column.name().into(), data_type: column.logical_type().unwrap(), ..place_col.clone() };
            let edge = Expr::Literal(Value::instant(42, rtdb_value::logical::TimeUnit::Microsecond, "UTC"));
            let mut scan = make_scan(vec![Expr::binary(BinaryOp::Eq, field.expression(), edge)]);
            scan.columns = vec![field];
            let test = PageTest::for_scan(&scan, seed, ZoneId::utc(), eval_const).await.unwrap();
            assert!(matches!(test, PageTest::Always));
        }

        // 1. `_place IN (b"place-b", b"place-c")` prunes page A, keeps page B (both LeafStatistics and PageZoneMap).
        let in_scan = make_scan(vec![Expr::In {
            expr: Box::new(place_col.expression()),
            values: vec![Expr::Literal(Value::Binary(b"place-b".to_vec())), Expr::Literal(Value::Binary(b"place-c".to_vec()))],
            negated: false,
        }]);
        let in_test = PageTest::for_scan(&in_scan, seed, ZoneId::utc(), eval_const).await.unwrap();
        assert!(!in_test.matches(&leaves[0]).unwrap());
        assert!(in_test.matches(&leaves[1]).unwrap());
        assert!(!in_test.matches_zone_map(&zm_a, &salt));
        assert!(in_test.matches_zone_map(&zm_b, &salt));

        // 2. `_place > b"place-a"` prunes page A, keeps page B.
        let gt_scan = make_scan(vec![Expr::Binary {
            op: BinaryOp::Gt,
            left: Box::new(place_col.expression()),
            right: Box::new(Expr::Literal(Value::Binary(b"place-a".to_vec()))),
        }]);
        let gt_test = PageTest::for_scan(&gt_scan, seed, ZoneId::utc(), eval_const).await.unwrap();
        assert!(!gt_test.matches(&leaves[0]).unwrap());
        assert!(gt_test.matches(&leaves[1]).unwrap());

        // 3. `_units = [b"unit-2", b"unit-3"]` prunes page A via ListElementByteEq + PageZoneMap, keeps page B.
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
