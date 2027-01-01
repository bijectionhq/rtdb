#[cfg(verus_keep_ghost)]
use vstd::prelude::verus_spec;
use crate::relation_step::{ApplyLayout, OutputError, ScalarShape, ModifierError};
use crate::node_walk::ChildInputs;
use crate::relation_step::{self, ApplyKindTag, ApplySchemaMode};
use crate::{ColumnId, Expr, Field, Schema, TableBinding};
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod relation_node;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TemporalFilter {
    Default,
    All,
    At(Box<Expr>),
    FromTo { from: Box<Expr>, to: Box<Expr> },
    Between { from: Box<Expr>, to: Box<Expr> },
}

impl TemporalFilter {
    /// Whether a bound is volatile. Every partition, and the write of the rows that a scan selects, evaluates the bounds for
    /// itself, so such a bound would name several periods.
    pub fn is_drawn(&self) -> bool {
        match self {
            Self::Default | Self::All => false,
            Self::At(at) => at.is_volatile(),
            Self::FromTo { from, to } | Self::Between { from, to } => from.is_volatile() || to.is_volatile(),
        }
    }

    pub fn expressions(&self) -> Vec<&Expr> {
        match self { Self::At(at) => vec![at.as_ref()], Self::FromTo { from, to } | Self::Between { from, to } => vec![from.as_ref(), to.as_ref()], _ => vec![] }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Scan {
    pub table: TableBinding,
    pub columns: Vec<Field>,
    pub valid_time: TemporalFilter,
    pub system_time: TemporalFilter,
    pub clamp_valid_time: bool,
    pub access: ScanAccess,
    #[serde(default)]
    pub predicates: Vec<Expr>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub nullness: BTreeSet<ColumnId>,
    /// Whether the scan also yields rows whose `_expires` has passed at its cut, and versions that ended at or below the
    /// history floor and are still stored. Only `ERASE` sets it: an erase must reach every stored version, and a query or
    /// another write reads both as absent.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub includes_expired: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ScanAccess {
    Full {
        #[serde(default)]
        claim: Option<Box<crate::AccessClaim>>,
    },
    Points {
        iids: BTreeSet<Iid>,
        #[serde(default)]
        claim: Option<Box<crate::AccessClaim>>,
    },
}

impl Default for ScanAccess {
    fn default() -> Self { Self::Full { claim: None } }
}

impl ScanAccess {
    pub fn from_points(iids: Option<BTreeSet<Iid>>) -> Self {
        match iids {
            Some(iids) => Self::Points { iids, claim: None },
            None => Self::default(),
        }
    }

    pub fn points(&self) -> Option<&BTreeSet<Iid>> {
        match self {
            Self::Points { iids, .. } => Some(iids),
            Self::Full { .. } => None,
        }
    }

    pub fn restrict(&mut self, iids: BTreeSet<Iid>) {
        match self {
            Self::Points { iids: current, .. } => *current = iids,
            Self::Full { claim } => *self = Self::Points { iids, claim: claim.take() },
        }
    }

    pub fn claim(&self) -> Option<&crate::AccessClaim> {
        match self {
            Self::Full { claim } | Self::Points { claim, .. } => claim.as_deref(),
        }
    }

    pub fn claim_mut(&mut self) -> Option<&mut crate::AccessClaim> {
        match self {
            Self::Full { claim } | Self::Points { claim, .. } => claim.as_deref_mut(),
        }
    }

    pub fn set_claim(&mut self, next: Option<crate::AccessClaim>) {
        let slot = match self {
            Self::Full { claim } | Self::Points { claim, .. } => claim,
        };
        *slot = next.map(Box::new);
    }

    /// Whether the scan reads with no side-index claim.
    pub fn is_plain(&self) -> bool { self.claim().is_none() }
}

/// Serializes a search analyzer as its name.
pub(crate) mod analyzer_name {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(crate) fn serialize<S: Serializer>(analyzer: &rtdb_text::Analyzer, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(analyzer.name())
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<rtdb_text::Analyzer, D::Error> {
        let name = String::deserialize(deserializer)?;
        rtdb_text::Analyzer::parse(&name).ok_or_else(|| D::Error::custom(format!("unknown search analyzer {name}")))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NamedExpr { pub field: Field, pub expr: Expr }

impl NamedExpr {
    /// This output copies one input slot without evaluating a scalar.
    pub fn is_positional(&self) -> bool { self.expr.direct_column_id().is_some() }
}

pub fn unnest_element_type(ty: &LogicalType) -> LogicalType {
    let types = ty.legs().into_iter().filter_map(|ty| match ty {
        LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List | rtdb_storage_encoding::logical::ListKind::Set | rtdb_storage_encoding::logical::ListKind::FixedSizeList(_), element } => Some(*element),
        _ => None,
    }).collect::<Vec<_>>();
    if types.is_empty() { LogicalType::Null } else { LogicalType::join_all(&types) }
}

pub type MaterializedBinding = relation_node::MaterializedBinding<Relation>;

pub use crate::join_push::JoinKind;
use crate::join_push::extends_side;

impl JoinKind {
    /// The columns this join emits, nullable on a side that it extends with NULL.
    pub fn result_schema(self, left: &Schema, right: &Schema) -> Result<Schema> {
        if matches!(self, Self::Semi | Self::Anti) { return Ok(left.clone()); }
        let side = |schema: &Schema, is_left| if extends_side(self, is_left) { schema.nullable() } else { Ok(schema.clone()) };
        side(left, true)?.concat(&side(right, false)?)
    }
}

pub use crate::apply_push::ApplyKind;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    kind is Inner ==> out is Inner,
    kind is Left ==> out is Left,
    kind is LeftUnnest ==> out is LeftUnnest,
    kind is Single ==> out is Single,
    kind is Semi ==> out is Semi,
    kind is Anti ==> out is Anti,
    kind is Mark ==> out is Mark,
    kind is Scalar ==> out is Scalar,
    kind is Exists ==> out is Exists,
    kind is Pull ==> out is Pull,
    kind is PullMany ==> out is PullMany,
))]
fn apply_kind_tag(kind: ApplyKind) -> ApplyKindTag {
    match kind {
        ApplyKind::Inner => ApplyKindTag::Inner,
        ApplyKind::Left => ApplyKindTag::Left,
        ApplyKind::LeftUnnest => ApplyKindTag::LeftUnnest,
        ApplyKind::Single => ApplyKindTag::Single,
        ApplyKind::Semi => ApplyKindTag::Semi,
        ApplyKind::Anti => ApplyKindTag::Anti,
        ApplyKind::Mark => ApplyKindTag::Mark,
        ApplyKind::Scalar => ApplyKindTag::Scalar,
        ApplyKind::Exists => ApplyKindTag::Exists,
        ApplyKind::Pull => ApplyKindTag::Pull,
        ApplyKind::PullMany => ApplyKindTag::PullMany,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    mode is UnexpectedOutput ==> out == core::result::Result::Err(OutputError::Unexpected),
    mode is MissingOutput ==> out == core::result::Result::Err(OutputError::Missing),
    mode is RelationalConcat ==> out == core::result::Result::Ok(ApplyLayout::Concat),
    mode is RelationalNullableRight ==> out == core::result::Result::Ok(ApplyLayout::Nullable),
    mode is RelationalInputOnly ==> out == core::result::Result::Ok(ApplyLayout::Input),
    mode is ScalarMark ==> out == match field {
        Some(f) => core::result::Result::Ok(ApplyLayout::Append(f, ScalarShape::Column(true))),
        None => core::result::Result::Err(OutputError::Missing),
    },
    mode is ScalarSingle ==> out == match field {
        Some(f) => core::result::Result::Ok(ApplyLayout::Append(f, ScalarShape::Column(false))),
        None => core::result::Result::Err(OutputError::Missing),
    },
    mode is ScalarExists ==> out == match field {
        Some(f) => core::result::Result::Ok(ApplyLayout::Append(f, ScalarShape::Exists)),
        None => core::result::Result::Err(OutputError::Missing),
    },
    mode is ScalarPull ==> out == match field {
        Some(f) => core::result::Result::Ok(ApplyLayout::Append(f, ScalarShape::Document(false))),
        None => core::result::Result::Err(OutputError::Missing),
    },
    mode is ScalarPullMany ==> out == match field {
        Some(f) => core::result::Result::Ok(ApplyLayout::Append(f, ScalarShape::Document(true))),
        None => core::result::Result::Err(OutputError::Missing),
    },
))]
fn apply_scalar_kind_tag<T>(mode: ApplySchemaMode, field: Option<T>) -> core::result::Result<ApplyLayout<T>, OutputError> {
    let shape = match mode {
        ApplySchemaMode::UnexpectedOutput => return Err(OutputError::Unexpected),
        ApplySchemaMode::MissingOutput => return Err(OutputError::Missing),
        ApplySchemaMode::RelationalConcat => return Ok(ApplyLayout::Concat),
        ApplySchemaMode::RelationalNullableRight => return Ok(ApplyLayout::Nullable),
        ApplySchemaMode::RelationalInputOnly => return Ok(ApplyLayout::Input),
        ApplySchemaMode::ScalarMark => ScalarShape::Column(true),
        ApplySchemaMode::ScalarSingle => ScalarShape::Column(false),
        ApplySchemaMode::ScalarExists => ScalarShape::Exists,
        ApplySchemaMode::ScalarPull => ScalarShape::Document(false),
        ApplySchemaMode::ScalarPullMany => ScalarShape::Document(true),
    };
    match field {
        Some(f) => Ok(ApplyLayout::Append(f, shape)),
        None => Err(OutputError::Missing),
    }
}

fn apply_mark_or_scalar_type(is_mark: bool, dependent: &Schema) -> Result<LogicalType> {
    let Some(field) = dependent.fields().first().filter(|_| relation_step::apply_single_dependent_column_valid(dependent.len())) else {
        return Err(Anomaly::from_code(crate::errors::INVALID_RELATION, "Mark and scalar apply require one dependent column"));
    };
    if !relation_step::mark_column_valid(is_mark, boolean_or_null(&field.data_type)) {
        return Err(Anomaly::from_code(crate::errors::INVALID_RELATION, "Mark apply requires a Boolean or null dependent column"));
    }
    Ok(if is_mark { LogicalType::Scalar(ScalarType::Bool) } else { field.data_type.clone() }.maybe())
}

fn apply_scalar_data_type(mode: ScalarShape, dependent: &Schema) -> Result<LogicalType> {
    match mode {
        ScalarShape::Column(mark) => apply_mark_or_scalar_type(mark, dependent),
        ScalarShape::Exists => Ok(LogicalType::Scalar(ScalarType::Bool)),
        ScalarShape::Document(many) => {
            let document = LogicalType::Struct(dependent.fields().iter().map(|field| (field.name.clone(), field.data_type.clone())).collect());
            Ok(if many { LogicalType::list(document) } else { document }.maybe())
        }
    }
}

impl ApplyKind {
    pub fn result_schema(self, input: &Schema, dependent: &Schema, output: Option<&Field>) -> Result<Schema> {
        let invalid = |message| Anomaly::from_code(crate::errors::INVALID_RELATION, message);
        let mode = relation_step::classify_apply_schema(apply_kind_tag(self), output.is_some());
        let layout = apply_scalar_kind_tag(mode, output).map_err(|error| invalid(apply_output_error(error)))?;
        match layout {
            ApplyLayout::Concat => input.concat(dependent),
            ApplyLayout::Nullable => input.concat(&dependent.nullable()?),
            ApplyLayout::Input => Ok(input.clone()),
            ApplyLayout::Append(field, shape) => append_apply_field(input, dependent, field, shape),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SetOperator { Union, Intersect, Except }

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum OrdinalityScope { #[default] Page, Relation }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SortExpr { pub expr: Expr, pub descending: bool, pub nulls_first: bool }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aggregate_op;
pub use aggregate_op::{AggregateOp, PercentileKind};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
/// Parameters use zero-based indices and must contain numeric values when the cursor opens.
/// Literal fractions are unrestricted: discrete percentiles clamp them, while continuous ranks can fail outside the input.
pub enum PercentileFraction { Integer(i64), Literal(#[serde(with = "percentile_fraction_bits")] f64), Parameter { index: usize } }

mod percentile_fraction_bits {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> std::result::Result<S::Ok, S::Error> { serializer.serialize_u64(value.to_bits()) }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<f64, D::Error> { u64::deserialize(deserializer).map(f64::from_bits) }
}

pub type AggregateFunction = AggregateOp<PercentileFraction>;

impl AggregateFunction {
    pub fn spatial(&self) -> Option<rtdb_lang::aggregate::SpatialAggregate> {
        use rtdb_lang::aggregate::SpatialAggregate;
        match self {
            Self::StExtent => Some(SpatialAggregate::Extent),
            Self::StCollect => Some(SpatialAggregate::Collect),
            Self::StUnion => Some(SpatialAggregate::Union),
            Self::StMakeLine => Some(SpatialAggregate::MakeLine),
            _ => None,
        }
    }

    pub fn retained_bytes(&self) -> Result<usize> {
        Ok(std::mem::size_of::<Self>())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AggregateExpr {
    pub field: Field,
    pub function: AggregateFunction,
    pub argument: Option<Expr>,
    pub distinct: bool,
    pub filter: Option<Expr>,
    pub order_by: Vec<SortExpr>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowFunction {
    RowNumber,
    Lead { column: ColumnId, offset: u64 },
    Lag { column: ColumnId, offset: u64 },
}

impl WindowFunction {
    /// LEAD/LAG retain the input type with nullability, including at offset zero.
    /// An absent column or an offset above the signed 64-bit range is an error.
    pub fn result_type(&self, input: &Schema) -> Result<LogicalType> {
        match self {
            Self::RowNumber => Ok(LogicalType::Scalar(ScalarType::I64)),
            Self::Lead { column, offset } | Self::Lag { column, offset } => {
                if !relation_step::window_offset_valid(*offset) { return Err(Anomaly::from_code(crate::errors::WINDOW_OFFSET, "Window offset exceeds signed 64 bits")); }
                input.get(*column).map(|field| field.data_type.clone().maybe()).ok_or_else(|| Anomaly::from_code(crate::errors::WINDOW_COLUMN, "Window input column is absent"))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WindowExpr { pub field: Field, pub function: WindowFunction }

/// A retained literal source. Planning inspects only dimensions, except when serializing literal rows.
pub trait LiteralPageSource: std::any::Any + Send + Sync + std::fmt::Debug {
    fn page_count(&self) -> usize;
    fn rows(&self, page: usize) -> usize;
    fn columns(&self, page: usize) -> usize;
    fn value(&self, page: usize, row: usize, column: usize) -> Result<Value>;
    fn same_pages(&self, other: &dyn LiteralPageSource) -> bool;
}

#[derive(Clone, Debug)]
pub struct LiteralArrowPages(Arc<dyn LiteralPageSource>);

impl LiteralArrowPages {
    pub fn new(source: impl LiteralPageSource) -> Self { Self(Arc::new(source)) }
    pub fn source(&self) -> &dyn LiteralPageSource { self.0.as_ref() }
    pub fn row_counts(&self) -> impl Iterator<Item = usize> + '_ {
        relation_step::literal_page_indices(self.0.page_count()).map(|page| self.0.rows(page))
    }
}

impl Serialize for LiteralArrowPages {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(relation_step::literal_page_indices(self.0.page_count()).map(|page| LiteralPage(self.source(), page)))
    }
}

struct LiteralPage<'a>(&'a dyn LiteralPageSource, usize);

impl Serialize for LiteralPage<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq((0..self.0.rows(self.1)).map(|row| LiteralRow(self.0, self.1, row)))
    }
}

struct LiteralRow<'a>(&'a dyn LiteralPageSource, usize, usize);

impl Serialize for LiteralRow<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeSeq};

        let columns = self.0.columns(self.1);
        let mut row = serializer.serialize_seq(Some(columns))?;
        for column in 0..columns {
            let value = self.0.value(self.1, self.2, column).map_err(S::Error::custom)?;
            row.serialize_element(&Expr::Literal(value))?;
        }
        row.end()
    }
}

impl PartialEq for LiteralArrowPages {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.same_pages(other.source())
    }
}

pub type RelationNode = relation_node::RelationNode<
    Relation, Expr, Field, std::num::NonZeroUsize, OrdinalityScope, Scan, NamedExpr, JoinKind, ApplyKind,
    AggregateExpr, ColumnId, SortExpr, WindowExpr, SetOperator, crate::PatchEndpoint, rtdb_lang::EffectDispatch, LiteralArrowPages,
>;

pub type Relation = relation_node::Relation<
    Schema, Expr, Field, std::num::NonZeroUsize, OrdinalityScope, Scan, NamedExpr, JoinKind, ApplyKind,
    AggregateExpr, ColumnId, SortExpr, WindowExpr, SetOperator, crate::PatchEndpoint, rtdb_lang::EffectDispatch, LiteralArrowPages,
>;

#[derive(Serialize, Deserialize)]
struct RelationParts { schema: Schema, node: RelationNode }

impl Serialize for Relation {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        RelationParts::from(self.clone()).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Relation {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Self::try_from(RelationParts::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

impl Relation {
    pub fn new(schema: Schema, node: RelationNode) -> Result<Self> {
        let result = Self { schema, node };
        result.validate()?;
        Ok(result)
    }
    pub fn schema(&self) -> &Schema { &self.schema }
    pub fn node(&self) -> &RelationNode { &self.node }
    pub fn empty(schema: Schema) -> Self { Self { schema, node: RelationNode::empty_values() } }
    pub fn unit() -> Self { Self { schema: Schema::default(), node: RelationNode::unit_values() } }

    pub fn scan(scan: Scan) -> Result<Self> { Self::new(Schema::new(scan.columns.clone())?, RelationNode::Scan(scan)) }
    pub fn project(self: Arc<Self>, expressions: Vec<NamedExpr>) -> Result<Self> {
        Self::new(Schema::new(expressions.iter().map(|expr| expr.field.clone()).collect())?, RelationNode::Project { input: self, expressions })
    }
    pub fn extend(self: Arc<Self>, expressions: Vec<NamedExpr>) -> Result<Self> {
        let schema = Schema::new(self.schema.fields().iter().cloned().chain(expressions.iter().map(|expr| expr.field.clone())).collect())?;
        Self::new(schema, RelationNode::Extend { input: self, expressions })
    }
    pub fn filter(self: Arc<Self>, predicate: Expr) -> Result<Self> {
        Self::new(self.schema.clone(), RelationNode::Filter { input: self, predicate })
    }
    pub fn join(left: Arc<Self>, right: Arc<Self>, kind: JoinKind, condition: Option<Expr>) -> Result<Self> {
        let schema = kind.result_schema(left.schema(), right.schema())?;
        Self::new(schema, RelationNode::Join { left, right, kind, condition })
    }
    pub fn with_ordinality(self: Arc<Self>, field: Field, scope: OrdinalityScope) -> Result<Self> {
        let schema = Schema::new(self.schema.fields().iter().cloned().chain([field.clone()]).collect())?;
        Self::new(schema, RelationNode::Ordinality { input: self, field, scope })
    }
    pub fn sort(self: Arc<Self>, order_by: Vec<SortExpr>) -> Result<Self> {
        Self::new(self.schema.clone(), RelationNode::Sort { input: self, order_by })
    }
    pub fn limit(self: Arc<Self>, offset: Option<Expr>, fetch: Option<Expr>) -> Result<Self> {
        Self::new(self.schema.clone(), RelationNode::Limit { input: self, offset, fetch })
    }
    pub fn effect(self: Arc<Self>, dispatch: rtdb_lang::EffectDispatch, args: Vec<Expr>, output: Field) -> Result<Self> {
        let schema = Schema::new(self.schema.fields().iter().cloned().chain([output.clone()]).collect())?;
        Self::new(schema, RelationNode::Effect { input: self, dispatch, args, output })
    }

    /// Whether this query plan commutes with disjoint physical IID range confinement of its single
    /// stored base-table scan (`union_i plan(Scan_{R_i}(T)) == plan(Scan(T))`).
    pub fn supports_iid_scan_confinement(&self) -> bool {
        let mut numbers = false;
        self.for_each_expression(|expression| numbers |= crate::rules::numbers_rows(expression));
        if numbers { return relation_step::iid_scan_confinement_allowed(true, false, false, false); }
        let (is_stored_scan, is_passthrough_unary, child_allowed) = match &self.node {
            RelationNode::Scan(scan) => (scan.table.source() == crate::TableSource::Stored, false, false),
            RelationNode::Filter { input, .. }
            | RelationNode::Project { input, .. }
            | RelationNode::Extend { input, .. }
            | RelationNode::Rename { input, .. }
            | RelationNode::Unnest { input, .. }
            | RelationNode::Effect { input, .. } => (false, true, input.supports_iid_scan_confinement()),
            _ => (false, false, false),
        };
        relation_step::iid_scan_confinement_allowed(false, is_stored_scan, is_passthrough_unary, child_allowed)
    }

    /// Visit each immediate input in written order, including repeated uses of the same input.
    pub fn for_each_child<'a>(&'a self, mut f: impl FnMut(&'a Arc<Self>)) {
        match self.node.child_inputs() {
            ChildInputs::Leaf => {}
            ChildInputs::One(child) => f(child),
            ChildInputs::Pair(first, second) => { f(first); f(second); }
        }
    }

    fn for_each_scan_expr<'a>(scan: &'a Scan, f: &mut impl FnMut(&'a Expr)) {
        for expr in scan.valid_time.expressions() { f(expr); }
        for expr in scan.system_time.expressions() { f(expr); }
        for expr in &scan.predicates { f(expr); }
    }

    fn for_each_aggregate_expr<'a>(groups: &'a [NamedExpr], aggregates: &'a [AggregateExpr], f: &mut impl FnMut(&'a Expr)) {
        for expr in groups { f(&expr.expr); }
        for agg in aggregates {
            let (argument, filter) = relation_step::aggregate_operands(agg.argument.as_ref(), agg.filter.as_ref());
            argument.into_iter().chain(filter).chain(agg.order_by.iter().map(|order| &order.expr)).for_each(&mut *f);
        }
    }

    fn for_each_mark_expr<'a>(arguments: &'a [(usize, Expr)], condition: &'a Option<Expr>, comparison: &'a Expr, f: &mut impl FnMut(&'a Expr)) {
        for (_, expr) in arguments { f(expr); }
        if let Some(expr) = condition { f(expr); }
        f(comparison);
    }

    fn for_each_limit_or_effect_expr<'a>(&'a self, f: &mut impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Limit { offset, fetch, .. } => visit_bounds(offset, fetch, f),
            RelationNode::Unnest { expr, .. } | RelationNode::List { expr, .. } | RelationNode::ColumnTable { expr, .. } => f(expr),
            RelationNode::Effect { args, .. } => args.iter().for_each(f),
            _ => {}
        }
    }

    fn for_each_ordering_or_limit_expr<'a>(&'a self, f: &mut impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Aggregate { groups, aggregates, .. } => Self::for_each_aggregate_expr(groups, aggregates, f),
            RelationNode::Sort { order_by, .. } | RelationNode::Window { order_by, .. } =>
                order_by.iter().map(|order| &order.expr).for_each(f),
            RelationNode::SortLimit { order_by, offset, fetch, .. } => {
                order_by.iter().map(|order| &order.expr).for_each(&mut *f);
                visit_bounds(offset, fetch, f);
            }
            _ => self.for_each_limit_or_effect_expr(f),
        }
    }

    fn for_each_relational_expr<'a>(&'a self, f: &mut impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Filter { predicate, .. } => f(predicate),
            RelationNode::Join { condition, .. } => condition.iter().for_each(f),
            RelationNode::Apply { arguments, .. } => arguments.iter().map(|(_, expr)| expr).for_each(f),
            RelationNode::Mark { arguments, condition, comparison, .. } => Self::for_each_mark_expr(arguments, condition, comparison, f),
            _ => self.for_each_ordering_or_limit_expr(f),
        }
    }

    /// The one list of the expressions that each operator evaluates. The columns that a plan keeps for an operator, and the
    /// check that its inputs show them, both read it.
    pub fn for_each_expression<'a>(&'a self, mut f: impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Values { rows } => rows.iter().flatten().for_each(f),
            RelationNode::LiteralPages { pages } => pages.iter().flatten().flatten().for_each(f),
            RelationNode::Scan(scan) => Self::for_each_scan_expr(scan, &mut f),
            RelationNode::Project { expressions, .. } | RelationNode::Extend { expressions, .. } | RelationNode::Rename { expressions, .. } => {
                expressions.iter().map(|expr| &expr.expr).for_each(f);
            }
            _ => self.for_each_relational_expr(&mut f),
        }
    }

    pub fn children(&self) -> Vec<&Arc<Self>> {
        let mut children = Vec::new();
        self.for_each_child(|child| children.push(child));
        children
    }

    /// Whether an evaluation of this relation draws a value, so that a second one can answer otherwise.
    pub fn is_volatile(&self) -> bool { crate::rules::has_volatile_input(self) }

    pub fn expressions(&self) -> Vec<&Expr> {
        let mut expressions = Vec::new();
        self.for_each_expression(|expression| expressions.push(expression));
        expressions
    }

    pub fn parameter_count(&self) -> usize {
        relation_step::relation_parameter_count(self.parameter_indices().last().copied())
    }

    fn collect_node_special_parameters(&self, indices: &mut BTreeSet<usize>) {
        match &self.node {
            RelationNode::Aggregate { aggregates, .. } => indices.extend(aggregates.iter().filter_map(fraction_parameter)),
            RelationNode::PatchGaps { from, to, .. } => indices.extend([from, to].into_iter().filter_map(endpoint_parameter)),
            _ => {}
        }
    }

    fn collect_direct_parameter_indices(&self, indices: &mut BTreeSet<usize>) {
        self.collect_node_special_parameters(indices);
        for expr in self.expressions() {
            expr.visit(&mut |expr| { if let Expr::Parameter { index, .. } = expr { indices.insert(*index); } });
        }
    }

    pub fn parameter_indices(&self) -> BTreeSet<usize> {
        let mut indices = BTreeSet::new();
        self.collect_direct_parameter_indices(&mut indices);
        if let RelationNode::Apply { input, dependent, arguments, .. } | RelationNode::Mark { input, dependent, arguments, .. } = &self.node {
            indices.extend(input.parameter_indices());
            let bound: BTreeSet<_> = arguments.iter().map(|(index, _)| *index).collect();
            indices.extend(dependent.parameter_indices().difference(&bound));
        } else {
            for child in self.children() { indices.extend(child.parameter_indices()); }
        }
        indices
    }

    /// This relation and every one beneath it, each before its inputs. A reference gives itself and not its binding, which
    /// the `Let` around it gives.
    pub fn nodes(&self) -> Vec<&Self> { crate::node_walk::nodes(self) }

    /// The tables that the plan scans, in the order of their first scan.
    pub fn dependencies(&self) -> Vec<&TableBinding> {
        let mut found = Vec::new();
        for relation in self.nodes() {
            if let RelationNode::Scan(scan) = &relation.node && !found.contains(&&scan.table) { found.push(&scan.table); }
        }
        found
    }

    fn invalid_relation(message: &'static str) -> Result<()> {
        Err(Anomaly::from_code(crate::errors::INVALID_RELATION, message))
    }

    fn reads_apart(left: &Self, right: &Self) -> Result<()> {
        match left.schema.first_shared_id(&right.schema) {
            Some(id) => Err(Anomaly::from_code(crate::errors::DUPLICATE_COLUMN_ID, format!("Column {} is on both sides", id.0))),
            None => Ok(()),
        }
    }

    fn row_count_expr_valid(expression: &Expr) -> bool {
        match signed_count(expression) {
            Some(value) => relation_step::row_count_bound_valid(false, true, value),
            None => relation_step::row_count_bound_valid(matches!(expression, Expr::Parameter { .. }), false, 0),
        }
    }

    fn validate_limit_bounds(&self) -> Result<()> {
        let (RelationNode::Limit { offset, fetch, .. } | RelationNode::SortLimit { offset, fetch, .. }) = &self.node else { return Ok(()); };
        for expression in offset.iter().chain(fetch) {
            if !Self::row_count_expr_valid(expression) {
                return Err(Anomaly::from_code(crate::errors::INVALID_ROW_COUNT, "LIMIT and OFFSET require a non-negative integer literal or parameter"));
            }
        }
        Ok(())
    }

    fn input_has(&self, id: ColumnId) -> bool {
        match self.node.child_inputs() {
            ChildInputs::Leaf => false,
            ChildInputs::One(child) => child.schema.get(id).is_some(),
            ChildInputs::Pair(left, right) => [left, right].into_iter().any(|child| child.schema.get(id).is_some()),
        }
    }

    fn validate_input_columns(&self) -> Result<()> {
        let contains = |id| match &self.node {
            RelationNode::Scan(_) => self.schema.get(id).is_some(),
            _ => self.input_has(id),
        };
        let mut error = None;
        self.for_each_expression(|expr| {
            error = relation_step::first_column_error(error.take(), || expr.validate_columns_with(&contains).err());
        });
        error.map_or(Ok(()), Err)
    }

    fn validate_scan(&self, scan: &Scan) -> Result<()> {
        if self.schema.fields() != scan.columns { return Self::invalid_relation("Scan columns differ from output schema"); }
        for expression in scan.valid_time.expressions().into_iter().chain(scan.system_time.expressions()) {
            expression.validate_columns_with(|_| false)?;
        }
        if !relation_step::scan_volatility_valid(scan.valid_time.is_drawn(), scan.system_time.is_drawn(), scan.predicates.iter().any(Expr::is_volatile)) {
            return Self::invalid_relation("A scan has a volatile bound or predicate");
        }
        Ok(())
    }

    fn validate_bound_arguments(input: &Self, arguments: &[(usize, Expr)], msg: &'static str) -> Result<()> {
        let mut parameters = BTreeSet::new();
        for (index, expr) in arguments {
            if !parameters.insert(index) { return Self::invalid_relation(msg); }
            expr.validate_columns_with(|id| input.schema.get(id).is_some())?;
        }
        Ok(())
    }

    fn check_append(&self, input: &Self, field: &Field, message: &'static str) -> Result<()> {
        self.check_schema(&input.schema.concat(&Schema::new(vec![field.clone()])?)?, message)
    }

    fn check_schema(&self, expected: &Schema, message: &'static str) -> Result<()> {
        if self.schema == *expected { Ok(()) } else { Self::invalid_relation(message) }
    }

    fn check_fields<'a>(&self, expected: impl IntoIterator<Item = &'a Field>, message: &'static str) -> Result<()> {
        if self.schema.fields().iter().eq(expected) { Ok(()) } else { Self::invalid_relation(message) }
    }

    fn validate_mark(&self, input: &Self, dependent: &Self, arguments: &[(usize, Expr)], condition: &Option<Expr>, comparison: &Expr, output: &Field) -> Result<()> {
        Self::reads_apart(input, dependent)?;
        Self::validate_bound_arguments(input, arguments, "Mark parameter is bound more than once")?;
        if !condition.iter().chain([comparison]).all(|expr| boolean_or_null(&expr.data_type())) {
            return Self::invalid_relation("Mark predicates must be Boolean or null");
        }
        if output.data_type != LogicalType::Scalar(ScalarType::Bool).maybe() { return Self::invalid_relation("Mark output must be nullable Boolean"); }
        self.check_append(input, output, "Mark schema does not describe its output")
    }

    fn validate_apply(&self, input: &Self, dependent: &Self, arguments: &[(usize, Expr)], kind: ApplyKind, output: &Option<Field>) -> Result<()> {
        Self::validate_bound_arguments(input, arguments, "Apply parameter is bound more than once")?;
        let expected = kind.result_schema(input.schema(), dependent.schema(), output.as_ref())?;
        if output.as_ref().is_some_and(|field| expected.get(field.id) != Some(field)) {
            return Self::invalid_relation("Scalar apply output type differs from its result");
        }
        if self.schema != expected { return Self::invalid_relation("Apply schema does not describe its output"); }
        Ok(())
    }

    fn validate_aggregate_columns(aggregate: &AggregateExpr) -> Result<()> {
        if !relation_step::count_star_argument_valid(aggregate.function == AggregateFunction::CountStar, aggregate.argument.is_some()) {
            return Self::invalid_relation("Only COUNT(*) omits its input expression");
        }
        let mut inputs = aggregate.argument.iter().chain(aggregate.order_by.iter().map(|order| &order.expr));
        if !inputs.all(|expr| matches!(expr, Expr::Column { .. })) {
            return Self::invalid_relation("Aggregate inputs and ordering expressions must be projected to columns before filtering");
        }
        Ok(())
    }

    fn validate_aggregate_item(aggregate: &AggregateExpr) -> Result<()> {
        Self::validate_aggregate_columns(aggregate)?;
        let empty = aggregate.order_by.is_empty();
        let error = relation_step::modifier_error(
            aggregate.distinct, aggregate.function.supports_distinct(),
            aggregate.function.takes_order(aggregate.distinct, empty),
            matches!(aggregate.function, AggregateFunction::Percentile { .. }), empty,
        );
        error.map_or(Ok(()), |error| Self::invalid_relation(modifier_message(error)))
    }

    fn check_window_result(&self, expression: &WindowExpr) -> Result<()> {
        if expression.field.data_type != expression.function.result_type(&self.schema)? {
            return Self::invalid_relation("Window result type differs from its function");
        }
        Ok(())
    }

    fn validate_window(&self, input: &Self, partition_by: &[ColumnId], expressions: &[WindowExpr]) -> Result<()> {
        if partition_by.iter().any(|id| input.schema.get(*id).is_none()) { return Self::invalid_relation("Window partition column is absent from input"); }
        if !relation_step::window_expressions_nonempty(expressions.len()) { return Self::invalid_relation("Window requires at least one result"); }
        let fields = input.schema.fields().iter().chain(expressions.iter().map(|expr| &expr.field));
        self.check_fields(fields, "Window schema differs from its input and results")?;
        expressions.iter().try_for_each(|expr| input.check_window_result(expr))
    }

    fn validate_patch_gaps(&self, input: &Self, iid: ColumnId, valid_from: ColumnId, valid_to: ColumnId, document: ColumnId) -> Result<()> {
        if !relation_step::patch_gap_columns_distinct(iid.0, valid_from.0, valid_to.0, document.0) {
            return Self::invalid_relation("Patch gap columns must be distinct");
        }
        if [iid, valid_from, valid_to, document].into_iter().any(|id| input.schema.get(id).is_none()) {
            return Self::invalid_relation("Patch gap column is absent from input");
        }
        let fields = input.schema.fields().iter().cloned().map(|field| patch_field(field, document)).collect();
        self.check_schema(&Schema::new(fields)?, "Patch gap schema must make only its document nullable")
    }

    fn validate_join(&self, left: &Self, right: &Self, kind: JoinKind, condition: &Option<Expr>) -> Result<()> {
        if !relation_step::cross_join_condition_valid(kind == JoinKind::Cross, condition.is_some()) {
            return Self::invalid_relation("Cross join cannot declare a condition");
        }
        if matches!(kind, JoinKind::Inner | JoinKind::Cross) {
            let fields = left.schema.fields().iter().chain(right.schema.fields());
            if self.schema.fields().iter().eq(fields) { return Ok(()); }
            left.schema.check_disjoint(&right.schema)?;
            return Self::invalid_relation("Join schema does not describe its output");
        }
        let expected = kind.result_schema(left.schema(), right.schema())?;
        if relation_step::join_requires_disjoint_columns(matches!(kind, JoinKind::Semi | JoinKind::Anti)) { Self::reads_apart(left, right)?; }
        if self.schema != expected { return Self::invalid_relation("Join schema does not describe its output"); }
        Ok(())
    }

    fn validate_aggregate_node(&self, groups: &[NamedExpr], aggregates: &[AggregateExpr]) -> Result<()> {
        if !self.schema.fields().iter().eq(groups.iter().map(|group| &group.field).chain(aggregates.iter().map(|agg| &agg.field))) {
            return Self::invalid_relation("Aggregate schema does not describe its output");
        }
        for aggregate in aggregates { Self::validate_aggregate_item(aggregate)?; }
        Ok(())
    }

    fn validate_node_join_and_agg(&self) -> Result<()> {
        match &self.node {
            RelationNode::Join { left, right, kind, condition } => self.validate_join(left, right, *kind, condition),
            RelationNode::Mark { input, dependent, arguments, condition, comparison, output } => {
                self.validate_mark(input, dependent, arguments, condition, comparison, output)
            }
            RelationNode::Apply { input, dependent, arguments, kind, output } => {
                self.validate_apply(input, dependent, arguments, *kind, output)
            }
            _ => self.validate_grouping(),
        }
    }

    fn validate_grouping(&self) -> Result<()> {
        match &self.node {
            RelationNode::Aggregate { groups, aggregates, .. } => self.validate_aggregate_node(groups, aggregates),
            RelationNode::Window { input, partition_by, expressions, .. } => self.validate_window(input, partition_by, expressions),
            _ => self.validate_node_misc(),
        }
    }

    fn validate_set(&self, left: &Self, right: &Self) -> Result<()> {
        if !relation_step::set_widths_match(self.schema.len(), left.schema.len(), right.schema.len()) {
            return Self::invalid_relation("Set inputs have different widths");
        }
        for ((output, left), right) in self.schema.fields().iter().zip(left.schema.fields()).zip(right.schema.fields()) {
            if output.data_type != left.data_type.join(&right.data_type) { return Self::invalid_relation("Set output type is not the join of its inputs"); }
        }
        Ok(())
    }

    fn validate_node_misc_tail(&self) -> Result<()> {
        match &self.node {
            RelationNode::Unnest { input, element, ordinality, .. } => {
                self.check_fields(input.schema.fields().iter().chain([element]).chain(ordinality.iter()), "Unnest fields differ from output schema")
            }
            RelationNode::PatchGaps { input, iid, valid_from, valid_to, document, .. } => {
                self.validate_patch_gaps(input, *iid, *valid_from, *valid_to, *document)
            }
            RelationNode::Effect { input, output, .. } => {
                self.check_fields(input.schema.fields().iter().chain([output]), "Effect schema differs from its input and output")
            }
            _ => Ok(()),
        }
    }

    fn check_ordinality(&self, input: &Self, field: &Field) -> Result<()> {
        if field.data_type != LogicalType::Scalar(ScalarType::I64) { return Self::invalid_relation("Ordinality requires an I64 result"); }
        self.check_fields(input.schema.fields().iter().chain([field]), "Ordinality schema differs from its input and result")
    }

    fn check_binding(&self, unnamed: bool, body: &Self) -> Result<()> {
        if unnamed { return Self::invalid_relation("Materialized binding name is empty"); }
        self.check_schema(&body.schema, "Let output differs from its body schema")
    }

    fn validate_node_misc(&self) -> Result<()> {
        match &self.node {
            RelationNode::Set { left, right, .. } => self.validate_set(left, right),
            RelationNode::List { element, .. } | RelationNode::ColumnTable { element, .. } => {
                self.check_fields([element], "List schema differs from its element")
            }
            RelationNode::Ordinality { input, field, .. } => {
                self.check_ordinality(input, field)
            }
            _ => self.validate_node_misc_tail(),
        }
    }

    fn validate_node_let_and_passthrough(&self) -> Result<()> {
        match &self.node {
            RelationNode::Let { binding, body } => {
                self.check_binding(binding.name.is_empty(), body)
            }
            RelationNode::Reference { binding } => {
                self.check_schema(&binding.relation.schema, "Reference differs from its bound relation schema")
            }
            RelationNode::Filter { input, .. } | RelationNode::Sort { input, .. } | RelationNode::SortLimit { input, .. }
            | RelationNode::Limit { input, .. } | RelationNode::Distinct { input } => {
                self.check_schema(&input.schema, "Pass-through operator changes its schema")
            }
            _ => self.validate_node_join_and_agg(),
        }
    }

    fn validate_node_projection_and_let(&self) -> Result<()> {
        match &self.node {
            RelationNode::Project { expressions, .. } | RelationNode::Rename { expressions, .. } => {
                self.check_fields(expressions.iter().map(|expr| &expr.field), "Projection fields differ from output schema")
            }
            RelationNode::Extend { input, expressions } => {
                let expected = input.schema().fields().iter().chain(expressions.iter().map(|expr| &expr.field));
                self.check_fields(expected, "Extension schema differs from its input and appended fields")
            }
            _ => self.validate_node_let_and_passthrough(),
        }
    }

    fn validate_literal_pages(&self, pages: &LiteralArrowPages) -> Result<()> {
        if relation_step::literal_page_indices(pages.source().page_count())
            .any(|page| !relation_step::literal_width_valid(pages.source().columns(page), self.schema.len()))
        {
            return Self::invalid_relation("Literal page row width differs from schema");
        }
        Ok(())
    }

    fn validate_inline_values<'a>(&self, mut rows: impl Iterator<Item = &'a Vec<Expr>>, message: &'static str) -> Result<()> {
        if rows.any(|row| !relation_step::literal_width_valid(row.len(), self.schema.len())) {
            return Self::invalid_relation(message);
        }
        Ok(())
    }

    fn validate_values_node(&self) -> Result<()> {
        match &self.node {
            RelationNode::Values { rows } => self.validate_inline_values(rows.iter(), "VALUES row width differs from schema"),
            RelationNode::LiteralPages { pages } => self.validate_inline_values(pages.iter().flatten(), "Literal page row width differs from schema"),
            RelationNode::ArrowLiteralPages { pages } => self.validate_literal_pages(pages),
            RelationNode::Scan(scan) => self.validate_scan(scan),
            _ => self.validate_node_projection_and_let(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_limit_bounds()?;
        self.validate_input_columns()?;
        self.validate_values_node()
    }
}

impl TryFrom<RelationParts> for Relation {
    type Error = Anomaly;
    fn try_from(parts: RelationParts) -> Result<Self> { Self::new(parts.schema, parts.node) }
}
impl From<Relation> for RelationParts { fn from(relation: Relation) -> Self { Self { schema: relation.schema, node: relation.node } } }

fn visit_bounds<'a>(offset: &'a Option<Expr>, fetch: &'a Option<Expr>, f: &mut impl FnMut(&'a Expr)) {
    let (offset, fetch) = relation_step::row_bounds(offset.as_ref(), fetch.as_ref());
    offset.into_iter().chain(fetch).for_each(f);
}

fn fraction_parameter(aggregate: &AggregateExpr) -> Option<usize> {
    match &aggregate.function {
        AggregateFunction::Percentile { fraction: PercentileFraction::Parameter { index }, .. } => Some(*index),
        _ => None,
    }
}

fn endpoint_parameter(endpoint: &crate::PatchEndpoint) -> Option<usize> {
    match endpoint {
        crate::PatchEndpoint::Parameter(index) => Some(index.0),
        crate::PatchEndpoint::At(_) | crate::PatchEndpoint::CurrentTime | crate::PatchEndpoint::Default => None,
    }
}

fn signed_count(expression: &Expr) -> Option<i64> {
    match expression {
        Expr::Literal(Value::I8(value)) => Some(i64::from(*value)),
        Expr::Literal(Value::I16(value)) => Some(i64::from(*value)),
        Expr::Literal(Value::I32(value)) => Some(i64::from(*value)),
        Expr::Literal(Value::I64(value)) => Some(*value),
        _ => None,
    }
}

fn apply_output_error(error: OutputError) -> &'static str {
    match error {
        OutputError::Missing => "Scalar apply requires an output field",
        OutputError::Unexpected => "Relational apply cannot declare a scalar output",
    }
}

fn append_apply_field(input: &Schema, dependent: &Schema, field: &Field, shape: ScalarShape) -> Result<Schema> {
    let mut output = field.clone();
    output.data_type = apply_scalar_data_type(shape, dependent)?;
    input.concat(&Schema::new(vec![output])?)
}

fn boolean_or_null(ty: &LogicalType) -> bool {
    ty.all_legs_match(|leg| matches!(leg, LogicalType::Null | LogicalType::Nothing | LogicalType::Scalar(ScalarType::Bool)))
}

fn modifier_message(error: ModifierError) -> &'static str {
    match error {
        ModifierError::Distinct => "The aggregate factory does not support DISTINCT",
        ModifierError::Order => "Only unquantified ST_Collect and ST_MakeLine accept spatial input ordering",
        ModifierError::Percentile => "Percentiles use their single input and direction, without DISTINCT or additional ordering",
    }
}

fn patch_field(mut field: Field, document: ColumnId) -> Field {
    if relation_step::patch_nullable(field.id.0, document.0) { field.data_type = field.data_type.maybe(); }
    field
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn joining_disjoint_inputs_checks_output_order_and_rejects_repeated_ids_first() {
    let mut binder = crate::Binder::default();
    let mut input = || {
        let field = binder.field("k", None, LogicalType::Scalar(ScalarType::I64)).unwrap();
        Arc::new(Relation::empty(Schema::new(vec![field]).unwrap()))
    };
    let left = input();
    let right = input();
    let reversed = right.schema().concat(left.schema()).unwrap();
    for kind in [JoinKind::Inner, JoinKind::Cross] {
        let node = RelationNode::Join { left: left.clone(), right: right.clone(), kind, condition: None };
        assert_eq!(Relation::new(reversed.clone(), node).unwrap_err().code, crate::errors::INVALID_RELATION);
        assert!(Relation::join(left.clone(), right.clone(), kind, None).is_ok());
    }
    for kind in [JoinKind::Inner, JoinKind::Cross, JoinKind::Semi, JoinKind::Anti] {
        let node = RelationNode::Join { left: left.clone(), right: left.clone(), kind, condition: None };
        assert_eq!(Relation::new(reversed.clone(), node).unwrap_err().code, crate::errors::DUPLICATE_COLUMN_ID);
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scalar_layout_and_modifier_precedence() {
    assert!(matches!(apply_scalar_kind_tag(relation_step::classify_apply_schema(apply_kind_tag(ApplyKind::PullMany), true), Some(7)),
        Ok(ApplyLayout::Append(7, ScalarShape::Document(true)))));
    assert_eq!(relation_step::modifier_error(true, false, false, true, false), Some(ModifierError::Distinct));
    assert_eq!(relation_step::modifier_error(true, true, false, true, false), Some(ModifierError::Order));
    assert_eq!(relation_step::modifier_error(true, true, true, true, false), Some(ModifierError::Percentile));
    assert_eq!(relation_step::first_column_error(Some(1), || Some(2)), Some(1));
}
