use crate::node_walk::{ChildInputs, push_children};
use crate::relation_step::{self, ApplyKindTag, ApplySchemaMode};
use crate::{ColumnId, Expr, Field, Schema, TableBinding};
use rtdb_value::{error::{Anomaly, Result}, id::Iid, logical::{LogicalType, ScalarType}, value::Value};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TemporalFilter {
    Default,
    All,
    At(Expr),
    FromTo { from: Expr, to: Expr },
    Between { from: Expr, to: Expr },
}

impl TemporalFilter {
    /// Whether a bound is volatile. Every partition, and the write of the rows that a scan selects, evaluates the bounds for
    /// itself, so such a bound would name several periods.
    pub fn is_drawn(&self) -> bool { self.expressions().into_iter().any(Expr::is_volatile) }

    pub fn expressions(&self) -> Vec<&Expr> {
        match self { Self::At(at) => vec![at], Self::FromTo { from, to } | Self::Between { from, to } => vec![from, to], _ => vec![] }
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
        claim: Option<crate::AccessClaim>,
    },
    Points {
        iids: BTreeSet<Iid>,
        #[serde(default)]
        claim: Option<crate::AccessClaim>,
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
            Self::Full { claim } | Self::Points { claim, .. } => claim.as_ref(),
        }
    }

    pub fn claim_mut(&mut self) -> &mut Option<crate::AccessClaim> {
        match self {
            Self::Full { claim } | Self::Points { claim, .. } => claim,
        }
    }

    pub fn set_claim(&mut self, next: Option<crate::AccessClaim>) {
        *self.claim_mut() = next;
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
        LogicalType::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::Set | rtdb_value::logical::ListKind::FixedSizeList(_), element } => Some(*element),
        _ => None,
    }).collect::<Vec<_>>();
    if types.is_empty() { LogicalType::Null } else { LogicalType::join_all(&types) }
}

/// An immutable lexical binding; references retain this definition and are opened within its `Let` scope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MaterializedBinding { pub name: String, pub relation: Arc<Relation> }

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

fn apply_kind_tag(kind: ApplyKind) -> ApplyKindTag {
    match kind {
        ApplyKind::Inner => ApplyKindTag::Inner,
        ApplyKind::Left => ApplyKindTag::Left,
        ApplyKind::LeftUnnest => ApplyKindTag::LeftUnnest,
        ApplyKind::Single => ApplyKindTag::Single,
        ApplyKind::Semi => ApplyKindTag::Semi,
        ApplyKind::Anti => ApplyKindTag::Anti,
        other => apply_scalar_kind_tag(other),
    }
}

fn apply_scalar_kind_tag(kind: ApplyKind) -> ApplyKindTag {
    match kind {
        ApplyKind::Mark => ApplyKindTag::Mark,
        ApplyKind::Scalar => ApplyKindTag::Scalar,
        ApplyKind::Exists => ApplyKindTag::Exists,
        ApplyKind::Pull => ApplyKindTag::Pull,
        _ => ApplyKindTag::PullMany,
    }
}

fn apply_mark_or_scalar_type(is_mark: bool, dependent: &Schema) -> Result<LogicalType> {
    let invalid = |message| Anomaly::from_code(crate::errors::INVALID_RELATION, message);
    if !relation_step::apply_single_dependent_column_valid(dependent.fields().len()) {
        return Err(invalid("Mark and scalar apply require one dependent column"));
    }
    let [field] = dependent.fields() else {
        return Err(invalid("Mark and scalar apply require one dependent column"));
    };
    if is_mark {
        if !field.data_type.all_legs_match(|ty| matches!(ty, LogicalType::Null | LogicalType::Nothing | LogicalType::Scalar(ScalarType::Bool))) {
            return Err(invalid("Mark apply requires a Boolean or null dependent column"));
        }
        return Ok(LogicalType::Scalar(ScalarType::Bool).maybe());
    }
    Ok(field.data_type.clone().maybe())
}

fn apply_scalar_data_type(mode: ApplySchemaMode, dependent: &Schema) -> Result<LogicalType> {
    let invalid = |message| Anomaly::from_code(crate::errors::INVALID_RELATION, message);
    match mode {
        ApplySchemaMode::ScalarMark => apply_mark_or_scalar_type(true, dependent),
        ApplySchemaMode::ScalarSingle => apply_mark_or_scalar_type(false, dependent),
        ApplySchemaMode::ScalarExists => Ok(LogicalType::Scalar(ScalarType::Bool)),
        ApplySchemaMode::ScalarPull | ApplySchemaMode::ScalarPullMany => {
            let document = LogicalType::Struct(dependent.fields().iter().map(|field| (field.name.clone(), field.data_type.clone())).collect());
            Ok(if matches!(mode, ApplySchemaMode::ScalarPullMany) { LogicalType::list(document).maybe() } else { document.maybe() })
        }
        _ => Err(invalid("Relational apply cannot declare a scalar output")),
    }
}

impl ApplyKind {
    pub fn result_schema(self, input: &Schema, dependent: &Schema, output: Option<&Field>) -> Result<Schema> {
        let invalid = |message| Anomaly::from_code(crate::errors::INVALID_RELATION, message);
        match relation_step::classify_apply_schema(apply_kind_tag(self), output.is_some()) {
            ApplySchemaMode::UnexpectedOutput => Err(invalid("Relational apply cannot declare a scalar output")),
            ApplySchemaMode::MissingOutput => Err(invalid("Scalar apply requires an output field")),
            ApplySchemaMode::RelationalConcat => input.concat(dependent),
            ApplySchemaMode::RelationalNullableRight => input.concat(&dependent.nullable()?),
            ApplySchemaMode::RelationalInputOnly => Ok(input.clone()),
            mode => {
                let mut output = output.cloned().ok_or_else(|| invalid("Scalar apply requires an output field"))?;
                output.data_type = apply_scalar_data_type(mode, dependent)?;
                input.concat(&Schema::new(vec![output])?)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SetOperator { Union, Intersect, Except }

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum OrdinalityScope { #[default] Page, Relation }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SortExpr { pub expr: Expr, pub descending: bool, pub nulls_first: bool }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PercentileKind { Continuous, Discrete }

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
/// Parameters use zero-based indices and must contain numeric values when the cursor opens.
/// Literal fractions are unrestricted: discrete percentiles clamp them, while continuous ranks can fail outside the input.
pub enum PercentileFraction { Integer(i64), Literal(#[serde(with = "percentile_fraction_bits")] f64), Parameter { index: usize } }

mod percentile_fraction_bits {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> std::result::Result<S::Ok, S::Error> { serializer.serialize_u64(value.to_bits()) }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<f64, D::Error> { u64::deserialize(deserializer).map(f64::from_bits) }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AggregateFunction {
    Count, CountStar, Sum, Average, Min, Max, ArrayAgg, VecAgg, Every, Any,
    VariancePopulation, VarianceSample, StddevPopulation, StddevSample,
    /// Sorts the nonnull column in `AggregateExpr.argument`; DISTINCT and `AggregateExpr.order_by` must be absent.
    /// Continuous output is nullable F64; discrete output retains the nullable input type.
    Percentile { kind: PercentileKind, fraction: PercentileFraction, descending: bool },
    /// The SUM of SQL. It refuses a finite floating total outside the range of its type, where `Sum` gives an infinity.
    SqlSum,
}

impl AggregateFunction {
    pub fn retained_bytes(&self) -> Result<usize> {
        Ok(std::mem::size_of::<Self>())
    }
    fn stats_id(&self) -> rtdb_lang::AggregateId {
        use rtdb_lang::AggregateId as I;
        match self {
            Self::VariancePopulation => I::VarPop,
            Self::VarianceSample => I::VarSamp,
            Self::StddevPopulation => I::StddevPop,
            Self::StddevSample => I::StddevSamp,
            Self::Every => I::BoolAnd,
            Self::Any => I::BoolOr,
            Self::ArrayAgg => I::ArrayAgg,
            _ => self.collection_or_percentile_id(),
        }
    }
    fn collection_or_percentile_id(&self) -> rtdb_lang::AggregateId {
        use rtdb_lang::AggregateId as I;
        match self {
            Self::VecAgg => I::VecAgg,
            Self::Percentile { kind: PercentileKind::Continuous, .. } => I::PercentileCont,
            _ => I::PercentileDisc,
        }
    }
    /// Returns the catalog identity whose `AggregateDef` owns this aggregate's typing.
    pub fn id(&self) -> rtdb_lang::AggregateId {
        use rtdb_lang::AggregateId as I;
        match self {
            Self::Count => I::Count,
            Self::CountStar => I::CountStar,
            Self::Sum | Self::SqlSum => I::Sum,
            Self::Average => I::Avg,
            Self::Min => I::Min,
            Self::Max => I::Max,
            other => other.stats_id(),
        }
    }
    fn stats_name(&self) -> &str {
        match self {
            Self::ArrayAgg => "array-agg", Self::VecAgg => "vec_agg", Self::Every => "every", Self::Any => "bool_or",
            Self::VariancePopulation => "var_pop", Self::VarianceSample => "var_samp",
            Self::StddevPopulation => "stddev_pop", Self::StddevSample => "stddev_samp",
            _ => self.percentile_name(),
        }
    }
    fn percentile_name(&self) -> &str {
        match self {
            Self::Percentile { kind: PercentileKind::Continuous, .. } => "percentile_cont",
            _ => "percentile_disc",
        }
    }
    /// Returns the canonical factory symbol used by plan descriptions.
    pub fn name(&self) -> &str {
        match self {
            Self::Count => "count", Self::CountStar => "row-count", Self::Sum | Self::SqlSum => "sum", Self::Average => "avg", Self::Min => "min", Self::Max => "max",
            other => other.stats_name(),
        }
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

#[derive(Clone, Debug)]
pub struct LiteralArrowPages(Arc<[rtdb_columnar::FundedBatch]>);

impl LiteralArrowPages {
    pub fn new(pages: Vec<rtdb_columnar::FundedBatch>) -> Self { Self(pages.into()) }
    pub fn pages(&self) -> &[rtdb_columnar::FundedBatch] { &self.0 }

    fn serialize_legacy<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(LegacyLiteralPage))
    }
}

struct LegacyLiteralPage<'a>(&'a rtdb_columnar::FundedBatch);

impl Serialize for LegacyLiteralPage<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq((0..self.0.as_record_batch().num_rows()).map(|row| LegacyLiteralRow(self.0, row)))
    }
}

struct LegacyLiteralRow<'a>(&'a rtdb_columnar::FundedBatch, usize);

impl Serialize for LegacyLiteralRow<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::{Error, SerializeSeq};

        let batch = self.0.as_record_batch();
        let mut row = serializer.serialize_seq(Some(batch.num_columns()))?;
        for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            let value = rtdb_columnar::read_value(field, column.as_ref(), self.1).map_err(S::Error::custom)?;
            row.serialize_element(&Expr::Literal(value))?;
        }
        row.end()
    }
}

impl PartialEq for LiteralArrowPages {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
            || self.0.iter().map(|page| page.as_record_batch()).eq(other.0.iter().map(|page| page.as_record_batch()))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RelationNode {
    Values { rows: Vec<Vec<Expr>> },
    /// Rows from an explicit sequence of input pages, including empty pages.
    LiteralPages { pages: Vec<Vec<Vec<Expr>>> },
    List { expr: Expr, element: Field, #[serde(default)] page_rows: Option<std::num::NonZeroUsize> },
    /// Materializes the selected list during opening and publishes one page, including an empty page.
    /// Statically non-list scalar payloads are not demanded; null and non-list results produce an empty page.
    ColumnTable { expr: Expr, element: Field },
    #[serde(alias = "PageOrdinality")]
    Ordinality { input: Arc<Relation>, field: Field, #[serde(default)] scope: OrdinalityScope },
    Scan(Scan),
    Project { input: Arc<Relation>, expressions: Vec<NamedExpr> },
    /// Appends new fields to the input schema in expression order.
    /// Each expression reads the original input fields.
    Extend { input: Arc<Relation>, expressions: Vec<NamedExpr> },
    Rename { input: Arc<Relation>, prefix: String, expressions: Vec<NamedExpr> },
    Let { binding: Arc<MaterializedBinding>, body: Arc<Relation> },
    Reference { binding: Arc<MaterializedBinding> },
    Filter { input: Arc<Relation>, predicate: Expr },
    Join { left: Arc<Relation>, right: Arc<Relation>, kind: JoinKind, condition: Option<Expr> },
    Apply { input: Arc<Relation>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, kind: ApplyKind, output: Option<Field> },
    /// Appends a nullable Boolean mark to each input row.
    /// - `dependent` has one candidate column; `arguments` bind unique zero-based dependent parameters from input expressions.
    /// - `comparison` reads the combined input/candidate schema and returns Boolean or null.
    /// - `output` has nullable Boolean type and is appended to the input schema.
    /// - A match yields true, an unmatched unknown comparison yields null, and an empty or all-false comparison set yields false.
    /// Empty arguments select a shared build before input evaluation, with scalar equality hash selection and whole-build null facts.
    /// Correlated builds evaluate their complete comparison batch for each input row; shared comparisons stop at true.
    Mark { input: Arc<Relation>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, #[serde(default)] condition: Option<Expr>, comparison: Expr, output: Field },
    Aggregate { input: Arc<Relation>, groups: Vec<NamedExpr>, aggregates: Vec<AggregateExpr> },
    Window { input: Arc<Relation>, partition_by: Vec<ColumnId>, order_by: Vec<SortExpr>, expressions: Vec<WindowExpr> },
    Sort { input: Arc<Relation>, order_by: Vec<SortExpr> },
    SortLimit { input: Arc<Relation>, order_by: Vec<SortExpr>, offset: Option<Expr>, fetch: Option<Expr> },
    Limit { input: Arc<Relation>, offset: Option<Expr>, fetch: Option<Expr> },
    Distinct { input: Arc<Relation> },
    Set { left: Arc<Relation>, right: Arc<Relation>, operator: SetOperator, all: bool },
    Unnest { input: Arc<Relation>, expr: Expr, element: Field, ordinality: Option<Field>, outer: bool },
    /// Input is ordered by IID then valid-from, with nonoverlapping intervals per IID.
    PatchGaps { input: Arc<Relation>, iid: ColumnId, valid_from: ColumnId, valid_to: ColumnId, document: ColumnId, from: crate::PatchEndpoint, to: crate::PatchEndpoint },
    /// Hoisted suspending effect overload (`sleep`, `pg_sleep`, `pg_sleep_for`, host effect extensions)
    /// awaited by the executor through pass G's effect port (Pass I §3.3, M12a).
    Effect { input: Arc<Relation>, dispatch: rtdb_lang::EffectDispatch, args: Vec<Expr>, output: Field },
    #[serde(rename(serialize = "LiteralPages"), skip_deserializing)]
    ArrowLiteralPages { #[serde(serialize_with = "LiteralArrowPages::serialize_legacy")] pages: LiteralArrowPages },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RelationParts", into = "RelationParts")]
pub struct Relation { schema: Schema, node: RelationNode }

#[derive(Serialize, Deserialize)]
struct RelationParts { schema: Schema, node: RelationNode }

/// Verus does not read a relation. So this stands for the tree of its inputs, and no proof opens it.
#[cfg(verus_keep_ghost)]
impl crate::node_walk::Rooted for Relation {
    fn inputs(&self) -> vstd::prelude::Seq<Self> { unimplemented!() }
    fn height(&self) -> vstd::prelude::nat { unimplemented!() }
    fn falls(&self) { unimplemented!() }
}

impl crate::node_walk::Inputs for Relation {
    fn push_inputs<'a>(&'a self, pending: &mut Vec<&'a Self>) {
        push_children(self.child_inputs(|child| child.as_ref()), pending);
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
    pub fn empty(schema: Schema) -> Self { Self { schema, node: RelationNode::Values { rows: vec![] } } }
    pub fn unit() -> Self { Self { schema: Schema::default(), node: RelationNode::Values { rows: vec![vec![]] } } }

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

    /// The one list of the inputs of each operator, in their written order.
    fn child_inputs<'a, T>(&'a self, project: impl Fn(&'a Arc<Self>) -> T) -> ChildInputs<T> {
        match &self.node {
            RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } | RelationNode::List { .. } | RelationNode::ColumnTable { .. } | RelationNode::Scan(_) | RelationNode::Reference { .. } => ChildInputs::Leaf,
            RelationNode::Project { input, .. } | RelationNode::Extend { input, .. } | RelationNode::Rename { input, .. } | RelationNode::Filter { input, .. }
            | RelationNode::Aggregate { input, .. } | RelationNode::Window { input, .. } | RelationNode::Sort { input, .. } | RelationNode::SortLimit { input, .. }
            | RelationNode::Limit { input, .. } | RelationNode::Distinct { input }
            | RelationNode::Unnest { input, .. } | RelationNode::Ordinality { input, .. } | RelationNode::PatchGaps { input, .. } | RelationNode::Effect { input, .. } => ChildInputs::One(project(input)),
            RelationNode::Join { left, right, .. } | RelationNode::Set { left, right, .. } =>
                ChildInputs::Pair(project(left), project(right)),
            RelationNode::Apply { input, dependent, .. } | RelationNode::Mark { input, dependent, .. } =>
                ChildInputs::Pair(project(input), project(dependent)),
            RelationNode::Let { binding, body } => ChildInputs::Pair(project(&binding.relation), project(body)),
        }
    }

    /// Visit each immediate input in written order, including repeated uses of the same input.
    pub fn for_each_child<'a>(&'a self, mut f: impl FnMut(&'a Arc<Self>)) {
        match self.child_inputs(|child| child) {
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
            if let Some(expr) = &agg.argument { f(expr); }
            if let Some(expr) = &agg.filter { f(expr); }
            for order in &agg.order_by { f(&order.expr); }
        }
    }

    fn for_each_mark_expr<'a>(arguments: &'a [(usize, Expr)], condition: &'a Option<Expr>, comparison: &'a Expr, f: &mut impl FnMut(&'a Expr)) {
        for (_, expr) in arguments { f(expr); }
        if let Some(expr) = condition { f(expr); }
        f(comparison);
    }

    fn for_each_limit_or_effect_expr<'a>(&'a self, f: &mut impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Limit { offset, fetch, .. } => { for expr in offset.iter().chain(fetch) { f(expr); } }
            RelationNode::Unnest { expr, .. } | RelationNode::List { expr, .. } | RelationNode::ColumnTable { expr, .. } => f(expr),
            RelationNode::Effect { args, .. } => { for expr in args { f(expr); } }
            _ => {}
        }
    }

    fn for_each_ordering_or_limit_expr<'a>(&'a self, f: &mut impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Sort { order_by, .. } | RelationNode::Window { order_by, .. } => {
                for order in order_by { f(&order.expr); }
            }
            RelationNode::SortLimit { order_by, offset, fetch, .. } => {
                for order in order_by { f(&order.expr); }
                for expr in offset.iter().chain(fetch) { f(expr); }
            }
            _ => self.for_each_limit_or_effect_expr(f),
        }
    }

    fn for_each_relational_expr<'a>(&'a self, f: &mut impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Filter { predicate, .. } => f(predicate),
            RelationNode::Join { condition, .. } => { if let Some(expr) = condition { f(expr); } }
            RelationNode::Apply { arguments, .. } => { for (_, expr) in arguments { f(expr); } }
            RelationNode::Mark { arguments, condition, comparison, .. } => Self::for_each_mark_expr(arguments, condition, comparison, f),
            RelationNode::Aggregate { groups, aggregates, .. } => Self::for_each_aggregate_expr(groups, aggregates, f),
            _ => self.for_each_ordering_or_limit_expr(f),
        }
    }

    /// The one list of the expressions that each operator evaluates. The columns that a plan keeps for an operator, and the
    /// check that its inputs show them, both read it.
    pub fn for_each_expression<'a>(&'a self, mut f: impl FnMut(&'a Expr)) {
        match &self.node {
            RelationNode::Values { rows } => { for expr in rows.iter().flatten() { f(expr); } }
            RelationNode::LiteralPages { pages } => { for expr in pages.iter().flatten().flatten() { f(expr); } }
            RelationNode::Scan(scan) => Self::for_each_scan_expr(scan, &mut f),
            RelationNode::Project { expressions, .. } | RelationNode::Extend { expressions, .. } | RelationNode::Rename { expressions, .. } => {
                for expr in expressions { f(&expr.expr); }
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
        if let RelationNode::Aggregate { aggregates, .. } = &self.node {
            for aggregate in aggregates {
                if let AggregateFunction::Percentile { fraction: PercentileFraction::Parameter { index }, .. } = &aggregate.function { indices.insert(*index); }
            }
        }
        if let RelationNode::PatchGaps { from, to, .. } = &self.node {
            for endpoint in [from, to] {
                if let crate::PatchEndpoint::Parameter(index) = endpoint { indices.insert(index.0); }
            }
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
        match right.schema.fields().iter().find(|field| left.schema.get(field.id).is_some()) {
            Some(field) => Err(Anomaly::from_code(crate::errors::DUPLICATE_COLUMN_ID, format!("Column {} is on both sides", field.id.0))),
            None => Ok(()),
        }
    }

    fn row_count_expr_valid(expression: &Expr) -> bool {
        match expression {
            Expr::Parameter { .. } => relation_step::row_count_bound_valid(true, false, 0),
            Expr::Literal(Value::I8(value)) => relation_step::row_count_bound_valid(false, true, i64::from(*value)),
            Expr::Literal(Value::I16(value)) => relation_step::row_count_bound_valid(false, true, i64::from(*value)),
            Expr::Literal(Value::I32(value)) => relation_step::row_count_bound_valid(false, true, i64::from(*value)),
            Expr::Literal(Value::I64(value)) => relation_step::row_count_bound_valid(false, true, *value),
            _ => relation_step::row_count_bound_valid(false, false, 0),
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

    fn validate_input_columns(&self) -> Result<()> {
        let has_input = |id: ColumnId| {
            if matches!(self.node, RelationNode::Scan(_)) {
                self.schema.get(id).is_some()
            } else {
                let mut found = false;
                self.for_each_child(|child| {
                    if !found && child.schema.get(id).is_some() { found = true; }
                });
                found
            }
        };
        let mut expr_err = None;
        self.for_each_expression(|expr| {
            if expr_err.is_none() && let Err(error) = expr.validate_columns_with(&has_input) {
                expr_err = Some(error);
            }
        });
        expr_err.map_or(Ok(()), Err)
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

    fn validate_mark(&self, input: &Self, dependent: &Self, arguments: &[(usize, Expr)], condition: &Option<Expr>, comparison: &Expr, output: &Field) -> Result<()> {
        Self::reads_apart(input, dependent)?;
        Self::validate_bound_arguments(input, arguments, "Mark parameter is bound more than once")?;
        for predicate in condition.iter().chain([comparison]) {
            if !predicate.data_type().all_legs_match(|ty| matches!(ty, LogicalType::Null | LogicalType::Nothing | LogicalType::Scalar(ScalarType::Bool))) {
                return Self::invalid_relation("Mark predicates must be Boolean or null");
            }
        }
        if output.data_type != LogicalType::Scalar(ScalarType::Bool).maybe() { return Self::invalid_relation("Mark output must be nullable Boolean"); }
        if self.schema != input.schema.concat(&Schema::new(vec![output.clone()])?)? { return Self::invalid_relation("Mark schema does not describe its output"); }
        Ok(())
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

    fn aggregate_supports_distinct(function: &AggregateFunction) -> bool {
        matches!(function, AggregateFunction::Count | AggregateFunction::Sum | AggregateFunction::SqlSum | AggregateFunction::Average | AggregateFunction::Min | AggregateFunction::Max | AggregateFunction::ArrayAgg)
    }

    fn validate_aggregate_columns(aggregate: &AggregateExpr) -> Result<()> {
        if !relation_step::count_star_argument_valid(aggregate.function == AggregateFunction::CountStar, aggregate.argument.is_some()) {
            return Self::invalid_relation("Only COUNT(*) omits its input expression");
        }
        if aggregate.argument.as_ref().is_some_and(|argument| !matches!(argument, Expr::Column { .. }))
            || aggregate.order_by.iter().any(|order| !matches!(order.expr, Expr::Column { .. }))
        {
            return Self::invalid_relation("Aggregate inputs and ordering expressions must be projected to columns before filtering");
        }
        Ok(())
    }

    fn validate_aggregate_item(aggregate: &AggregateExpr) -> Result<()> {
        Self::validate_aggregate_columns(aggregate)?;
        if !relation_step::aggregate_distinct_allowed(aggregate.distinct, Self::aggregate_supports_distinct(&aggregate.function)) {
            return Self::invalid_relation("The aggregate factory does not support DISTINCT");
        }
        if !relation_step::percentile_modifiers_valid(matches!(aggregate.function, AggregateFunction::Percentile { .. }), aggregate.distinct, aggregate.order_by.is_empty()) {
            return Self::invalid_relation("Percentiles use their single input and direction, without DISTINCT or additional ordering");
        }
        Ok(())
    }

    fn validate_window(&self, input: &Self, partition_by: &[ColumnId], expressions: &[WindowExpr]) -> Result<()> {
        if partition_by.iter().any(|id| input.schema.get(*id).is_none()) { return Self::invalid_relation("Window partition column is absent from input"); }
        if !relation_step::window_expressions_nonempty(expressions.len()) { return Self::invalid_relation("Window requires at least one result"); }
        if !self.schema.fields().iter().eq(input.schema.fields().iter().chain(expressions.iter().map(|expression| &expression.field))) {
            return Self::invalid_relation("Window schema differs from its input and results");
        }
        for expression in expressions {
            if expression.field.data_type != expression.function.result_type(&input.schema)? {
                return Self::invalid_relation("Window result type differs from its function");
            }
        }
        Ok(())
    }

    fn validate_patch_gaps(&self, input: &Self, iid: ColumnId, valid_from: ColumnId, valid_to: ColumnId, document: ColumnId) -> Result<()> {
        if !relation_step::patch_gap_columns_distinct(iid.0, valid_from.0, valid_to.0, document.0) {
            return Self::invalid_relation("Patch gap columns must be distinct");
        }
        for id in [iid, valid_from, valid_to, document] {
            if input.schema.get(id).is_none() { return Self::invalid_relation("Patch gap column is absent from input"); }
        }
        let fields = input.schema.fields().iter().cloned().map(|mut field| {
            if field.id == document { field.data_type = field.data_type.maybe(); }
            field
        }).collect();
        if self.schema != Schema::new(fields)? { return Self::invalid_relation("Patch gap schema must make only its document nullable"); }
        Ok(())
    }

    fn validate_join(&self, left: &Self, right: &Self, kind: JoinKind, condition: &Option<Expr>) -> Result<()> {
        if !relation_step::cross_join_condition_valid(kind == JoinKind::Cross, condition.is_some()) {
            return Self::invalid_relation("Cross join cannot declare a condition");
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
                if !self.schema.fields().iter().eq(input.schema.fields().iter().chain([element]).chain(ordinality.iter())) {
                    return Self::invalid_relation("Unnest fields differ from output schema");
                }
                Ok(())
            }
            RelationNode::PatchGaps { input, iid, valid_from, valid_to, document, .. } => {
                self.validate_patch_gaps(input, *iid, *valid_from, *valid_to, *document)
            }
            RelationNode::Effect { input, output, .. } => {
                if !self.schema.fields().iter().eq(input.schema.fields().iter().chain([output])) {
                    return Self::invalid_relation("Effect schema differs from its input and output");
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn validate_node_misc(&self) -> Result<()> {
        match &self.node {
            RelationNode::Set { left, right, .. } => self.validate_set(left, right),
            RelationNode::List { element, .. } | RelationNode::ColumnTable { element, .. } => {
                if self.schema.fields() != [element.clone()] { return Self::invalid_relation("List schema differs from its element"); }
                Ok(())
            }
            RelationNode::Ordinality { input, field, .. } => {
                if field.data_type != LogicalType::Scalar(ScalarType::I64) { return Self::invalid_relation("Ordinality requires an I64 result"); }
                if !self.schema.fields().iter().eq(input.schema.fields().iter().chain([field])) { return Self::invalid_relation("Ordinality schema differs from its input and result"); }
                Ok(())
            }
            _ => self.validate_node_misc_tail(),
        }
    }

    fn validate_node_let_and_passthrough(&self) -> Result<()> {
        match &self.node {
            RelationNode::Let { binding, body } => {
                if binding.name.is_empty() { return Self::invalid_relation("Materialized binding name is empty"); }
                if self.schema != body.schema { return Self::invalid_relation("Let output differs from its body schema"); }
                Ok(())
            }
            RelationNode::Reference { binding } => {
                if self.schema != binding.relation.schema { return Self::invalid_relation("Reference differs from its bound relation schema"); }
                Ok(())
            }
            RelationNode::Filter { input, .. } | RelationNode::Sort { input, .. } | RelationNode::SortLimit { input, .. }
            | RelationNode::Limit { input, .. } | RelationNode::Distinct { input } => {
                if self.schema != input.schema { return Self::invalid_relation("Pass-through operator changes its schema"); }
                Ok(())
            }
            _ => self.validate_node_join_and_agg(),
        }
    }

    fn validate_node_projection_and_let(&self) -> Result<()> {
        match &self.node {
            RelationNode::Project { expressions, .. } | RelationNode::Rename { expressions, .. } => {
                if !self.schema.fields().iter().eq(expressions.iter().map(|expr| &expr.field)) {
                    return Self::invalid_relation("Projection fields differ from output schema");
                }
                Ok(())
            }
            RelationNode::Extend { input, expressions } => {
                let expected = input.schema().fields().iter().chain(expressions.iter().map(|expr| &expr.field));
                if !self.schema.fields().iter().eq(expected) {
                    return Self::invalid_relation("Extension schema differs from its input and appended fields");
                }
                Ok(())
            }
            _ => self.validate_node_let_and_passthrough(),
        }
    }

    fn validate_literal_pages(&self, pages: &LiteralArrowPages) -> Result<()> {
        if pages.pages().iter().any(|page| page.as_record_batch().num_columns() != self.schema.len()) {
            return Self::invalid_relation("Literal page row width differs from schema");
        }
        Ok(())
    }

    fn validate_inline_values(&self, rows: &[Vec<Expr>]) -> Result<()> {
        if rows.iter().any(|row| row.len() != self.schema.len()) { return Self::invalid_relation("VALUES row width differs from schema"); }
        Ok(())
    }

    fn validate_values_node(&self) -> Result<()> {
        match &self.node {
            RelationNode::Values { rows } => self.validate_inline_values(rows),
            RelationNode::LiteralPages { pages } => {
                if pages.iter().flatten().any(|row| row.len() != self.schema.len()) { return Self::invalid_relation("Literal page row width differs from schema"); }
                Ok(())
            }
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
