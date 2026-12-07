//! Single immutable `FunctionCatalog` and closed callable identities for SQL and XTQL
//! (Pass I §3.2, M4, M6, M7, M8, M9, M12a).
//!
//! - Separate closed identities per callable kind (`ScalarId`, `AggregateId`, `WindowId`,
//!   `TableFnId`), each with an `Extension(ExtensionFnId)` variant.
//! - `Nameable::{Named { canonical, aliases }, SyntaxOnly}` guarantees every nameable callable has
//!   a canonical spelling.
//! - `Body::{Compute, Effect}` ensures a scalar def's overloads are all `Compute` or all `Effect`,
//!   so a union-typed call can never mix kernels and effects (M12a).
//! - `FunctionCatalog` is assembled once by the host from builtins and extensions (clashes are
//!   assembly errors) and resolves names surface-free to `Resolved::{Scalar, Aggregate, Window, Table}`.

use std::collections::BTreeMap;

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
};
use serde::{Deserialize, Serialize};

use crate::aggregate::AggregateDef;
use crate::kernel::Kernel;
use crate::types::{is_float_scalar, is_integer_scalar, is_numeric_scalar, is_temporal_scalar, least_upper_bound};
use crate::volatility::Volatility;

/// Stable host-assigned identity for an extension callable supplied through pass A's seam.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ExtensionFnId(pub u64);

/// Built-in effect kind awaited by operators through pass G's effect port (Pass I M12a).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum BuiltinEffect {
    Sleep,
}

/// Stable identity for an effect overload executed through pass G's `execute(EffectId, args)` port.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum EffectId {
    Builtin(BuiltinEffect),
    Extension(ExtensionFnId),
}

/// Closed identity for every scalar callable (builtins + host extensions).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ScalarId {
    // Arithmetic & math
    Add, Sub, Mul, Div, Mod, Negate,
    Abs, Ceil, Floor, Round, Power, Sqrt, Exp, Ln, Log, Log10,
    Sin, Cos, Tan, Asin, Acos, Atan, Sinh, Cosh, Tanh,
    Greatest, Least,
    // Comparison & predicates
    Eq, NotEq, Lt, LtEq, Gt, GtEq, StrictEq, NullEq, DistinctFrom,
    Compare, CompareNullsFirst, CompareNullsLast,
    IsNull, IsTrue, IsFalse, Not,
    Boolean, BooleanPred, NilPred, NumberPred, IntegerPred, FloatPred, KeywordPred, ListPred, MapPred, FalsePred,
    // Bitwise
    BitAnd, BitOr, BitXor, BitNot, BitShiftLeft, BitShiftRight,
    // String & regex
    Concat, Length, OctetLength, Lower, Upper, Trim, Ltrim, Rtrim,
    Substring, Overlay, Position, OctetPosition, Replace, Reverse, SplitPart,
    Format, QuoteIdent, ParseIdent, Like, Ilike, LikeRegex, RegexpReplace, Str,
    // Temporal
    CurrentTimestamp, CurrentDate, CurrentTime, CurrentTimezone,
    LocalDate, LocalTime, LocalTimestamp,
    DateTrunc, DateBin, Extract, Age, RangeBins, EpochNanosBe, MultiFieldInterval,
    // Period
    Period, PeriodLower, PeriodUpper, LowerInf, UpperInf,
    PeriodContains, PeriodEquals, PeriodOverlaps,
    PeriodStrictlyContains, PeriodStrictlyOverlaps,
    PeriodPrecedes, PeriodStrictlyPrecedes, PeriodImmediatelyPrecedes,
    PeriodSucceeds, PeriodStrictlySucceeds, PeriodImmediatelySucceeds,
    PeriodLags, PeriodStrictlyLags, PeriodImmediatelyLags,
    PeriodLeads, PeriodStrictlyLeads, PeriodImmediatelyLeads,
    // Collection, URI, Keyword, Patch
    Nth, GetField, Cardinality, ArrayLength, ArrayLower, ArrayUpper, TrimArray,
    Coalesce, Nullif,
    Keyword, LocalName, Namespace,
    UriScheme, UriUserInfo, UriHost, UriPort, UriPath, UriQuery, UriFragment,
    Patch, EntitySortKey,
    // Session / catalog info
    CurrentUser, CurrentDatabase, CurrentSchema, CurrentSchemas, CurrentSetting,
    Version, XtVersion, SnapshotToken,
    FormatType, ColDescription, PgIndexamHasProperty,
    PgGetExpr, PgGetIndexdef, PgGetUserbyid, PgTableIsVisible,
    HasTablePrivilege, HasSchemaPrivilege, HasAnyColumnPrivilege,
    // Search & vector
    SearchScore, SearchLength, SearchCorpusFingerprint, RankAdmittedCount,
    CosineDistance, CosineDistanceF32, ApproximateNearest,
    // Spatial (pure rtdb-geometry)
    SpatialMatch, SpatialDistance,
    StContains, StIntersects, StWithin, StDistance, StArea, StLength, StAsText, StGeomFromText,
    // Volatile & effects
    Random, GenRandomUuid,
    Sleep,
    // Host extension
    Extension(ExtensionFnId),
}

/// Closed identity for every aggregate function (aliases resolve to these canonical ids).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum AggregateId {
    Count,
    CountStar,
    Sum,
    Avg,
    Min,
    Max,
    BoolAnd,
    BoolOr,
    ArrayAgg,
    StringAgg,
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
    PercentileCont,
    PercentileDisc,
    VecAgg,
    Extension(ExtensionFnId),
}

/// Closed identity for every window-only function (a window node holds `WindowId` or `AggregateId`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum WindowId {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    NthValue,
    Extension(ExtensionFnId),
}

/// Closed identity for every table-valued function (`range`/`generate_series` are table functions, M8).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TableFnId {
    Range,
    GenerateSeries,
    Unnest,
    Extension(ExtensionFnId),
}

/// Non-empty callable name list or syntax-only marker (Pass I §3.2, M6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Nameable {
    Named {
        canonical: &'static str,
        aliases: &'static [&'static str],
    },
    SyntaxOnly,
}

impl Nameable {
    pub const fn named(canonical: &'static str) -> Self {
        Self::Named { canonical, aliases: &[] }
    }

    pub const fn with_aliases(canonical: &'static str, aliases: &'static [&'static str]) -> Self {
        Self::Named { canonical, aliases }
    }

    pub const fn canonical(&self) -> Option<&'static str> {
        match self {
            Self::Named { canonical, .. } => Some(*canonical),
            Self::SyntaxOnly => None,
        }
    }

    pub fn all_names(&self) -> Vec<&'static str> {
        match self {
            Self::Named { canonical, aliases } => {
                let mut out = Vec::with_capacity(1 + aliases.len());
                out.push(*canonical);
                out.extend_from_slice(aliases);
                out
            }
            Self::SyntaxOnly => Vec::new(),
        }
    }
}

/// Type pattern matching one argument slot of an overload (includes `Null` replacing `UntypedNullsFirst`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypePattern {
    Any,
    Null,
    Bool,
    Int,
    Float,
    Numeric,
    Decimal,
    Text,
    Binary,
    Date,
    Time,
    Timestamp,
    Temporal,
    Duration,
    Interval,
    Period,
    List,
    Struct,
    Uuid,
    Uri,
    Keyword,
    Oid,
    Exact(ScalarType),
}

impl TypePattern {
    pub fn matches(&self, ty: &LogicalType) -> bool {
        if matches!(self, Self::Any) {
            return true;
        }
        if matches!(ty, LogicalType::Null | LogicalType::Nothing) {
            return true;
        }
        let inner = match ty {
            LogicalType::Maybe(inner) => inner.as_ref(),
            other => other,
        };
        match (self, inner) {
            (Self::Null, LogicalType::Null | LogicalType::Nothing) => true,
            (Self::Bool, LogicalType::Scalar(ScalarType::Bool)) => true,
            (Self::Int, LogicalType::Scalar(s)) => is_integer_scalar(s),
            (Self::Float, LogicalType::Scalar(s)) => is_float_scalar(s),
            (Self::Numeric, LogicalType::Scalar(s)) => is_numeric_scalar(s),
            (Self::Decimal, LogicalType::Scalar(ScalarType::Decimal { .. })) => true,
            (Self::Text, LogicalType::Scalar(ScalarType::Utf8)) => true,
            (Self::Binary, LogicalType::Scalar(ScalarType::Binary | ScalarType::FixedSizeBinary(_))) => true,
            (Self::Date, LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli)) => true,
            (Self::Time, LogicalType::Scalar(ScalarType::Time { .. })) => true,
            (Self::Timestamp, LogicalType::Scalar(ScalarType::Timestamp { .. })) => true,
            (Self::Temporal, LogicalType::Scalar(s)) => is_temporal_scalar(s),
            (Self::Duration, LogicalType::Scalar(ScalarType::Duration(_))) => true,
            (Self::Interval, LogicalType::Scalar(ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro)) => true,
            (Self::Period, LogicalType::List { kind: rtdb_value::logical::ListKind::TimestampTzRange, .. }) => true,
            (Self::List, LogicalType::List { .. }) => true,
            (Self::Struct, LogicalType::Struct(_)) => true,
            (Self::Uuid, LogicalType::Scalar(ScalarType::Uuid)) => true,
            (Self::Uri, LogicalType::Scalar(ScalarType::Uri)) => true,
            (Self::Keyword, LogicalType::Scalar(ScalarType::Keyword)) => true,
            (Self::Oid, LogicalType::Scalar(ScalarType::Oid | ScalarType::RegClass | ScalarType::RegProc)) => true,
            (Self::Exact(expected), LogicalType::Scalar(actual)) => expected == actual,
            _ => false,
        }
    }
}

/// Parameter arity and type pattern list for an overload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Params {
    Fixed(Vec<TypePattern>),
    Variadic { min: usize, pattern: TypePattern },
}

impl Params {
    pub fn fixed(patterns: impl Into<Vec<TypePattern>>) -> Self {
        Self::Fixed(patterns.into())
    }

    pub fn matches(&self, args: &[LogicalType]) -> bool {
        match self {
            Self::Fixed(patterns) => {
                args.len() == patterns.len()
                    && args.iter().zip(patterns.iter()).all(|(arg, pat)| pat.matches(arg))
            }
            Self::Variadic { min, pattern } => {
                args.len() >= *min && args.iter().all(|arg| pattern.matches(arg))
            }
        }
    }
}

/// Result-type derivation rule tied directly to the overload's kernel.
#[derive(Clone)]
pub enum ResultRule {
    Fixed(LogicalType),
    FixedNullable(LogicalType),
    SameAsArg(usize),
    PromoteArgs,
    Derived(fn(&[LogicalType]) -> Result<LogicalType>),
}

impl std::fmt::Debug for ResultRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fixed(ty) => f.debug_tuple("Fixed").field(ty).finish(),
            Self::FixedNullable(ty) => f.debug_tuple("FixedNullable").field(ty).finish(),
            Self::SameAsArg(idx) => f.debug_tuple("SameAsArg").field(idx).finish(),
            Self::PromoteArgs => f.write_str("PromoteArgs"),
            Self::Derived(_) => f.write_str("Derived"),
        }
    }
}

impl ResultRule {
    pub fn derive(&self, args: &[LogicalType]) -> Result<LogicalType> {
        let any_nullable = args.iter().any(LogicalType::nullable);
        match self {
            Self::Fixed(ty) => Ok(ty.clone()),
            Self::FixedNullable(ty) => Ok(if any_nullable { ty.clone().maybe() } else { ty.clone() }),
            Self::SameAsArg(idx) => args.get(*idx).cloned().ok_or_else(|| {
                Anomaly::incorrect("rtdb.lang/arity", "Argument index out of bounds for ResultRule")
            }),
            Self::PromoteArgs => least_upper_bound(args).ok_or_else(|| {
                Anomaly::incorrect("xtdb.expression/function-type-mismatch", "Incompatible argument types")
            }),
            Self::Derived(func) => func(args),
        }
    }
}

/// Stable index of an overload within its owning [`FunctionDef`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OverloadIndex(pub u16);

/// One compute overload carrying type patterns, result rule, kernel, and volatility.
#[derive(Clone, Debug)]
pub struct ComputeOverload {
    pub params: Params,
    pub result: ResultRule,
    pub kernel: Kernel,
    pub volatility: Volatility,
}

/// Signature of a suspending effect overload (has NO synchronous kernel, Pass I M12a).
#[derive(Clone, Debug)]
pub struct EffectSignature {
    pub id: EffectId,
    pub params: Params,
    pub result: ResultRule,
}

/// One effect overload.
#[derive(Clone, Debug)]
pub struct EffectOverload {
    pub signature: EffectSignature,
}

/// All overloads of a scalar def are either `Compute` or `Effect`, never mixed (Pass I M12a).
#[derive(Clone, Debug)]
pub enum Body {
    Compute(Vec<ComputeOverload>),
    Effect(Vec<EffectOverload>),
}

/// Conceptual per-overload evaluation view (`Compute { kernel, volatility } | Effect(EffectSignature)`).
#[derive(Clone, Debug)]
pub enum Evaluation<'a> {
    Compute { kernel: Kernel, volatility: Volatility },
    Effect(&'a EffectSignature),
}

/// Single definition of a scalar callable (names + body of overloads).
#[derive(Clone, Debug)]
pub struct FunctionDef {
    pub id: ScalarId,
    pub names: Nameable,
    pub body: Body,
}

/// Single definition of a window-only callable.
#[derive(Clone, Debug)]
pub struct WindowDef {
    pub id: WindowId,
    pub names: Nameable,
    pub params: Params,
    pub result: ResultRule,
}

/// Single definition of a table-valued callable (`range`, `generate_series`, `unnest`, extensions).
#[derive(Clone, Debug)]
pub struct TableFnDef {
    pub id: TableFnId,
    pub names: Nameable,
    pub params: Params,
}

/// Surface-free resolution result from [`FunctionCatalog::resolve`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Resolved {
    Scalar(ScalarId),
    Aggregate(AggregateId),
    Window(WindowId),
    Table(TableFnId),
}

/// Plan-stored handle identifying a selected compute overload (no spelling stored, Pass I M9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ComputeHandle {
    pub scalar: ScalarId,
    pub overload: OverloadIndex,
    pub volatility: Volatility,
}

/// Plan-stored handle identifying a selected effect overload for a hoisted plan `Effect` node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EffectHandle {
    pub scalar: ScalarId,
    pub overload: OverloadIndex,
    pub effect: EffectId,
}

/// Compute-only dispatch stored on `rtdb-plan::Expr::Call` (effects are unrepresentable here, M12a).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ComputeDispatch {
    Single(ComputeHandle),
    PerLeg(Vec<(Vec<LogicalType>, ComputeHandle)>),
}

impl ComputeDispatch {
    pub fn volatility(&self) -> Volatility {
        match self {
            Self::Single(h) => h.volatility,
            Self::PerLeg(legs) => legs
                .iter()
                .fold(Volatility::Immutable, |acc, (_, h)| acc.combine(h.volatility)),
        }
    }

    pub fn scalar_id(&self) -> ScalarId {
        match self {
            Self::Single(h) => h.scalar,
            Self::PerLeg(legs) => legs[0].1.scalar,
        }
    }
}

/// Effect-only dispatch stored on `rtdb-plan`'s hoisted `Effect` plan node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectDispatch {
    Single(EffectHandle),
    PerLeg(Vec<(Vec<LogicalType>, EffectHandle)>),
}

/// Result of overload selection at bind time: either a compute expression or a hoisted effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Selected {
    Compute {
        dispatch: ComputeDispatch,
        result_type: LogicalType,
    },
    Effect {
        dispatch: EffectDispatch,
        result_type: LogicalType,
    },
}

/// Immutable catalog of all builtins and assembled host extensions, shared read-only by SQL and XTQL.
#[derive(Clone)]
pub struct FunctionCatalog {
    by_name: BTreeMap<String, Resolved>,
    scalars: BTreeMap<ScalarId, FunctionDef>,
    aggregates: BTreeMap<AggregateId, AggregateDef>,
    windows: BTreeMap<WindowId, WindowDef>,
    tables: BTreeMap<TableFnId, TableFnDef>,
}

impl FunctionCatalog {
    /// Builds the catalog containing all built-in RTDB callables (used directly in crate tests).
    pub fn builtins() -> Self {
        FunctionCatalogBuilder::with_builtins()
            .build()
            .expect("built-in RTDB function catalog has no name clashes")
    }

    /// Returns a process-wide immutable reference to the built-in RTDB function catalog.
    pub fn shared_builtins() -> &'static Self {
        static BUILTINS: std::sync::OnceLock<FunctionCatalog> = std::sync::OnceLock::new();
        BUILTINS.get_or_init(Self::builtins)
    }

    /// Surface-free name lookup (expects already-canonical lowercase snake_case spelling).
    pub fn resolve(&self, name: &str) -> Option<Resolved> {
        self.by_name.get(name).copied()
    }

    pub fn scalar(&self, id: ScalarId) -> Option<&FunctionDef> {
        self.scalars.get(&id)
    }

    pub fn aggregate(&self, id: AggregateId) -> Option<&AggregateDef> {
        self.aggregates.get(&id)
    }

    pub fn window(&self, id: WindowId) -> Option<&WindowDef> {
        self.windows.get(&id)
    }

    pub fn table_fn(&self, id: TableFnId) -> Option<&TableFnDef> {
        self.tables.get(&id)
    }

    /// Canonical display name for EXPLAIN output (Pass I M9).
    pub fn canonical_scalar_name(&self, id: ScalarId) -> Option<&'static str> {
        self.scalars.get(&id).and_then(|d| d.names.canonical())
    }

    /// Looks up the concrete [`ComputeOverload`] for a plan-stored [`ComputeHandle`].
    pub fn compute_overload(&self, handle: ComputeHandle) -> Result<&ComputeOverload> {
        let def = self.scalars.get(&handle.scalar).ok_or_else(|| {
            Anomaly::fault("rtdb.lang/unknown-scalar", format!("Missing scalar def {:?}", handle.scalar))
        })?;
        match &def.body {
            Body::Compute(overloads) => overloads.get(usize::from(handle.overload.0)).ok_or_else(|| {
                Anomaly::fault("rtdb.lang/unknown-overload", "Overload index out of bounds")
            }),
            Body::Effect(_) => Err(Anomaly::fault(
                "rtdb.lang/effect-as-compute",
                "Effect callable cannot be dispatched as compute",
            )),
        }
    }

    /// Selects the overload(s) for `id` given argument logical types, handling union-typed arguments
    /// via `PerLeg` dispatch (Pass I §3.2, M4, M12a).
    pub fn select_scalar(&self, id: ScalarId, arg_types: &[LogicalType]) -> Result<Selected> {
        let def = self.scalars.get(&id).ok_or_else(|| {
            Anomaly::incorrect("xtdb/unknown-function", format!("Unknown function {:?}", id))
        })?;
        let has_union = arg_types.iter().any(|t| matches!(t, LogicalType::Union(_)));

        match &def.body {
            Body::Compute(overloads) => {
                if !has_union {
                    let (idx, ov) = find_compute_overload(def, overloads, arg_types)?;
                    let result_type = ov.result.derive(arg_types)?;
                    return Ok(Selected::Compute {
                        dispatch: ComputeDispatch::Single(ComputeHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            volatility: ov.volatility,
                        }),
                        result_type,
                    });
                }
                let combos = union_combinations(arg_types);
                let mut entries = Vec::with_capacity(combos.len());
                let mut results = Vec::with_capacity(combos.len());
                for combo in combos {
                    let (idx, ov) = find_compute_overload(def, overloads, &combo)?;
                    results.push(ov.result.derive(&combo)?);
                    entries.push((
                        combo,
                        ComputeHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            volatility: ov.volatility,
                        },
                    ));
                }
                Ok(Selected::Compute {
                    dispatch: ComputeDispatch::PerLeg(entries),
                    result_type: LogicalType::join_all(&results),
                })
            }
            Body::Effect(overloads) => {
                if !has_union {
                    let (idx, ov) = find_effect_overload(def, overloads, arg_types)?;
                    let result_type = ov.signature.result.derive(arg_types)?;
                    return Ok(Selected::Effect {
                        dispatch: EffectDispatch::Single(EffectHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            effect: ov.signature.id,
                        }),
                        result_type,
                    });
                }
                let combos = union_combinations(arg_types);
                let mut entries = Vec::with_capacity(combos.len());
                let mut results = Vec::with_capacity(combos.len());
                for combo in combos {
                    let (idx, ov) = find_effect_overload(def, overloads, &combo)?;
                    results.push(ov.signature.result.derive(&combo)?);
                    entries.push((
                        combo,
                        EffectHandle {
                            scalar: id,
                            overload: OverloadIndex(idx as u16),
                            effect: ov.signature.id,
                        },
                    ));
                }
                Ok(Selected::Effect {
                    dispatch: EffectDispatch::PerLeg(entries),
                    result_type: LogicalType::join_all(&results),
                })
            }
        }
    }

    /// Produces a filtered view of this catalog for per-database enablement (Pass I M7).
    pub fn filtered(&self, allow: impl Fn(Resolved) -> bool) -> Self {
        let mut by_name = BTreeMap::new();
        for (name, &resolved) in &self.by_name {
            if allow(resolved) {
                by_name.insert(name.clone(), resolved);
            }
        }
        Self {
            by_name,
            scalars: self.scalars.clone(),
            aggregates: self.aggregates.clone(),
            windows: self.windows.clone(),
            tables: self.tables.clone(),
        }
    }
}

fn find_compute_overload<'a>(
    def: &FunctionDef,
    overloads: &'a [ComputeOverload],
    args: &[LogicalType],
) -> Result<(usize, &'a ComputeOverload)> {
    overloads
        .iter()
        .enumerate()
        .find(|(_, ov)| ov.params.matches(args))
        .ok_or_else(|| {
            Anomaly::incorrect(
                "xtdb.expression/function-type-mismatch",
                format!(
                    "No matching overload for {} with {} argument(s): {:?}",
                    def.names.canonical().unwrap_or("<syntax-op>"),
                    args.len(),
                    args
                ),
            )
        })
}

fn find_effect_overload<'a>(
    def: &FunctionDef,
    overloads: &'a [EffectOverload],
    args: &[LogicalType],
) -> Result<(usize, &'a EffectOverload)> {
    overloads
        .iter()
        .enumerate()
        .find(|(_, ov)| ov.signature.params.matches(args))
        .ok_or_else(|| {
            Anomaly::incorrect(
                "xtdb.expression/function-type-mismatch",
                format!(
                    "No matching effect overload for {} with {} argument(s): {:?}",
                    def.names.canonical().unwrap_or("<effect>"),
                    args.len(),
                    args
                ),
            )
        })
}

fn union_combinations(arg_types: &[LogicalType]) -> Vec<Vec<LogicalType>> {
    let mut combos = vec![Vec::with_capacity(arg_types.len())];
    for ty in arg_types {
        let legs: Vec<LogicalType> = ty.legs().into_iter().collect();
        let legs = if legs.is_empty() { vec![LogicalType::Null] } else { legs };
        let mut next = Vec::with_capacity(combos.len() * legs.len());
        for prefix in &combos {
            for leg in &legs {
                let mut extended = prefix.clone();
                extended.push(leg.clone());
                next.push(extended);
            }
        }
        combos = next;
    }
    combos
}

/// Host-assembly builder for [`FunctionCatalog`], rejecting duplicate names as assembly errors (M7).
#[derive(Default)]
pub struct FunctionCatalogBuilder {
    scalars: Vec<FunctionDef>,
    aggregates: Vec<AggregateDef>,
    windows: Vec<WindowDef>,
    tables: Vec<TableFnDef>,
}

impl FunctionCatalogBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_builtins() -> Self {
        Self {
            scalars: crate::functions::builtin_scalars(),
            aggregates: crate::aggregate::builtin_aggregates(),
            windows: crate::functions::builtin_windows(),
            tables: crate::functions::builtin_table_fns(),
        }
    }

    pub fn add_scalar(mut self, def: FunctionDef) -> Self {
        self.scalars.push(def);
        self
    }

    pub fn add_aggregate(mut self, def: AggregateDef) -> Self {
        self.aggregates.push(def);
        self
    }

    pub fn add_window(mut self, def: WindowDef) -> Self {
        self.windows.push(def);
        self
    }

    pub fn add_table_fn(mut self, def: TableFnDef) -> Self {
        self.tables.push(def);
        self
    }

    pub fn build(self) -> Result<FunctionCatalog> {
        let mut by_name = BTreeMap::new();
        let mut scalars = BTreeMap::new();
        let mut aggregates = BTreeMap::new();
        let mut windows = BTreeMap::new();
        let mut tables = BTreeMap::new();

        let mut register_names = |names: &Nameable, resolved: Resolved| -> Result<()> {
            for name in names.all_names() {
                let key = name.to_ascii_lowercase();
                if let Some(existing) = by_name.insert(key.clone(), resolved) {
                    return Err(Anomaly::incorrect(
                        "rtdb.lang/catalog-name-clash",
                        format!("Duplicate callable name '{key}' ({existing:?} vs {resolved:?})"),
                    ));
                }
            }
            Ok(())
        };

        for def in self.scalars {
            let id = def.id;
            register_names(&def.names, Resolved::Scalar(id))?;
            if scalars.insert(id, def).is_some() {
                return Err(Anomaly::incorrect(
                    "rtdb.lang/catalog-id-clash",
                    format!("Duplicate scalar id {id:?}"),
                ));
            }
        }
        for def in self.aggregates {
            let id = def.id;
            register_names(&def.names, Resolved::Aggregate(id))?;
            if aggregates.insert(id, def).is_some() {
                return Err(Anomaly::incorrect(
                    "rtdb.lang/catalog-id-clash",
                    format!("Duplicate aggregate id {id:?}"),
                ));
            }
        }
        for def in self.windows {
            let id = def.id;
            register_names(&def.names, Resolved::Window(id))?;
            if windows.insert(id, def).is_some() {
                return Err(Anomaly::incorrect(
                    "rtdb.lang/catalog-id-clash",
                    format!("Duplicate window id {id:?}"),
                ));
            }
        }
        for def in self.tables {
            let id = def.id;
            register_names(&def.names, Resolved::Table(id))?;
            if tables.insert(id, def).is_some() {
                return Err(Anomaly::incorrect(
                    "rtdb.lang/catalog-id-clash",
                    format!("Duplicate table function id {id:?}"),
                ));
            }
        }

        Ok(FunctionCatalog {
            by_name,
            scalars,
            aggregates,
            windows,
            tables,
        })
    }
}
