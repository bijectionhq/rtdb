//! Bound expression `Program` with `Lowered | RowOnly` lowering and run-constant slot assignment
//! (Pass I §3.3, M12a, M12b, D1).
//!
//! - `Program::bind(expr, schema, catalog)` is total for every valid compute `Expr` (effects are
//!   hoisted to plan `Effect` nodes before binding a `Program`).
//! - Lowering to `ProgramNode::Lowered` vs `ProgramNode::RowOnly` is decided once at bind time
//!   from the recorded dispatch and whether the selected kernel needs polymorphic row values.
//! - Every constant subtree whose volatility is at most `Volatility::Stable` (including inside
//!   conditional selection branches) receives a [`RunConstSlot`] for lazy memoisation on first reach.

use rtdb_lang::{
    CastPlan, ComputeDispatch, FunctionCatalog, ScalarId, Selected, Volatility, like::LikeProgram,
};
use rtdb_plan::{
    BinaryOp, ColumnId, Expr, Schema, SubscriptBase, UnaryOp, parameters::ParameterIndex,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    order::PredicateOrder,
    temporal_text::DurationLiteral,
    value::Value,
}};

#[path = "program_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod program_step;
use program_step as step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod program_w42_step;
use program_w42_step::{Binary, lower_binary};

/// The overloads for the admitted operand types, including nullable and union legs.
#[derive(Clone, Debug)]
pub struct BoundOperator<const N: usize> {
    pub(crate) scalar: ScalarId,
    pub(crate) column: Option<rtdb_lang::ComputeHandle>,
    rows: Vec<([LogicalType; N], Result<BoundKernel>)>,
}

pub(crate) type BoundKernel = (rtdb_lang::Kernel, LogicalType);

impl<const N: usize> BoundOperator<N> {
    fn new(scalar: ScalarId, types: [&LogicalType; N], catalog: &FunctionCatalog) -> Self {
        let declared = types.map(Clone::clone);
        let selected = catalog.select_scalar(scalar, &declared);
        let column = Self::column_handle(&selected, &declared, catalog);
        if types.iter().all(|ty| ty.is_plain_leg()) {
            let kernel = selected.and_then(|selected| Self::bind_selected(selected, catalog));
            return Self { scalar, column, rows: vec![(declared, kernel)] };
        }
        let rows = Self::signatures(types, &declared).into_iter().map(|signature| {
            let selection = if signature == declared {
                selected.clone()
            } else {
                catalog.select_scalar(scalar, &signature)
            };
            let kernel = selection.and_then(|selected| Self::bind_selected(selected, catalog));
            (signature, kernel)
        }).collect();
        Self { scalar, column, rows }
    }

    /// The overload that runs over whole columns, where the declared types select one.
    fn column_handle(
        selected: &Result<Selected>, declared: &[LogicalType; N], catalog: &FunctionCatalog,
    ) -> Option<rtdb_lang::ComputeHandle> {
        let Ok(Selected::Compute { dispatch: ComputeDispatch::Single(handle), .. }) = selected else { return None };
        let columnar = catalog.compute_overload(*handle).is_ok_and(|overload| overload.kernel.is_columnar());
        step::column_kernel(declared.contains(&LogicalType::Nothing), columnar).then_some(*handle)
    }

    /// Every choice of one leg for each operand, in first-seen order.
    fn signatures(types: [&LogicalType; N], declared: &[LogicalType; N]) -> Vec<[LogicalType; N]> {
        use std::borrow::Cow;
        if declared.contains(&LogicalType::Nothing) { return Vec::new(); }
        let mut signatures = Cow::Borrowed(std::slice::from_ref(declared));
        for (index, ty) in types.into_iter().enumerate() {
            if ty.is_plain_leg() { continue; }
            signatures = Cow::Owned(match ty {
                LogicalType::Maybe(value) if matches!(value.as_ref(), LogicalType::Scalar(_)) => {
                    Self::expand(&signatures, index, [value.as_ref(), &LogicalType::Null].into_iter())
                }
                _ => Self::expand(&signatures, index, ty.legs().iter()),
            });
        }
        signatures.into_owned()
    }

    fn expand<'a>(
        signatures: &[[LogicalType; N]], index: usize, legs: impl ExactSizeIterator<Item = &'a LogicalType> + Clone,
    ) -> Vec<[LogicalType; N]> {
        let mut expanded = Vec::with_capacity(signatures.len().saturating_mul(legs.len()));
        for signature in signatures {
            for leg in legs.clone() {
                #[allow(clippy::indexing_slicing, reason = "The generated array and signature have the same length N.")]
                expanded.push(std::array::from_fn(|i| if i == index { leg.clone() } else { signature[i].clone() }));
            }
        }
        expanded
    }

    pub(crate) fn row(&self, types: &[LogicalType; N]) -> Option<&Result<BoundKernel>> {
        self.rows.iter().find(|(signature, _)| signature == types).map(|(_, kernel)| kernel)
    }

    fn kernel_bytes(kernel: &Result<BoundKernel>) -> Result<usize> {
        match kernel {
            Ok((_, result)) => result.retained_bytes(),
            Err(error) => Ok(error.message.as_ref().map_or(0, String::capacity)),
        }
    }

    fn retained_bytes(&self) -> Result<usize> {
        let mut bytes = rtdb_budget::allocation::checked_mul(self.rows.capacity(), std::mem::size_of::<([LogicalType; N], Result<BoundKernel>)>())?;
        for (types, kernel) in &self.rows {
            for ty in types {
                bytes = rtdb_budget::allocation::checked_add(bytes, ty.retained_bytes()?)?;
            }
            let retained = Self::kernel_bytes(kernel)?;
            bytes = rtdb_budget::allocation::checked_add(bytes, retained)?;
        }
        Ok(bytes)
    }

    pub(crate) fn resolve(scalar: ScalarId, types: &[LogicalType; N], catalog: &FunctionCatalog) -> Result<BoundKernel> {
        Self::bind_selected(catalog.select_scalar(scalar, types)?, catalog)
    }

    fn bind_selected(selected: Selected, catalog: &FunctionCatalog) -> Result<BoundKernel> {
        match selected {
            Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } => {
                Ok((catalog.compute_overload(handle)?.kernel, result_type))
            }
            _ => Err(Anomaly::from_code(crate::errors::EFFECT_IN_PROGRAM, "Operator must resolve to one compute overload")),
        }
    }
}

/// Index into [`crate::run::ProgramRun`]'s lazy run-constant slot table (Pass I M12b).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunConstSlot(pub usize);

/// Index into the draws that [`crate::run::ProgramRun`] keeps for the volatile expressions of a page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DrawSlot(pub usize);

/// Compiled or dynamic pattern for `LIKE` / `ILIKE` evaluation.
#[derive(Clone, Debug)]
pub enum LikePattern {
    Compiled(LikeProgram),
    Dynamic(Box<ProgramNode>),
}

/// Exactly two node kinds decided at `Program::bind` from the recorded [`rtdb_lang::Kernel`].
#[derive(Clone, Debug)]
pub enum ProgramNode {
    Lowered(LoweredNode),
    RowOnly(RowOnlyNode),
}

impl ProgramNode {
    pub fn is_lowered(&self) -> bool {
        matches!(self, Self::Lowered(_))
    }

    pub fn data_type(&self) -> &LogicalType {
        match self {
            Self::Lowered(node) => node.data_type(),
            Self::RowOnly(node) => node.data_type(),
        }
    }
}

/// Columnar / lowered node evaluated over `ColumnBatch` and `Operand`.
#[derive(Clone, Debug)]
pub enum LoweredNode {
    Literal {
        value: Value,
        data_type: LogicalType,
    },
    Column {
        index: usize,
        data_type: LogicalType,
    },
    Parameter {
        index: ParameterIndex,
        data_type: LogicalType,
    },
    Correlated {
        depth: usize,
        id: ColumnId,
        data_type: LogicalType,
    },
    RunConst {
        slot: RunConstSlot,
        inner: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Call {
        dispatch: ComputeDispatch,
        args: Vec<ProgramNode>,
        result_type: LogicalType,
    },
    TextScore {
        column: ColumnId,
        analyzer: &'static str,
        args: Vec<ProgramNode>,
        result_type: LogicalType,
    },
    /// A volatile expression. The run keeps what it gives for each row of a page (`draws.rs`).
    Drawn {
        slot: DrawSlot,
        inner: Box<ProgramNode>,
    },
    Cast {
        input: Box<ProgramNode>,
        plan: CastPlan,
    },
    Unary {
        op: UnaryOp,
        kernel: Option<BoundOperator<1>>,
        input: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Binary {
        op: BinaryOp,
        kernel: BoundOperator<2>,
        left: Box<ProgramNode>,
        right: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Selection(SelectionNode),
    Field {
        input: Box<ProgramNode>,
        name: String,
        data_type: LogicalType,
    },
    Subscript {
        input: Box<ProgramNode>,
        index: Box<ProgramNode>,
        base: SubscriptBase,
        data_type: LogicalType,
    },
    List {
        items: Vec<ProgramNode>,
        data_type: LogicalType,
    },
    Struct {
        fields: Vec<(String, ProgramNode)>,
        data_type: LogicalType,
    },
    RowCopy {
        columns: Vec<(usize, String, LogicalType)>,
        data_type: LogicalType,
    },
    Like {
        input: Box<ProgramNode>,
        pattern: LikePattern,
        escape: Option<char>,
        case_insensitive: bool,
        negated: bool,
        data_type: LogicalType,
    },
}

/// Conditional selection node lowered into [`crate::program::LoweredNode::Selection`].
#[derive(Clone, Debug)]
pub enum SelectionNode {
    Case {
        volatility: Volatility,
        branches: Vec<(ProgramNode, ProgramNode)>,
        otherwise: Box<ProgramNode>,
        data_type: LogicalType,
    },
    SimpleCase {
        operand: Box<ProgramNode>,
        branches: Vec<(ProgramNode, ProgramNode)>,
        otherwise: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Between {
        operand: Box<ProgramNode>,
        low: Box<ProgramNode>,
        high: Box<ProgramNode>,
        symmetric: bool,
        order: PredicateOrder,
        data_type: LogicalType,
    },
    Coalesce {
        items: Vec<ProgramNode>,
        data_type: LogicalType,
    },
    In {
        input: Box<ProgramNode>,
        values: Vec<ProgramNode>,
        negated: bool,
        data_type: LogicalType,
    },
    And {
        left: Box<ProgramNode>,
        right: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Or {
        left: Box<ProgramNode>,
        right: Box<ProgramNode>,
        data_type: LogicalType,
    },
}

impl SelectionNode {
    pub fn data_type(&self) -> &LogicalType {
        match self {
            Self::Case { data_type, .. }
            | Self::SimpleCase { data_type, .. }
            | Self::Between { data_type, .. }
            | Self::Coalesce { data_type, .. }
            | Self::In { data_type, .. }
            | Self::And { data_type, .. }
            | Self::Or { data_type, .. } => data_type,
        }
    }
}

impl LoweredNode {
    pub fn data_type(&self) -> &LogicalType {
        match self {
            Self::Literal { data_type, .. }
            | Self::Column { data_type, .. }
            | Self::Parameter { data_type, .. }
            | Self::Correlated { data_type, .. }
            | Self::RunConst { data_type, .. }
            | Self::Unary { data_type, .. }
            | Self::Binary { data_type, .. }
            | Self::Field { data_type, .. }
            | Self::Subscript { data_type, .. }
            | Self::List { data_type, .. }
            | Self::Struct { data_type, .. }
            | Self::RowCopy { data_type, .. }
            | Self::Like { data_type, .. }
            | Self::Call { result_type: data_type, .. } | Self::TextScore { result_type: data_type, .. } => data_type,
            Self::Drawn { inner, .. } => inner.data_type(),
            Self::Cast { plan, .. } => plan.result_type(),
            Self::Selection(sel) => sel.data_type(),
        }
    }
}

/// Row-only dispatch for polymorphic or nested value kernels.
#[derive(Clone, Debug)]
pub enum RowOnlyNode {
    Call {
        dispatch: ComputeDispatch,
        args: Vec<ProgramNode>,
        result_type: LogicalType,
    },
    RunConst {
        slot: RunConstSlot,
        inner: Box<ProgramNode>,
        data_type: LogicalType,
    },
}

impl RowOnlyNode {
    pub fn data_type(&self) -> &LogicalType {
        match self {
            Self::Call { result_type, .. } => result_type,
            Self::RunConst { data_type, .. } => data_type,
        }
    }
}

/// Bound executable expression program ready to be driven by [`crate::run::ProgramRun`].
#[derive(Clone, Debug)]
pub struct Program {
    pub(crate) root: ProgramNode,
    pub(crate) result_type: LogicalType,
    pub(crate) run_const_count: usize,
    pub(crate) draw_count: usize,
}

impl Program {
    /// Binds a typed plan [`Expr`] against `schema` and `catalog` into a total [`Program`].
    pub fn bind(expr: &Expr, schema: &Schema, catalog: &FunctionCatalog) -> Result<Self> {
        let mut binder = ProgramBinder {
            schema,
            catalog,
            next_slot: 0,
            next_draw: 0,
        };
        let (root, _) = binder.bind_node(expr)?;
        let result_type = root.data_type().clone();
        Ok(Self {
            root,
            result_type,
            run_const_count: binder.next_slot,
            draw_count: binder.next_draw,
        })
    }

    /// Binds a typed plan [`Expr`] against `schema` using the shared built-in [`FunctionCatalog`].
    pub fn bind_builtin(expr: &Expr, schema: &Schema) -> Result<Self> {
        Self::bind(expr, schema, FunctionCatalog::shared_builtins())
    }

    /// Whether a run draws a value that another run does not give again.
    pub fn draws(&self) -> bool { step::has_draws(self.draw_count) }

    pub fn root(&self) -> &ProgramNode {
        &self.root
    }

    pub fn result_type(&self) -> &LogicalType {
        &self.result_type
    }

    pub fn run_const_count(&self) -> usize {
        self.run_const_count
    }

    /// Estimates retained memory bytes of this bound program for plan-level admission.
    pub fn retained_bytes(&self) -> Result<usize> {
        add_node(add_size(std::mem::size_of::<Self>(), self.result_type.retained_bytes()?)?, &self.root)
    }
}

/// Every [`Expr`] is synchronous compute-only by construction because `Expr::Call` holds
/// [`ComputeDispatch`] and effects exist only as `RelationNode::Effect` (Pass I M12a).
pub fn is_compute_expr(_expr: &Expr) -> bool {
    true
}

/// Refuses a `LIKE` pattern whose last character escapes nothing.
pub(crate) fn dangling_escape() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ESCAPE_SEQUENCE, "LIKE pattern ends with a dangling escape character")
}

fn program_size_error() -> Anomaly {
    Anomaly::from_code(crate::errors::PROGRAM_SIZE, "Bound program exceeds addressable memory")
}

fn add_size(bytes: usize, size: usize) -> Result<usize> {
    step::add_size(bytes, size).ok_or_else(program_size_error)
}

fn add_node(bytes: usize, node: &ProgramNode) -> Result<usize> {
    add_size(bytes, node_retained_bytes(node)?)
}

/// Adds a later operand of a node. Whatever refuses its size refuses the program for its size.
fn add_operand(bytes: usize, node: &ProgramNode) -> Result<usize> {
    let size = node_retained_bytes(node).map_err(|_| program_size_error())?;
    add_size(bytes, size)
}

fn add_nodes<'a>(mut bytes: usize, nodes: impl IntoIterator<Item = &'a ProgramNode>) -> Result<usize> {
    for node in nodes { bytes = add_node(bytes, node)?; }
    Ok(bytes)
}

fn add_branches(mut bytes: usize, branches: &[(ProgramNode, ProgramNode)]) -> Result<usize> {
    for (condition, value) in branches { bytes = add_operand(add_node(bytes, condition)?, value)?; }
    Ok(bytes)
}

fn add_fields(mut bytes: usize, fields: &[(String, ProgramNode)]) -> Result<usize> {
    for (name, value) in fields { bytes = add_operand(add_size(bytes, name.len())?, value)?; }
    Ok(bytes)
}

fn add_columns(mut bytes: usize, columns: &[(usize, String, LogicalType)]) -> Result<usize> {
    for (_, name, ty) in columns {
        let size = ty.retained_bytes().map_err(|_| program_size_error())?;
        bytes = add_size(add_size(bytes, name.len())?, size)?;
    }
    Ok(bytes)
}

fn add_pattern(bytes: usize, pattern: &LikePattern) -> Result<usize> {
    match pattern {
        LikePattern::Compiled(program) => add_size(bytes, program.retained_bytes()),
        LikePattern::Dynamic(pattern) => add_node(bytes, pattern),
    }
}

fn node_retained_bytes(node: &ProgramNode) -> Result<usize> {
    let bytes = add_size(std::mem::size_of::<ProgramNode>(), node.data_type().retained_bytes()?)?;
    match node {
        ProgramNode::Lowered(lowered) => add_lowered(bytes, lowered),
        ProgramNode::RowOnly(RowOnlyNode::Call { args, .. }) => add_nodes(bytes, args),
        ProgramNode::RowOnly(RowOnlyNode::RunConst { inner, .. }) => add_node(bytes, inner),
    }
}

/// Adds what a lowered node holds besides its own type.
fn add_lowered(bytes: usize, node: &LoweredNode) -> Result<usize> {
    match node {
        LoweredNode::Selection(selection) => add_size(bytes, selection_retained_bytes(selection)?),
        LoweredNode::Struct { fields, .. } => add_fields(bytes, fields),
        remaining => add_stated(add_operands(bytes, remaining)?, remaining),
    }
}

/// Adds the operands of a node that computes over other nodes.
fn add_operands(bytes: usize, node: &LoweredNode) -> Result<usize> {
    match node {
        LoweredNode::RunConst { inner, .. } | LoweredNode::Drawn { inner, .. } | LoweredNode::Cast { input: inner, .. } =>
            add_node(bytes, inner),
        LoweredNode::Unary { input, kernel, .. } => add_unary(bytes, input, kernel.as_ref()),
        LoweredNode::Binary { left, right, kernel, .. } => add_binary(bytes, left, right, kernel),
        remaining => add_structured(bytes, remaining),
    }
}

fn add_structured(bytes: usize, node: &LoweredNode) -> Result<usize> {
    match node {
        LoweredNode::Call { args, .. } | LoweredNode::TextScore { args, .. } | LoweredNode::List { items: args, .. } =>
            add_nodes(bytes, args),
        LoweredNode::Field { input, name, .. } => add_operand(add_size(bytes, name.len())?, input),
        LoweredNode::Subscript { input, index, .. } => add_operand(add_node(bytes, input)?, index),
        LoweredNode::Literal { .. } | LoweredNode::Column { .. } | LoweredNode::Parameter { .. }
        | LoweredNode::Correlated { .. } | LoweredNode::RowCopy { .. } | LoweredNode::Like { .. }
        | LoweredNode::Selection(_) | LoweredNode::Struct { .. } | LoweredNode::RunConst { .. }
        | LoweredNode::Drawn { .. } | LoweredNode::Cast { .. } | LoweredNode::Unary { .. }
        | LoweredNode::Binary { .. } => Ok(bytes),
    }
}

/// Adds what a node states itself: a value, the columns it copies, or a pattern.
fn add_stated(bytes: usize, node: &LoweredNode) -> Result<usize> {
    match node {
        LoweredNode::Literal { value, .. } => add_size(bytes, value.retained_bytes()?),
        LoweredNode::RowCopy { columns, .. } => add_columns(bytes, columns),
        LoweredNode::Like { input, pattern, .. } => add_pattern(add_node(bytes, input)?, pattern),
        LoweredNode::Selection(_) | LoweredNode::Column { .. } | LoweredNode::Parameter { .. } | LoweredNode::Correlated { .. } | LoweredNode::RunConst { .. }
        | LoweredNode::Drawn { .. } | LoweredNode::Cast { .. } | LoweredNode::Unary { .. } | LoweredNode::Binary { .. }
        | LoweredNode::Call { .. } | LoweredNode::TextScore { .. } | LoweredNode::List { .. } | LoweredNode::Field { .. }
        | LoweredNode::Subscript { .. } | LoweredNode::Struct { .. } => Ok(bytes),
    }
}

fn add_unary(bytes: usize, input: &ProgramNode, kernel: Option<&BoundOperator<1>>) -> Result<usize> {
    let bytes = rtdb_budget::allocation::checked_add(bytes, node_retained_bytes(input)?)?;
    match kernel {
        Some(kernel) => rtdb_budget::allocation::checked_add(bytes, kernel.retained_bytes()?),
        None => Ok(bytes),
    }
}

fn add_binary(bytes: usize, left: &ProgramNode, right: &ProgramNode, kernel: &BoundOperator<2>) -> Result<usize> {
    [node_retained_bytes(left)?, node_retained_bytes(right)?, kernel.retained_bytes()?].into_iter()
        .try_fold(bytes, rtdb_budget::allocation::checked_add)
}

fn selection_retained_bytes(selection: &SelectionNode) -> Result<usize> {
    let bytes = add_selection_items(std::mem::size_of::<SelectionNode>(), selection)?;
    match selection {
        SelectionNode::Case { branches, otherwise, .. } => add_node(add_branches(bytes, branches)?, otherwise),
        SelectionNode::SimpleCase { operand, branches, otherwise, .. } =>
            add_node(add_branches(add_node(bytes, operand)?, branches)?, otherwise),
        SelectionNode::Between { operand, low, high, .. } =>
            add_operand(add_operand(add_node(bytes, operand)?, low)?, high),
        SelectionNode::Coalesce { .. } | SelectionNode::In { .. } | SelectionNode::And { .. } | SelectionNode::Or { .. } => Ok(bytes),
    }
}

fn add_selection_items(bytes: usize, selection: &SelectionNode) -> Result<usize> {
    match selection {
        SelectionNode::Case { .. } | SelectionNode::SimpleCase { .. } | SelectionNode::Between { .. } => Ok(bytes),
        SelectionNode::Coalesce { items, .. } => add_nodes(bytes, items),
        SelectionNode::In { input, values, .. } => add_nodes(add_node(bytes, input)?, values),
        SelectionNode::And { left, right, .. } | SelectionNode::Or { left, right, .. } =>
            add_operand(add_node(bytes, left)?, right),
    }
}

#[derive(Clone, Copy)]
struct NodeFacts {
    has_column_ref: bool,
    volatility: Volatility,
    trivial_leaf: bool,
}

impl NodeFacts {
    /// A subtree before its first operand, which reads nothing.
    const START: Self = Self { has_column_ref: false, volatility: Volatility::Immutable, trivial_leaf: false };
    const LEAF: Self = Self { trivial_leaf: true, ..Self::START };
    const COLUMN: Self = Self { has_column_ref: true, ..Self::LEAF };

    fn is_run_const_candidate(self) -> bool {
        step::run_constant(self.has_column_ref, self.trivial_leaf, self.volatility.is_volatile())
    }

    fn combine(self, other: Self) -> Self {
        Self {
            has_column_ref: step::reads_column(self.has_column_ref, other.has_column_ref),
            volatility: self.volatility.combine(other.volatility),
            trivial_leaf: false,
        }
    }

    /// The facts of a node over this one operand, whose own work is of `volatility`.
    fn beneath(self, volatility: Volatility) -> Self {
        Self { volatility: self.volatility.combine(volatility), trivial_leaf: false, ..self }
    }
}

/// A bound subtree with what decides the slot of its parent.
type Bound = (ProgramNode, NodeFacts);

// Project the plan's flat enum into borrowed families. The projection only repacks
// fields, and adding a plan variant requires assigning it to exactly one family.
macro_rules! expression_parts {
    ($($family:ident { $($variant:ident $pattern:tt => { $($field:ident: $ty:ty),+ }),+ $(,)? })+) => {
        enum Part<'a> { $($family($family<'a>)),+ }
        $(enum $family<'a> { $($variant { $($field: &'a $ty),+ }),+ })+

        fn expression_part(expr: &Expr) -> Part<'_> {
            match expr {
                $($(Expr::$variant $pattern => Part::$family($family::$variant { $($field),+ }),)+)+
            }
        }
    };
}

expression_parts! {
    Atom {
        Literal(value) => { value: Value },
        DurationLiteral(literal) => { literal: DurationLiteral },
        Column { id, .. } => { id: ColumnId },
        Parameter { index, data_type } => { index: usize, data_type: LogicalType },
        Correlated { depth, id, data_type } => { depth: usize, id: ColumnId, data_type: LogicalType },
    }
    Operation {
        Unary { op, expr: inner } => { op: UnaryOp, inner: Expr },
        Binary { op, left, right } => { op: BinaryOp, left: Expr, right: Expr },
        Call { dispatch, args, return_type } => { dispatch: ComputeDispatch, args: [Expr], return_type: LogicalType },
        Cast { expr: inner, plan } => { inner: Expr, plan: CastPlan },
    }
    Choice {
        Case { branches, otherwise } => { branches: [(Expr, Expr)], otherwise: Expr },
        SimpleCase { operand, branches, otherwise } => { operand: Expr, branches: [(Expr, Expr)], otherwise: Expr },
        Between { operand, low, high, symmetric, order } => { operand: Expr, low: Expr, high: Expr, symmetric: bool, order: PredicateOrder },
        Coalesce(items) => { items: [Expr] },
        In { expr: inner, values, negated } => { inner: Expr, values: [Expr], negated: bool },
    }
    Composite {
        Field { expr: inner, name, data_type } => { inner: Expr, name: str, data_type: LogicalType },
        Subscript { expr: inner, index, base } => { inner: Expr, index: Expr, base: SubscriptBase },
    }
    Construction {
        List(items) => { items: [Expr] },
        Struct(fields) => { fields: [(String, Expr)] },
        RowCopy(fields) => { fields: [rtdb_plan::Field] },
        Like { expr: inner, pattern, escape, case_insensitive, negated } =>
            { inner: Expr, pattern: Expr, escape: Option<char>, case_insensitive: bool, negated: bool },
    }
}

struct ProgramBinder<'a> {
    schema: &'a Schema,
    catalog: &'a FunctionCatalog,
    next_slot: usize,
    next_draw: usize,
}

impl<'a> ProgramBinder<'a> {
    fn alloc_slot(&mut self) -> RunConstSlot {
        let slot = RunConstSlot(self.next_slot);
        self.next_slot = step::next_index(self.next_slot);
        slot
    }

    fn wrap_run_const(&mut self, node: ProgramNode, facts: NodeFacts) -> (ProgramNode, NodeFacts) {
        if !facts.is_run_const_candidate() {
            return (node, facts);
        }
        let slot = self.alloc_slot();
        let data_type = node.data_type().clone();
        let wrapped = match node {
            ProgramNode::Lowered(_) => ProgramNode::Lowered(LoweredNode::RunConst {
                slot,
                inner: Box::new(node),
                data_type,
            }),
            ProgramNode::RowOnly(_) => ProgramNode::RowOnly(RowOnlyNode::RunConst {
                slot,
                inner: Box::new(node),
                data_type,
            }),
        };
        // Mark wrapped node as trivial_leaf = true so parent nodes don't double-slot a single constant
        // unless the parent combines multiple operands into a larger constant expression.
        (
            wrapped,
            NodeFacts {
                has_column_ref: false,
                volatility: facts.volatility,
                trivial_leaf: false,
            },
        )
    }

    fn lowered(&mut self, node: LoweredNode, facts: NodeFacts) -> Bound {
        self.wrap_run_const(ProgramNode::Lowered(node), facts)
    }

    fn selected(&mut self, node: SelectionNode, facts: NodeFacts) -> Bound {
        self.lowered(LoweredNode::Selection(node), facts)
    }

    fn bind_node(&mut self, expr: &Expr) -> Result<Bound> {
        crate::nested(|| self.bind_node_at(expr))
    }

    fn bind_node_at(&mut self, expr: &Expr) -> Result<Bound> {
        match expression_part(expr) {
            Part::Atom(atom) => self.bind_atom(atom),
            Part::Operation(operation) => self.bind_operation(expr, operation),
            Part::Choice(choice) => self.bind_choice(expr, choice),
            Part::Composite(composite) => self.bind_composite(expr, composite),
            Part::Construction(part) => self.bind_construction(expr, part),
        }
    }

    fn bind_atom(&mut self, part: Atom<'_>) -> Result<Bound> {
        match part {
            Atom::Literal { value } => Ok(leaf(LoweredNode::Literal { data_type: value.logical_type(), value: value.clone() })),
            Atom::DurationLiteral { literal } => bind_duration(literal),
            Atom::Column { id } => self.bind_column(*id),
            Atom::Parameter { index, data_type } =>
                Ok(leaf(LoweredNode::Parameter { index: ParameterIndex(*index), data_type: data_type.clone() })),
            Atom::Correlated { depth, id, data_type } =>
                Ok(leaf(LoweredNode::Correlated { depth: *depth, id: *id, data_type: data_type.clone() })),
        }
    }

    fn bind_operation(&mut self, expr: &Expr, part: Operation<'_>) -> Result<Bound> {
        match part {
            Operation::Unary { op, inner } => self.bind_unary(expr, *op, inner),
            Operation::Binary { op, left, right } => self.bind_binary(expr, *op, left, right),
            Operation::Call { dispatch, args, return_type } => self.bind_call(dispatch, args, return_type),
            Operation::Cast { inner, plan } => self.bind_cast(inner, plan),
        }
    }

    fn bind_choice(&mut self, expr: &Expr, part: Choice<'_>) -> Result<Bound> {
        match part {
            Choice::Case { branches, otherwise } => self.bind_case(expr, branches, otherwise),
            Choice::SimpleCase { operand, branches, otherwise } => self.bind_simple_case(expr, operand, branches, otherwise),
            Choice::Between { operand, low, high, symmetric, order } =>
                self.bind_between(expr, [operand, low, high], *symmetric, *order),
            Choice::Coalesce { items } => self.bind_coalesce(expr, items),
            Choice::In { inner, values, negated } => self.bind_in(expr, inner, values, *negated),
        }
    }

    fn bind_composite(&mut self, expr: &Expr, part: Composite<'_>) -> Result<Bound> {
        match part {
            Composite::Field { inner, name, data_type } => self.bind_field(inner, name, data_type),
            Composite::Subscript { inner, index, base } => self.bind_subscript(expr, inner, index, *base),
        }
    }

    fn bind_construction(&mut self, expr: &Expr, part: Construction<'_>) -> Result<Bound> {
        match part {
            Construction::List { items } => self.bind_list(expr, items),
            Construction::Struct { fields } => self.bind_struct(expr, fields),
            Construction::RowCopy { fields } => self.bind_row_copy(expr, fields),
            Construction::Like { inner, pattern, escape, case_insensitive, negated } => {
                let (input, facts) = self.bind_node(inner)?;
                let (pattern, pattern_facts) = self.bind_pattern(pattern, *escape, *case_insensitive)?;
                Ok(self.lowered(LoweredNode::Like {
                    input: Box::new(input), pattern, escape: *escape, case_insensitive: *case_insensitive, negated: *negated,
                    data_type: expr.data_type(),
                }, facts.combine(pattern_facts)))
            }
        }
    }

    fn bind_column(&self, id: ColumnId) -> Result<Bound> {
        let position = self.schema.position(id);
        let (index, field) = position.and_then(|index| Some((index, self.schema.fields().get(index)?))).ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_COLUMN, format!("Column {:?} is absent from input schema", id))
        })?;
        let node = LoweredNode::Column { index, data_type: field.data_type.clone() };
        Ok((ProgramNode::Lowered(node), NodeFacts::COLUMN))
    }

    fn bind_unary(&mut self, expr: &Expr, op: UnaryOp, inner: &Expr) -> Result<Bound> {
        let (input, facts) = self.bind_node(inner)?;
        let kernel = unary_op_to_scalar(op).map(|id| BoundOperator::new(id, [input.data_type()], self.catalog));
        let node = LoweredNode::Unary { op, kernel, input: Box::new(input), data_type: expr.data_type() };
        Ok(self.lowered(node, facts.beneath(Volatility::Immutable)))
    }

    fn bind_pair(&mut self, left: &Expr, right: &Expr) -> Result<(ProgramNode, ProgramNode, NodeFacts)> {
        let (left, left_facts) = self.bind_node(left)?;
        let (right, right_facts) = self.bind_node(right)?;
        Ok((left, right, left_facts.combine(right_facts)))
    }

    fn bind_binary(&mut self, expr: &Expr, op: BinaryOp, left: &Expr, right: &Expr) -> Result<Bound> {
        let (left, right, facts) = self.bind_pair(left, right)?;
        let left = Box::new(left);
        let right = Box::new(right);
        match lower_binary(op) {
            Binary::And => Ok(self.selected(SelectionNode::And { left, right, data_type: expr.data_type() }, facts)),
            Binary::Or => Ok(self.selected(SelectionNode::Or { left, right, data_type: expr.data_type() }, facts)),
            Binary::Kernel(scalar) => {
                let kernel = BoundOperator::new(scalar, [left.data_type(), right.data_type()], self.catalog);
                let node = LoweredNode::Binary { op, kernel, left, right, data_type: expr.data_type() };
                Ok(self.lowered(node, facts))
            }
        }
    }

    /// Binds `items` in their order, and adds what they read to `facts`.
    fn bind_items(&mut self, items: &[Expr], mut facts: NodeFacts) -> Result<(Vec<ProgramNode>, NodeFacts)> {
        let mut bound = Vec::with_capacity(items.len());
        for item in items {
            let (node, item_facts) = self.bind_node(item)?;
            facts = facts.combine(item_facts);
            bound.push(node);
        }
        Ok((bound, facts))
    }

    fn bind_text_score(&mut self, args: &[Expr], return_type: &LogicalType) -> Result<Bound> {
        let [document @ Expr::Column { id, .. }, probe, ..] = args else {
            return Err(Anomaly::from_code(rtdb_lang::errors::REQUIRES_INDEX, "SEARCH_SCORE requires a stored column"));
        };
        let analyzer = rtdb_plan::call_analyzer(ScalarId::SearchScore, args)?.name();
        let args = [document, probe].into_iter()
            .map(|arg| self.bind_node(arg).map(|(node, _)| node))
            .collect::<Result<_>>()?;
        let node = LoweredNode::TextScore { column: *id, analyzer, args, result_type: return_type.clone() };
        Ok((ProgramNode::Lowered(node), NodeFacts { has_column_ref: true, volatility: Volatility::Stable, trivial_leaf: false }))
    }

    /// The overload that a call runs. A call that was planned over operands of no type is planned again once they have one.
    fn planned_call(
        &self, dispatch: &ComputeDispatch, return_type: &LogicalType, arg_types: &[LogicalType],
    ) -> Result<(ComputeDispatch, LogicalType)> {
        let untyped = arg_types.iter().all(|t| matches!(t, LogicalType::Nothing));
        if !step::plans_again(matches!(return_type, LogicalType::Nothing), untyped) {
            return Ok((dispatch.clone(), return_type.clone()));
        }
        self.select_call(dispatch, arg_types)
    }

    fn select_call(&self, dispatch: &ComputeDispatch, arg_types: &[LogicalType]) -> Result<(ComputeDispatch, LogicalType)> {
        match self.catalog.select_scalar(dispatch.scalar_id(), arg_types)? {
            Selected::Compute { dispatch, result_type } => Ok((dispatch, result_type)),
            Selected::Effect { .. } => Err(Anomaly::from_code(crate::errors::EFFECT_IN_PROGRAM, format!(
                "Effect callable '{}' cannot run in Program::bind",
                dispatch.scalar_id().canonical_name()
            ))),
        }
    }

    /// Keeps what a volatile expression gives for each row, so that the row reads one value of it.
    fn drawn(&mut self, node: ProgramNode, volatile: bool) -> ProgramNode {
        if !volatile { return node; }
        let slot = DrawSlot(self.next_draw);
        self.next_draw = step::next_index(self.next_draw);
        ProgramNode::Lowered(LoweredNode::Drawn { slot, inner: Box::new(node) })
    }

    fn bind_call(&mut self, dispatch: &ComputeDispatch, args: &[Expr], return_type: &LogicalType) -> Result<Bound> {
        if dispatch.scalar_id() == ScalarId::SearchScore { return self.bind_text_score(args, return_type); }
        let (args, facts) = self.bind_items(args, NodeFacts::START)?;
        let arg_types: Vec<_> = args.iter().map(|arg| arg.data_type().clone()).collect();
        let (dispatch, result_type) = self.planned_call(dispatch, return_type, &arg_types)?;
        let volatility = dispatch.volatility();
        let node = if dispatch_is_lowered(&dispatch, &arg_types, self.catalog)? {
            ProgramNode::Lowered(LoweredNode::Call { dispatch, args, result_type })
        } else {
            ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, args, result_type })
        };
        let node = self.drawn(node, volatility.is_volatile());
        Ok(self.wrap_run_const(node, facts.beneath(volatility)))
    }

    fn bind_cast(&mut self, inner: &Expr, plan: &CastPlan) -> Result<Bound> {
        let (input, facts) = self.bind_node(inner)?;
        let untyped = matches!(input.data_type(), LogicalType::Nothing);
        let plan = if step::plans_again(matches!(plan.source, LogicalType::Nothing), untyped) {
            CastPlan::plan(input.data_type(), &plan.target)?
        } else {
            plan.clone()
        };
        let facts = facts.beneath(plan.volatility());
        Ok(self.lowered(LoweredNode::Cast { input: Box::new(input), plan }, facts))
    }

    /// Binds the branches of a case in their order, then its last value, and adds what they read to `facts`.
    fn bind_branches(
        &mut self, branches: &[(Expr, Expr)], otherwise: &Expr, mut facts: NodeFacts,
    ) -> Result<(Vec<(ProgramNode, ProgramNode)>, Box<ProgramNode>, NodeFacts)> {
        let mut bound = Vec::with_capacity(branches.len());
        for (condition, value) in branches {
            let (condition, condition_facts) = self.bind_node(condition)?;
            let (value, value_facts) = self.bind_node(value)?;
            facts = facts.combine(condition_facts).combine(value_facts);
            bound.push((condition, value));
        }
        let (otherwise, otherwise_facts) = self.bind_node(otherwise)?;
        Ok((bound, Box::new(otherwise), facts.combine(otherwise_facts)))
    }

    fn bind_case(&mut self, expr: &Expr, branches: &[(Expr, Expr)], otherwise: &Expr) -> Result<Bound> {
        let (branches, otherwise, facts) = self.bind_branches(branches, otherwise, NodeFacts::START)?;
        let node = SelectionNode::Case { volatility: facts.volatility, branches, otherwise, data_type: expr.data_type() };
        Ok(self.selected(node, facts))
    }

    fn bind_simple_case(
        &mut self, expr: &Expr, operand: &Expr, branches: &[(Expr, Expr)], otherwise: &Expr,
    ) -> Result<Bound> {
        let (operand, facts) = self.bind_node(operand)?;
        let (branches, otherwise, facts) = self.bind_branches(branches, otherwise, facts)?;
        let node = SelectionNode::SimpleCase {
            operand: Box::new(operand), branches, otherwise, data_type: expr.data_type(),
        };
        Ok(self.selected(node, facts))
    }

    fn bind_between(
        &mut self, expr: &Expr, [operand, low, high]: [&Expr; 3], symmetric: bool, order: PredicateOrder,
    ) -> Result<Bound> {
        let (operand, low, facts) = self.bind_pair(operand, low)?;
        let (high, high_facts) = self.bind_node(high)?;
        let node = SelectionNode::Between {
            operand: Box::new(operand), low: Box::new(low), high: Box::new(high), symmetric, order,
            data_type: expr.data_type(),
        };
        Ok(self.selected(node, facts.combine(high_facts)))
    }

    fn bind_coalesce(&mut self, expr: &Expr, items: &[Expr]) -> Result<Bound> {
        let (items, facts) = self.bind_items(items, NodeFacts::START)?;
        Ok(self.selected(SelectionNode::Coalesce { items, data_type: expr.data_type() }, facts))
    }

    fn bind_in(&mut self, expr: &Expr, inner: &Expr, values: &[Expr], negated: bool) -> Result<Bound> {
        let (input, facts) = self.bind_node(inner)?;
        let (values, facts) = self.bind_items(values, facts)?;
        let node = SelectionNode::In { input: Box::new(input), values, negated, data_type: expr.data_type() };
        Ok(self.selected(node, facts))
    }

    fn bind_field(&mut self, inner: &Expr, name: &str, data_type: &LogicalType) -> Result<Bound> {
        let (input, facts) = self.bind_node(inner)?;
        let node = LoweredNode::Field { input: Box::new(input), name: name.to_owned(), data_type: data_type.clone() };
        Ok(self.lowered(node, facts.beneath(Volatility::Immutable)))
    }

    fn bind_subscript(&mut self, expr: &Expr, inner: &Expr, index: &Expr, base: SubscriptBase) -> Result<Bound> {
        let (input, index, facts) = self.bind_pair(inner, index)?;
        let node = LoweredNode::Subscript {
            input: Box::new(input), index: Box::new(index), base, data_type: expr.data_type(),
        };
        Ok(self.lowered(node, facts))
    }

    fn bind_list(&mut self, expr: &Expr, items: &[Expr]) -> Result<Bound> {
        let (items, facts) = self.bind_items(items, NodeFacts::START)?;
        Ok(self.lowered(LoweredNode::List { items, data_type: expr.data_type() }, facts))
    }

    fn bind_struct(&mut self, expr: &Expr, fields: &[(String, Expr)]) -> Result<Bound> {
        let mut bound = Vec::with_capacity(fields.len());
        let mut facts = NodeFacts::START;
        for (name, field) in fields {
            let (node, field_facts) = self.bind_node(field)?;
            facts = facts.combine(field_facts);
            bound.push((name.clone(), node));
        }
        Ok(self.lowered(LoweredNode::Struct { fields: bound, data_type: expr.data_type() }, facts))
    }

    fn bind_row_copy(&self, expr: &Expr, fields: &[rtdb_plan::Field]) -> Result<Bound> {
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let idx = self.schema.position(field.id).ok_or_else(|| {
                Anomaly::from_code(crate::errors::MISSING_COLUMN, format!("RowCopy column {:?} is absent from input schema", field.id))
            })?;
            columns.push((idx, field.name.clone(), field.data_type.clone()));
        }
        let node = LoweredNode::RowCopy { columns, data_type: expr.data_type() };
        Ok((ProgramNode::Lowered(node), NodeFacts { has_column_ref: true, ..NodeFacts::START }))
    }

    /// A pattern that the program states is compiled once.
    fn bind_pattern(
        &mut self, pattern: &Expr, escape: Option<char>, case_insensitive: bool,
    ) -> Result<(LikePattern, NodeFacts)> {
        if let Expr::Literal(Value::Utf8(text)) = pattern {
            let compiled = LikeProgram::new(text, escape, case_insensitive).ok_or_else(dangling_escape)?;
            return Ok((LikePattern::Compiled(compiled), NodeFacts::LEAF));
        }
        let (node, facts) = self.bind_node(pattern)?;
        Ok((LikePattern::Dynamic(Box::new(node)), facts))
    }
}

/// A node that reads no operand and no column.
fn leaf(node: LoweredNode) -> Bound {
    (ProgramNode::Lowered(node), NodeFacts::LEAF)
}

fn bind_duration(literal: &DurationLiteral) -> Result<Bound> {
    let (value, unit) = literal.ticks()?;
    Ok(leaf(LoweredNode::Literal {
        data_type: LogicalType::Scalar(ScalarType::Duration(unit)),
        value: Value::Duration { value, unit },
    }))
}

fn dispatch_is_lowered(dispatch: &ComputeDispatch, args: &[LogicalType], catalog: &FunctionCatalog) -> Result<bool> {
    let ComputeDispatch::Single(handle) = dispatch else { return Ok(false); };
    let kernel = catalog.compute_overload(*handle)?.kernel;
    let scalars = args.iter().filter(|arg| is_scalar_argument(&arg.unencoded())).count();
    Ok(step::lowers_call(kernel.is_lowered(), args.len(), scalars))
}

fn is_scalar_argument(ty: &LogicalType) -> bool {
    let nullable = matches!(ty, LogicalType::Maybe(inner) if matches!(**inner, LogicalType::Scalar(_)));
    step::scalar_argument(matches!(ty, LogicalType::Null | LogicalType::Scalar(_)), nullable)
}

/// The scalar that computes a unary operator. The others only test for an absent or an unknown value.
fn unary_op_to_scalar(op: UnaryOp) -> Option<ScalarId> {
    match op {
        UnaryOp::Negate => Some(ScalarId::Negate),
        UnaryOp::BitNot => Some(ScalarId::BitNot),
        UnaryOp::IsTrue => Some(ScalarId::IsTrue),
        UnaryOp::IsFalse => Some(ScalarId::IsFalse),
        UnaryOp::Not | UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown => None,
    }
}

/// Scalar lookup for constant folding and execution uses the binder's dispatch.
pub(crate) fn binary_op_to_scalar(op: BinaryOp) -> Option<ScalarId> {
    program_w42_step::scalar(lower_binary(op))
}

#[cfg(test)]
#[test]
fn operator_signatures_preserve_operand_order_nulls_and_empty_products() {
    use LogicalType as L;
    let int = L::Scalar(ScalarType::I64);
    let text = L::Scalar(ScalarType::Utf8);
    let union = L::Union([L::Null, int.clone(), text.clone()].into());
    let cases = [int.clone(), int.clone().maybe(), text.maybe(), union, L::Nothing, L::Null];
    for left in &cases {
        for right in &cases {
            let mut expected = Vec::new();
            for a in left.legs() {
                for b in right.legs() { expected.push([a.clone(), b]); }
            }
            let actual = BoundOperator::signatures([left, right], &[left.clone(), right.clone()]);
            assert_eq!(actual, expected);
        }
    }
}
