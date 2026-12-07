//! Bound expression `Program` with `Lowered | RowOnly` lowering and run-constant slot assignment
//! (Pass I §3.3, M12a, M12b, D1).
//!
//! - `Program::bind(expr, schema, catalog)` is total for every valid compute `Expr` (effects are
//!   hoisted to plan `Effect` nodes before binding a `Program`).
//! - Lowering to `ProgramNode::Lowered` vs `ProgramNode::RowOnly` is decided once at bind time
//!   from the selected overload's [`Kernel::is_lowered()`]; there is no runtime probing or decline.
//! - Every constant subtree whose volatility is at most `Volatility::Stable` (including inside
//!   conditional selection branches) receives a [`RunConstSlot`] for lazy memoisation on first reach.

use regex::Regex;
use rtdb_lang::{
    CastPlan, CastTarget as LangCastTarget, ComputeDispatch, FunctionCatalog, Resolved, ScalarId,
    Selected, Volatility,
};
use rtdb_plan::{
    BinaryOp, CastTarget as PlanCastTarget, CastTimezone, ColumnId, Expr, FunctionId, Schema,
    TemporalKind, UnaryOp, parameters::ParameterIndex,
};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType, TimeUnit},
    value::Value,
};

use crate::regex_cache::compile_like_pattern;
use crate::selection::SelectionNode;

/// Index into [`crate::run::ProgramRun`]'s lazy run-constant slot table (Pass I M12b).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunConstSlot(pub usize);

/// Compiled or dynamic pattern for `LIKE` / `ILIKE` evaluation.
#[derive(Clone, Debug)]
pub enum LikePattern {
    Compiled(Regex),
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
    Cast {
        input: Box<ProgramNode>,
        plan: CastPlan,
    },
    Unary {
        op: UnaryOp,
        input: Box<ProgramNode>,
        data_type: LogicalType,
    },
    Binary {
        op: BinaryOp,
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
            | Self::Like { data_type, .. } => data_type,
            Self::Call { result_type, .. } => result_type,
            Self::Cast { plan, .. } => plan.result_type(),
            Self::Selection(sel) => sel.data_type(),
        }
    }
}

/// Row-only node for `Kernel::Row` overloads, lowered explicitly at bind without probing.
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
}

impl Program {
    /// Binds a typed plan [`Expr`] against `schema` and `catalog` into a total [`Program`].
    pub fn bind(expr: &Expr, schema: &Schema, catalog: &FunctionCatalog) -> Result<Self> {
        let mut binder = ProgramBinder {
            schema,
            catalog,
            next_slot: 0,
        };
        let (root, _) = binder.bind_node(expr)?;
        let result_type = root.data_type().clone();
        Ok(Self {
            root,
            result_type,
            run_const_count: binder.next_slot,
        })
    }

    /// Binds a typed plan [`Expr`] against `schema` using the shared built-in [`FunctionCatalog`].
    pub fn bind_builtin(expr: &Expr, schema: &Schema) -> Result<Self> {
        Self::bind(expr, schema, FunctionCatalog::shared_builtins())
    }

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
        let mut bytes = std::mem::size_of::<Self>()
            .checked_add(self.result_type.retained_bytes()?)
            .ok_or_else(program_size_error)?;
        bytes = bytes
            .checked_add(node_retained_bytes(&self.root)?)
            .ok_or_else(program_size_error)?;
        Ok(bytes)
    }
}

/// Returns `true` when every call in `expr` is a synchronous compute callable (no hoisted effects).
pub fn is_compute_expr(expr: &Expr) -> bool {
    let catalog = FunctionCatalog::shared_builtins();
    let mut compute = true;
    expr.visit(&mut |node| {
        if let Expr::Call { name, .. } = node
            && let Some(id) = resolve_plan_function(name, catalog)
            && catalog
                .scalar(id)
                .is_some_and(|def| !matches!(def.body, rtdb_lang::Body::Compute(_)))
        {
            compute = false;
        }
    });
    compute
}

fn program_size_error() -> Anomaly {
    Anomaly::incorrect("rtdb.eval/program-size", "Bound program exceeds addressable memory")
}

fn node_retained_bytes(node: &ProgramNode) -> Result<usize> {
    let mut bytes = std::mem::size_of::<ProgramNode>();
    match node {
        ProgramNode::Lowered(lowered) => {
            bytes = bytes
                .checked_add(lowered.data_type().retained_bytes()?)
                .ok_or_else(program_size_error)?;
            match lowered {
                LoweredNode::Literal { value, .. } => {
                    bytes = bytes
                        .checked_add(value.retained_bytes()?)
                        .ok_or_else(program_size_error)?;
                }
                LoweredNode::Column { .. }
                | LoweredNode::Parameter { .. }
                | LoweredNode::Correlated { .. } => {}
                LoweredNode::RunConst { inner, .. }
                | LoweredNode::Cast { input: inner, .. }
                | LoweredNode::Unary { input: inner, .. } => {
                    bytes = bytes
                        .checked_add(node_retained_bytes(inner)?)
                        .ok_or_else(program_size_error)?;
                }
                LoweredNode::Binary { left, right, .. } => {
                    bytes = bytes
                        .checked_add(node_retained_bytes(left)?)
                        .and_then(|b| b.checked_add(node_retained_bytes(right).ok()?))
                        .ok_or_else(program_size_error)?;
                }
                LoweredNode::Call { args, .. } | LoweredNode::List { items: args, .. } => {
                    for arg in args {
                        bytes = bytes
                            .checked_add(node_retained_bytes(arg)?)
                            .ok_or_else(program_size_error)?;
                    }
                }
                LoweredNode::Field { input, name, .. } => {
                    bytes = bytes
                        .checked_add(name.len())
                        .and_then(|b| b.checked_add(node_retained_bytes(input).ok()?))
                        .ok_or_else(program_size_error)?;
                }
                LoweredNode::Subscript { input, index, .. } => {
                    bytes = bytes
                        .checked_add(node_retained_bytes(input)?)
                        .and_then(|b| b.checked_add(node_retained_bytes(index).ok()?))
                        .ok_or_else(program_size_error)?;
                }
                LoweredNode::Struct { fields, .. } => {
                    for (name, val) in fields {
                        bytes = bytes
                            .checked_add(name.len())
                            .and_then(|b| b.checked_add(node_retained_bytes(val).ok()?))
                            .ok_or_else(program_size_error)?;
                    }
                }
                LoweredNode::RowCopy { columns, .. } => {
                    for (_, name, ty) in columns {
                        bytes = bytes
                            .checked_add(name.len())
                            .and_then(|b| b.checked_add(ty.retained_bytes().ok()?))
                            .ok_or_else(program_size_error)?;
                    }
                }
                LoweredNode::Like { input, pattern, .. } => {
                    bytes = bytes
                        .checked_add(node_retained_bytes(input)?)
                        .ok_or_else(program_size_error)?;
                    match pattern {
                        LikePattern::Compiled(_) => {
                            bytes = bytes.checked_add(256).ok_or_else(program_size_error)?;
                        }
                        LikePattern::Dynamic(p) => {
                            bytes = bytes
                                .checked_add(node_retained_bytes(p)?)
                                .ok_or_else(program_size_error)?;
                        }
                    }
                }
                LoweredNode::Selection(sel) => {
                    bytes = bytes
                        .checked_add(selection_retained_bytes(sel)?)
                        .ok_or_else(program_size_error)?;
                }
            }
        }
        ProgramNode::RowOnly(row_only) => {
            bytes = bytes
                .checked_add(row_only.data_type().retained_bytes()?)
                .ok_or_else(program_size_error)?;
            match row_only {
                RowOnlyNode::Call { args, .. } => {
                    for arg in args {
                        bytes = bytes
                            .checked_add(node_retained_bytes(arg)?)
                            .ok_or_else(program_size_error)?;
                    }
                }
                RowOnlyNode::RunConst { inner, .. } => {
                    bytes = bytes
                        .checked_add(node_retained_bytes(inner)?)
                        .ok_or_else(program_size_error)?;
                }
            }
        }
    }
    Ok(bytes)
}

fn selection_retained_bytes(sel: &SelectionNode) -> Result<usize> {
    let mut bytes = std::mem::size_of::<SelectionNode>();
    match sel {
        SelectionNode::Case { branches, otherwise, .. } => {
            for (c, v) in branches {
                bytes = bytes
                    .checked_add(node_retained_bytes(c)?)
                    .and_then(|b| b.checked_add(node_retained_bytes(v).ok()?))
                    .ok_or_else(program_size_error)?;
            }
            bytes = bytes
                .checked_add(node_retained_bytes(otherwise)?)
                .ok_or_else(program_size_error)?;
        }
        SelectionNode::SimpleCase { operand, branches, otherwise, .. } => {
            bytes = bytes
                .checked_add(node_retained_bytes(operand)?)
                .ok_or_else(program_size_error)?;
            for (c, v) in branches {
                bytes = bytes
                    .checked_add(node_retained_bytes(c)?)
                    .and_then(|b| b.checked_add(node_retained_bytes(v).ok()?))
                    .ok_or_else(program_size_error)?;
            }
            bytes = bytes
                .checked_add(node_retained_bytes(otherwise)?)
                .ok_or_else(program_size_error)?;
        }
        SelectionNode::Between { operand, low, high, .. } => {
            bytes = bytes
                .checked_add(node_retained_bytes(operand)?)
                .and_then(|b| b.checked_add(node_retained_bytes(low).ok()?))
                .and_then(|b| b.checked_add(node_retained_bytes(high).ok()?))
                .ok_or_else(program_size_error)?;
        }
        SelectionNode::Coalesce { items, .. } => {
            for item in items {
                bytes = bytes
                    .checked_add(node_retained_bytes(item)?)
                    .ok_or_else(program_size_error)?;
            }
        }
        SelectionNode::In { input, values, .. } => {
            bytes = bytes
                .checked_add(node_retained_bytes(input)?)
                .ok_or_else(program_size_error)?;
            for v in values {
                bytes = bytes
                    .checked_add(node_retained_bytes(v)?)
                    .ok_or_else(program_size_error)?;
            }
        }
        SelectionNode::And { left, right, .. } | SelectionNode::Or { left, right, .. } => {
            bytes = bytes
                .checked_add(node_retained_bytes(left)?)
                .and_then(|b| b.checked_add(node_retained_bytes(right).ok()?))
                .ok_or_else(program_size_error)?;
        }
    }
    Ok(bytes)
}

#[derive(Clone, Copy)]
struct NodeFacts {
    has_column_ref: bool,
    volatility: Volatility,
    trivial_leaf: bool,
}

impl NodeFacts {
    fn is_run_const_candidate(self) -> bool {
        !self.has_column_ref
            && !self.trivial_leaf
            && matches!(self.volatility, Volatility::Immutable | Volatility::Stable)
    }

    fn combine(self, other: Self) -> Self {
        Self {
            has_column_ref: self.has_column_ref || other.has_column_ref,
            volatility: self.volatility.combine(other.volatility),
            trivial_leaf: false,
        }
    }
}

struct ProgramBinder<'a> {
    schema: &'a Schema,
    catalog: &'a FunctionCatalog,
    next_slot: usize,
}

impl<'a> ProgramBinder<'a> {
    fn alloc_slot(&mut self) -> RunConstSlot {
        let slot = RunConstSlot(self.next_slot);
        self.next_slot += 1;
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

    fn bind_node(&mut self, expr: &Expr) -> Result<(ProgramNode, NodeFacts)> {
        match expr {
            Expr::Literal(value) => Ok((
                ProgramNode::Lowered(LoweredNode::Literal {
                    data_type: value.logical_type(),
                    value: value.clone(),
                }),
                NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: true,
                },
            )),

            Expr::DurationLiteral(lit) => {
                let micros = i64::try_from(lit.nanoseconds() / 1_000).map_err(|_| {
                    Anomaly::incorrect(
                        "xtdb.expression/overflow-error",
                        "Duration literal exceeds microsecond range",
                    )
                })?;
                let value = Value::Duration {
                    value: micros,
                    unit: TimeUnit::Microsecond,
                };
                Ok((
                    ProgramNode::Lowered(LoweredNode::Literal {
                        data_type: LogicalType::Scalar(ScalarType::Duration(TimeUnit::Microsecond)),
                        value,
                    }),
                    NodeFacts {
                        has_column_ref: false,
                        volatility: Volatility::Immutable,
                        trivial_leaf: true,
                    },
                ))
            }

            Expr::Column { id, data_type } => {
                let index = self.schema.position(*id).ok_or_else(|| {
                    Anomaly::fault(
                        "rtdb.eval/missing-column",
                        format!("Column {:?} is absent from input schema", id),
                    )
                })?;
                Ok((
                    ProgramNode::Lowered(LoweredNode::Column {
                        index,
                        data_type: data_type.clone(),
                    }),
                    NodeFacts {
                        has_column_ref: true,
                        volatility: Volatility::Immutable,
                        trivial_leaf: true,
                    },
                ))
            }

            Expr::Parameter { index, data_type } => Ok((
                ProgramNode::Lowered(LoweredNode::Parameter {
                    index: ParameterIndex(*index),
                    data_type: data_type.clone(),
                }),
                NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: true,
                },
            )),

            Expr::Correlated { depth, id, data_type } => Ok((
                ProgramNode::Lowered(LoweredNode::Correlated {
                    depth: *depth,
                    id: *id,
                    data_type: data_type.clone(),
                }),
                NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: true,
                },
            )),

            Expr::Unary { op, expr: inner } => {
                let (inner_node, inner_facts) = self.bind_node(inner)?;
                let data_type = expr.data_type();
                let facts = NodeFacts {
                    has_column_ref: inner_facts.has_column_ref,
                    volatility: inner_facts.volatility,
                    trivial_leaf: false,
                };
                let node = ProgramNode::Lowered(LoweredNode::Unary {
                    op: *op,
                    input: Box::new(inner_node),
                    data_type,
                });
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Binary { op: BinaryOp::And, left, right } => {
                let (l, lf) = self.bind_node(left)?;
                let (r, rf) = self.bind_node(right)?;
                let facts = lf.combine(rf);
                let node = ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::And {
                    left: Box::new(l),
                    right: Box::new(r),
                    data_type: expr.data_type(),
                }));
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Binary { op: BinaryOp::Or, left, right } => {
                let (l, lf) = self.bind_node(left)?;
                let (r, rf) = self.bind_node(right)?;
                let facts = lf.combine(rf);
                let node = ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Or {
                    left: Box::new(l),
                    right: Box::new(r),
                    data_type: expr.data_type(),
                }));
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Binary { op, left, right } => {
                let (l, lf) = self.bind_node(left)?;
                let (r, rf) = self.bind_node(right)?;
                let facts = lf.combine(rf);
                let node = ProgramNode::Lowered(LoweredNode::Binary {
                    op: *op,
                    left: Box::new(l),
                    right: Box::new(r),
                    data_type: expr.data_type(),
                });
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Call { name, args, return_type } => {
                let mut bound_args = Vec::with_capacity(args.len());
                let mut facts = NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: false,
                };
                let mut arg_types = Vec::with_capacity(args.len());
                for arg in args {
                    let (arg_node, arg_facts) = self.bind_node(arg)?;
                    arg_types.push(arg_node.data_type().clone());
                    facts = facts.combine(arg_facts);
                    bound_args.push(arg_node);
                }
                let scalar_id = resolve_plan_function(name, self.catalog).ok_or_else(|| {
                    Anomaly::incorrect(
                        "xtdb/unknown-function",
                        format!("Unknown scalar function '{}'", name.spelling()),
                    )
                })?;
                let selected = self.catalog.select_scalar(scalar_id, &arg_types)?;
                let (dispatch, result_type) = match selected {
                    Selected::Compute { dispatch, result_type } => {
                        let ty = if matches!(return_type, LogicalType::Nothing) {
                            result_type
                        } else {
                            return_type.clone()
                        };
                        (dispatch, ty)
                    }
                    Selected::Effect { .. } => {
                        return Err(Anomaly::fault(
                            "rtdb.eval/effect-in-program",
                            format!(
                                "Effect callable '{}' must be hoisted to RelationNode::Effect before Program::bind",
                                name.spelling()
                            ),
                        ));
                    }
                };
                facts.volatility = facts.volatility.combine(dispatch.volatility());
                let is_lowered = dispatch_is_lowered(&dispatch, self.catalog)?;
                let node = if is_lowered {
                    ProgramNode::Lowered(LoweredNode::Call {
                        dispatch,
                        args: bound_args,
                        result_type,
                    })
                } else {
                    ProgramNode::RowOnly(RowOnlyNode::Call {
                        dispatch,
                        args: bound_args,
                        result_type,
                    })
                };
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Cast { expr: inner, target } => {
                let (inner_node, inner_facts) = self.bind_node(inner)?;
                let plan = lower_plan_cast(inner_node.data_type(), target)?;
                let facts = NodeFacts {
                    has_column_ref: inner_facts.has_column_ref,
                    volatility: inner_facts.volatility.combine(plan.volatility()),
                    trivial_leaf: false,
                };
                let node = ProgramNode::Lowered(LoweredNode::Cast {
                    input: Box::new(inner_node),
                    plan,
                });
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Case { branches, otherwise } => {
                let mut bound_branches = Vec::with_capacity(branches.len());
                let mut facts = NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: false,
                };
                for (cond, val) in branches {
                    let (c, cf) = self.bind_node(cond)?;
                    let (v, vf) = self.bind_node(val)?;
                    facts = facts.combine(cf).combine(vf);
                    bound_branches.push((c, v));
                }
                let (ow, owf) = self.bind_node(otherwise)?;
                facts = facts.combine(owf);
                let node = ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Case {
                    branches: bound_branches,
                    otherwise: Box::new(ow),
                    data_type: expr.data_type(),
                }));
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::SimpleCase { operand, branches, otherwise } => {
                let (op, mut facts) = self.bind_node(operand)?;
                let mut bound_branches = Vec::with_capacity(branches.len());
                for (cand, val) in branches {
                    let (c, cf) = self.bind_node(cand)?;
                    let (v, vf) = self.bind_node(val)?;
                    facts = facts.combine(cf).combine(vf);
                    bound_branches.push((c, v));
                }
                let (ow, owf) = self.bind_node(otherwise)?;
                facts = facts.combine(owf);
                let node = ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::SimpleCase {
                    operand: Box::new(op),
                    branches: bound_branches,
                    otherwise: Box::new(ow),
                    data_type: expr.data_type(),
                }));
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Between { operand, low, high, symmetric } => {
                let (op, of) = self.bind_node(operand)?;
                let (lo, lf) = self.bind_node(low)?;
                let (hi, hf) = self.bind_node(high)?;
                let facts = of.combine(lf).combine(hf);
                let node = ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Between {
                    operand: Box::new(op),
                    low: Box::new(lo),
                    high: Box::new(hi),
                    symmetric: *symmetric,
                    data_type: expr.data_type(),
                }));
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Coalesce(items) => {
                let mut bound = Vec::with_capacity(items.len());
                let mut facts = NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: false,
                };
                for item in items {
                    let (n, f) = self.bind_node(item)?;
                    facts = facts.combine(f);
                    bound.push(n);
                }
                let node = ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::Coalesce {
                    items: bound,
                    data_type: expr.data_type(),
                }));
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::In { expr: inner, values, negated } => {
                let (input, mut facts) = self.bind_node(inner)?;
                let mut bound = Vec::with_capacity(values.len());
                for val in values {
                    let (n, f) = self.bind_node(val)?;
                    facts = facts.combine(f);
                    bound.push(n);
                }
                let node = ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::In {
                    input: Box::new(input),
                    values: bound,
                    negated: *negated,
                    data_type: expr.data_type(),
                }));
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Field { expr: inner, name, data_type } => {
                let (input, inner_facts) = self.bind_node(inner)?;
                let facts = NodeFacts {
                    has_column_ref: inner_facts.has_column_ref,
                    volatility: inner_facts.volatility,
                    trivial_leaf: false,
                };
                let node = ProgramNode::Lowered(LoweredNode::Field {
                    input: Box::new(input),
                    name: name.clone(),
                    data_type: data_type.clone(),
                });
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Subscript { expr: inner, index, data_type } => {
                let (input, inf) = self.bind_node(inner)?;
                let (idx, idxf) = self.bind_node(index)?;
                let facts = inf.combine(idxf);
                let node = ProgramNode::Lowered(LoweredNode::Subscript {
                    input: Box::new(input),
                    index: Box::new(idx),
                    data_type: data_type.clone(),
                });
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::List(items) => {
                let mut bound = Vec::with_capacity(items.len());
                let mut facts = NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: false,
                };
                for item in items {
                    let (n, f) = self.bind_node(item)?;
                    facts = facts.combine(f);
                    bound.push(n);
                }
                let node = ProgramNode::Lowered(LoweredNode::List {
                    items: bound,
                    data_type: expr.data_type(),
                });
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::Struct(fields) => {
                let mut bound = Vec::with_capacity(fields.len());
                let mut facts = NodeFacts {
                    has_column_ref: false,
                    volatility: Volatility::Immutable,
                    trivial_leaf: false,
                };
                for (name, field_expr) in fields {
                    let (n, f) = self.bind_node(field_expr)?;
                    facts = facts.combine(f);
                    bound.push((name.clone(), n));
                }
                let node = ProgramNode::Lowered(LoweredNode::Struct {
                    fields: bound,
                    data_type: expr.data_type(),
                });
                Ok(self.wrap_run_const(node, facts))
            }

            Expr::RowCopy(fields) => {
                let mut columns = Vec::with_capacity(fields.len());
                for field in fields {
                    let idx = self.schema.position(field.id).ok_or_else(|| {
                        Anomaly::fault(
                            "rtdb.eval/missing-column",
                            format!("RowCopy column {:?} is absent from input schema", field.id),
                        )
                    })?;
                    columns.push((idx, field.name.clone(), field.data_type.clone()));
                }
                Ok((
                    ProgramNode::Lowered(LoweredNode::RowCopy {
                        columns,
                        data_type: expr.data_type(),
                    }),
                    NodeFacts {
                        has_column_ref: true,
                        volatility: Volatility::Immutable,
                        trivial_leaf: false,
                    },
                ))
            }

            Expr::Like { expr: inner, pattern, escape, case_insensitive, negated } => {
                let (input, inf) = self.bind_node(inner)?;
                let (pat, pat_facts) = match pattern.as_ref() {
                    Expr::Literal(Value::Utf8(text)) => {
                        let compiled = compile_like_pattern(text, *escape, *case_insensitive)?;
                        (
                            LikePattern::Compiled(compiled),
                            NodeFacts {
                                has_column_ref: false,
                                volatility: Volatility::Immutable,
                                trivial_leaf: true,
                            },
                        )
                    }
                    other => {
                        let (pnode, pfacts) = self.bind_node(other)?;
                        (LikePattern::Dynamic(Box::new(pnode)), pfacts)
                    }
                };
                let facts = inf.combine(pat_facts);
                let node = ProgramNode::Lowered(LoweredNode::Like {
                    input: Box::new(input),
                    pattern: pat,
                    escape: *escape,
                    case_insensitive: *case_insensitive,
                    negated: *negated,
                    data_type: expr.data_type(),
                });
                Ok(self.wrap_run_const(node, facts))
            }
        }
    }
}

fn dispatch_is_lowered(dispatch: &ComputeDispatch, catalog: &FunctionCatalog) -> Result<bool> {
    match dispatch {
        ComputeDispatch::Single(handle) => Ok(catalog.compute_overload(*handle)?.kernel.is_lowered()),
        ComputeDispatch::PerLeg(legs) => {
            for (_, handle) in legs {
                if !catalog.compute_overload(*handle)?.kernel.is_lowered() {
                    return Ok(false);
                }
            }
            Ok(true)
        }
    }
}

/// Maps binary operators with scalar equivalents to [`ScalarId`].
pub(crate) fn binary_op_to_scalar(op: BinaryOp) -> Option<ScalarId> {
    match op {
        BinaryOp::Add => Some(ScalarId::Add),
        BinaryOp::Subtract => Some(ScalarId::Sub),
        BinaryOp::Multiply => Some(ScalarId::Mul),
        BinaryOp::Divide => Some(ScalarId::Div),
        BinaryOp::Modulo => Some(ScalarId::Mod),
        BinaryOp::Eq => Some(ScalarId::Eq),
        BinaryOp::NotEq => Some(ScalarId::NotEq),
        BinaryOp::Lt => Some(ScalarId::Lt),
        BinaryOp::LtEq => Some(ScalarId::LtEq),
        BinaryOp::Gt => Some(ScalarId::Gt),
        BinaryOp::GtEq => Some(ScalarId::GtEq),
        BinaryOp::IsDistinctFrom => Some(ScalarId::DistinctFrom),
        BinaryOp::IsNotDistinctFrom => Some(ScalarId::NullEq),
        BinaryOp::Concat => Some(ScalarId::Concat),
        BinaryOp::BitAnd => Some(ScalarId::BitAnd),
        BinaryOp::BitOr => Some(ScalarId::BitOr),
        BinaryOp::BitXor => Some(ScalarId::BitXor),
        BinaryOp::ShiftLeft => Some(ScalarId::BitShiftLeft),
        BinaryOp::ShiftRight => Some(ScalarId::BitShiftRight),
        BinaryOp::And | BinaryOp::Or => None,
    }
}

/// Resolves a legacy `rtdb_plan::FunctionId` through `FunctionCatalog` (replaced by direct
/// `ComputeDispatch` on `Expr::Call` in the plan cutover).
pub(crate) fn resolve_plan_function(name: &FunctionId, catalog: &FunctionCatalog) -> Option<ScalarId> {
    let raw = name.spelling();
    let lower = raw.to_ascii_lowercase();
    let normalized = lower.replace('-', "_");
    if let Some(Resolved::Scalar(id)) = catalog.resolve(&normalized) {
        return Some(id);
    }
    if let Some(Resolved::Scalar(id)) = catalog.resolve(&lower) {
        return Some(id);
    }
    match normalized.as_str() {
        "+" => Some(ScalarId::Add),
        "-" => Some(ScalarId::Sub),
        "*" => Some(ScalarId::Mul),
        "/" => Some(ScalarId::Div),
        "%" => Some(ScalarId::Mod),
        "=" | "==" => Some(ScalarId::Eq),
        "!=" | "<>" => Some(ScalarId::NotEq),
        "<" => Some(ScalarId::Lt),
        "<=" => Some(ScalarId::LtEq),
        ">" => Some(ScalarId::Gt),
        ">=" => Some(ScalarId::GtEq),
        "||" => Some(ScalarId::Concat),
        _ => None,
    }
}

/// Converts a `rtdb_plan::CastTarget` into a `rtdb_lang::CastPlan`.
pub(crate) fn lower_plan_cast(source: &LogicalType, target: &PlanCastTarget) -> Result<CastPlan> {
    let lang_target = match target {
        PlanCastTarget::Fixed(ty) => match ty {
            LogicalType::Scalar(ScalarType::RegClass) => LangCastTarget::RegClass,
            LogicalType::Scalar(ScalarType::RegProc) => LangCastTarget::RegProc,
            LogicalType::Scalar(ScalarType::Oid) => LangCastTarget::Oid,
            LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) => {
                LangCastTarget::Decimal {
                    precision: *precision,
                    scale: *scale,
                    bit_width: *bit_width,
                }
            }
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => {
                LangCastTarget::Timestamp {
                    unit: *unit,
                    timezone: timezone.clone(),
                    precision: None,
                }
            }
            LogicalType::Scalar(ScalarType::Time { unit, .. }) => LangCastTarget::Time {
                unit: *unit,
                precision: None,
            },
            other => LangCastTarget::Logical(other.clone()),
        },
        PlanCastTarget::DecimalDefault => LangCastTarget::Decimal {
            precision: 38,
            scale: 9,
            bit_width: 128,
        },
        PlanCastTarget::IntervalDefault | PlanCastTarget::IntervalEmptyOptions | PlanCastTarget::Interval(_) => {
            LangCastTarget::Logical(LogicalType::Scalar(ScalarType::IntervalMonthDayMicro))
        }
        PlanCastTarget::Temporal(tc) => {
            let prec = tc.precision.and_then(|p| u8::try_from(p).ok());
            match &tc.kind {
                TemporalKind::Time => LangCastTarget::Time {
                    unit: tc.unit,
                    precision: prec,
                },
                TemporalKind::TimestampLocal => LangCastTarget::Timestamp {
                    unit: tc.unit,
                    timezone: None,
                    precision: prec,
                },
                TemporalKind::TimestampZone(tz) => {
                    let zone = match tz {
                        CastTimezone::Explicit(z) => Some(z.clone()),
                        CastTimezone::Session => Some("UTC".to_owned()),
                    };
                    LangCastTarget::Timestamp {
                        unit: tc.unit,
                        timezone: zone,
                        precision: prec,
                    }
                }
                TemporalKind::Duration => {
                    LangCastTarget::Logical(LogicalType::Scalar(ScalarType::Duration(tc.unit)))
                }
            }
        }
        PlanCastTarget::Checked { target, .. } => return lower_plan_cast(source, target),
        PlanCastTarget::List(elem) => {
            let inner = lower_plan_cast(&LogicalType::Null, elem)?;
            LangCastTarget::Logical(LogicalType::list(inner.result_type().clone()))
        }
        PlanCastTarget::Deferred(_) => LangCastTarget::Logical(target.result_type(source)),
    };
    CastPlan::plan(source, &lang_target)
}
