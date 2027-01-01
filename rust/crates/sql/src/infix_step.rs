//! How the binder treats the operands of an infix expression.
#![allow(unexpected_cfgs)]

use rtdb_plan::BinaryOp as Plan;
use rtdb_sql_syntax::ast::BinaryOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum JsonAccess {
    Field,
    FieldText,
    Path,
    PathText,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lowering {
    Json(JsonAccess),
    Regex { insensitive: bool, negated: bool },
    Comparison(Plan),
    Arithmetic(Plan),
    Concat,
    Direct(Plan),
}

/// Equality keeps its direct operator even when the operands mix byte kinds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (op is Lt || op is LtEq || op is Gt || op is GtEq) ==> call_requires(mixed, ()),
    ensures match op {
        Plan::Lt | Plan::LtEq | Plan::Gt | Plan::GtEq => call_ensures(mixed, (), out),
        _ => !out,
    },
))]
pub(crate) fn comparison_order_step<F: FnOnce() -> bool>(op: Plan, mixed: F) -> bool {
    matches!(op, Plan::Lt | Plan::LtEq | Plan::Gt | Plan::GtEq) && mixed()
}

/// Both bounds use the same order if either can mix byte kinds with the subject.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !low_mixed ==> call_requires(high_mixed, ()),
    ensures
        low_mixed ==> out,
        !low_mixed ==> call_ensures(high_mixed, (), out),
))]
pub(crate) fn between_order_step<F: FnOnce() -> bool>(low_mixed: bool, high_mixed: F) -> bool {
    low_mixed || high_mixed()
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn mixed_byte_order_only_applies_to_ordering_and_either_bound_suffices() {
    for op in [Plan::Eq, Plan::NotEq, Plan::IsDistinctFrom, Plan::IsNotDistinctFrom] {
        assert!(!comparison_order_step(op, || panic!()));
    }
    for op in [Plan::Lt, Plan::LtEq, Plan::Gt, Plan::GtEq] {
        assert!(comparison_order_step(op, || true));
        assert!(!comparison_order_step(op, || false));
    }
    assert!(between_order_step(true, || panic!()));
    assert!(between_order_step(false, || true));
    assert!(!between_order_step(false, || false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is IsNotDistinctFrom <==> negated,
    out is IsDistinctFrom <==> !negated,
))]
pub(crate) fn distinct_operator(negated: bool) -> Plan {
    if negated { Plan::IsNotDistinctFrom } else { Plan::IsDistinctFrom }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Lowering::Json(JsonAccess::Field)) <==> (op is JsonArrow),
    (out == Lowering::Json(JsonAccess::FieldText)) <==> (op is JsonArrowText),
    (out == Lowering::Json(JsonAccess::Path)) <==> (op is JsonPath),
    (out == Lowering::Json(JsonAccess::PathText)) <==> (op is JsonPathText),
    out is Json <==> (op is JsonArrow || op is JsonArrowText || op is JsonPath || op is JsonPathText),
    out is Regex <==> (op is RegexMatch || op is RegexIMatch || op is RegexNotMatch || op is RegexNotIMatch),
    out matches Lowering::Regex { insensitive, negated } ==> (
        insensitive == (op is RegexIMatch || op is RegexNotIMatch)
        && negated == (op is RegexNotMatch || op is RegexNotIMatch)
    ),
    out is Comparison <==> (op is Eq || op is NotEq || op is Lt || op is LtEq || op is Gt || op is GtEq),
    out is Arithmetic <==> (op is Add || op is Sub || op is Mul || op is Div || op is Mod),
    out is Concat <==> (op is Concat),
    out is Direct <==> (op is BitAnd || op is BitOr || op is BitXor || op is ShiftLeft || op is ShiftRight || op is And || op is Or),
    op is Eq ==> out == Lowering::Comparison(Plan::Eq),
    op is NotEq ==> out == Lowering::Comparison(Plan::NotEq),
    op is Lt ==> out == Lowering::Comparison(Plan::Lt),
    op is LtEq ==> out == Lowering::Comparison(Plan::LtEq),
    op is Gt ==> out == Lowering::Comparison(Plan::Gt),
    op is GtEq ==> out == Lowering::Comparison(Plan::GtEq),
    op is Add ==> out == Lowering::Arithmetic(Plan::Add),
    op is Sub ==> out == Lowering::Arithmetic(Plan::Subtract),
    op is Mul ==> out == Lowering::Arithmetic(Plan::Multiply),
    op is Div ==> out == Lowering::Arithmetic(Plan::Divide),
    op is Mod ==> out == Lowering::Arithmetic(Plan::Modulo),
    op is BitAnd ==> out == Lowering::Direct(Plan::BitAnd),
    op is BitOr ==> out == Lowering::Direct(Plan::BitOr),
    op is BitXor ==> out == Lowering::Direct(Plan::BitXor),
    op is ShiftLeft ==> out == Lowering::Direct(Plan::ShiftLeft),
    op is ShiftRight ==> out == Lowering::Direct(Plan::ShiftRight),
    op is And ==> out == Lowering::Direct(Plan::And),
    op is Or ==> out == Lowering::Direct(Plan::Or),
))]
pub(crate) fn operator(op: BinaryOp) -> Lowering {
    match op {
        BinaryOp::JsonArrow => Lowering::Json(JsonAccess::Field),
        BinaryOp::JsonArrowText => Lowering::Json(JsonAccess::FieldText),
        BinaryOp::JsonPath => Lowering::Json(JsonAccess::Path),
        BinaryOp::JsonPathText => Lowering::Json(JsonAccess::PathText),
        BinaryOp::RegexMatch => Lowering::Regex { insensitive: false, negated: false },
        BinaryOp::RegexIMatch => Lowering::Regex { insensitive: true, negated: false },
        BinaryOp::RegexNotMatch => Lowering::Regex { insensitive: false, negated: true },
        BinaryOp::RegexNotIMatch => Lowering::Regex { insensitive: true, negated: true },
        BinaryOp::Eq => Lowering::Comparison(Plan::Eq),
        BinaryOp::NotEq => Lowering::Comparison(Plan::NotEq),
        BinaryOp::Lt => Lowering::Comparison(Plan::Lt),
        BinaryOp::LtEq => Lowering::Comparison(Plan::LtEq),
        BinaryOp::Gt => Lowering::Comparison(Plan::Gt),
        BinaryOp::GtEq => Lowering::Comparison(Plan::GtEq),
        BinaryOp::Add => Lowering::Arithmetic(Plan::Add),
        BinaryOp::Sub => Lowering::Arithmetic(Plan::Subtract),
        BinaryOp::Mul => Lowering::Arithmetic(Plan::Multiply),
        BinaryOp::Div => Lowering::Arithmetic(Plan::Divide),
        BinaryOp::Mod => Lowering::Arithmetic(Plan::Modulo),
        BinaryOp::Concat => Lowering::Concat,
        BinaryOp::BitAnd => Lowering::Direct(Plan::BitAnd),
        BinaryOp::BitOr => Lowering::Direct(Plan::BitOr),
        BinaryOp::BitXor => Lowering::Direct(Plan::BitXor),
        BinaryOp::ShiftLeft => Lowering::Direct(Plan::ShiftLeft),
        BinaryOp::ShiftRight => Lowering::Direct(Plan::ShiftRight),
        BinaryOp::And => Lowering::Direct(Plan::And),
        BinaryOp::Or => Lowering::Direct(Plan::Or),
    }
}

/// JSON and regular expressions bind through their own calls, never through an ordinary binary expression.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(Plan::Add)) <==> (op is Add),
    (out == Some(Plan::Subtract)) <==> (op is Sub),
    (out == Some(Plan::Multiply)) <==> (op is Mul),
    (out == Some(Plan::Divide)) <==> (op is Div),
    (out == Some(Plan::Modulo)) <==> (op is Mod),
    (out == Some(Plan::Eq)) <==> (op is Eq),
    (out == Some(Plan::NotEq)) <==> (op is NotEq),
    (out == Some(Plan::Lt)) <==> (op is Lt),
    (out == Some(Plan::LtEq)) <==> (op is LtEq),
    (out == Some(Plan::Gt)) <==> (op is Gt),
    (out == Some(Plan::GtEq)) <==> (op is GtEq),
    (out == Some(Plan::And)) <==> (op is And),
    (out == Some(Plan::Or)) <==> (op is Or),
    (out == Some(Plan::Concat)) <==> (op is Concat),
    (out == Some(Plan::BitAnd)) <==> (op is BitAnd),
    (out == Some(Plan::BitOr)) <==> (op is BitOr),
    (out == Some(Plan::BitXor)) <==> (op is BitXor),
    (out == Some(Plan::ShiftLeft)) <==> (op is ShiftLeft),
    (out == Some(Plan::ShiftRight)) <==> (op is ShiftRight),
    out is None <==> (op is RegexMatch || op is RegexIMatch || op is RegexNotMatch || op is RegexNotIMatch
        || op is JsonArrow || op is JsonArrowText || op is JsonPath || op is JsonPathText),
))]
pub(crate) fn plan_operator(op: BinaryOp) -> Option<Plan> {
    match operator(op) {
        Lowering::Comparison(plan) | Lowering::Arithmetic(plan) | Lowering::Direct(plan) => Some(plan),
        Lowering::Concat => Some(Plan::Concat),
        Lowering::Json(_) | Lowering::Regex { .. } => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn plan_operators_preserve_direction_and_exclude_special_lowerings() {
    assert!(matches!(operator(BinaryOp::LtEq), Lowering::Comparison(Plan::LtEq)));
    assert!(matches!(operator(BinaryOp::Div), Lowering::Arithmetic(Plan::Divide)));
    assert!(matches!(operator(BinaryOp::ShiftRight), Lowering::Direct(Plan::ShiftRight)));
    assert!(matches!(operator(BinaryOp::And), Lowering::Direct(Plan::And)));
    assert!(matches!(operator(BinaryOp::Concat), Lowering::Concat));
    assert_eq!(distinct_operator(true), Plan::IsNotDistinctFrom);
    assert_eq!(distinct_operator(false), Plan::IsDistinctFrom);
    assert_eq!(plan_operator(BinaryOp::Lt), Some(Plan::Lt));
    assert_eq!(plan_operator(BinaryOp::GtEq), Some(Plan::GtEq));
    assert_eq!(plan_operator(BinaryOp::Sub), Some(Plan::Subtract));
    assert_eq!(plan_operator(BinaryOp::ShiftRight), Some(Plan::ShiftRight));
    assert_eq!(plan_operator(BinaryOp::RegexNotIMatch), None);
    assert_eq!(plan_operator(BinaryOp::JsonPathText), None);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl JsonAccess {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Path || self is PathText)))]
    pub(crate) fn takes_path(self) -> bool {
        matches!(self, Self::Path | Self::PathText)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is FieldText || self is PathText)))]
    pub(crate) fn returns_text(self) -> bool {
        matches!(self, Self::FieldText | Self::PathText)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if insensitive { "i"@ } else { ""@ },
))]
pub(crate) fn regex_flags_step(insensitive: bool) -> &'static str {
    if insensitive { "i" } else { "" }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum OperandPlan { Comparison(Plan), Arithmetic(Plan), Concat, Direct(Plan) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum BinaryPlan {
    Path(JsonAccess),
    Regex { insensitive: bool, negated: bool },
    Operands(OperandPlan),
}

/// JSON uses the written right operand, while regular expressions require flags and possible negation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match lowering {
        Lowering::Json(access) => BinaryPlan::Path(access),
        Lowering::Regex { insensitive, negated } => BinaryPlan::Regex { insensitive, negated },
        Lowering::Comparison(op) => BinaryPlan::Operands(OperandPlan::Comparison(op)),
        Lowering::Arithmetic(op) => BinaryPlan::Operands(OperandPlan::Arithmetic(op)),
        Lowering::Concat => BinaryPlan::Operands(OperandPlan::Concat),
        Lowering::Direct(op) => BinaryPlan::Operands(OperandPlan::Direct(op)),
    },
))]
pub(crate) fn binary_plan(lowering: Lowering) -> BinaryPlan {
    use Lowering as L;
    match lowering {
        L::Json(access) => BinaryPlan::Path(access),
        L::Regex { insensitive, negated } => BinaryPlan::Regex { insensitive, negated },
        L::Comparison(op) => BinaryPlan::Operands(OperandPlan::Comparison(op)),
        L::Arithmetic(op) => BinaryPlan::Operands(OperandPlan::Arithmetic(op)),
        L::Concat => BinaryPlan::Operands(OperandPlan::Concat),
        L::Direct(op) => BinaryPlan::Operands(OperandPlan::Direct(op)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn arithmetic_requires_promotion_before_applying_the_operator() {
    assert!(matches!(binary_plan(Lowering::Arithmetic(Plan::Add)), BinaryPlan::Operands(OperandPlan::Arithmetic(Plan::Add))));
}
