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
    Comparison,
    Arithmetic,
    Concat,
    Direct,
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
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => Lowering::Comparison,
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => Lowering::Arithmetic,
        BinaryOp::Concat => Lowering::Concat,
        BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor | BinaryOp::ShiftLeft | BinaryOp::ShiftRight
        | BinaryOp::And | BinaryOp::Or => Lowering::Direct,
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
    Some(match op {
        BinaryOp::Add => Plan::Add,
        BinaryOp::Sub => Plan::Subtract,
        BinaryOp::Mul => Plan::Multiply,
        BinaryOp::Div => Plan::Divide,
        BinaryOp::Mod => Plan::Modulo,
        BinaryOp::Eq => Plan::Eq,
        BinaryOp::NotEq => Plan::NotEq,
        BinaryOp::Lt => Plan::Lt,
        BinaryOp::LtEq => Plan::LtEq,
        BinaryOp::Gt => Plan::Gt,
        BinaryOp::GtEq => Plan::GtEq,
        BinaryOp::And => Plan::And,
        BinaryOp::Or => Plan::Or,
        BinaryOp::Concat => Plan::Concat,
        BinaryOp::BitAnd => Plan::BitAnd,
        BinaryOp::BitOr => Plan::BitOr,
        BinaryOp::BitXor => Plan::BitXor,
        BinaryOp::ShiftLeft => Plan::ShiftLeft,
        BinaryOp::ShiftRight => Plan::ShiftRight,
        BinaryOp::RegexMatch | BinaryOp::RegexIMatch | BinaryOp::RegexNotMatch | BinaryOp::RegexNotIMatch
        | BinaryOp::JsonArrow | BinaryOp::JsonArrowText | BinaryOp::JsonPath | BinaryOp::JsonPathText => return None,
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn plan_operators_preserve_direction_and_exclude_special_lowerings() {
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
