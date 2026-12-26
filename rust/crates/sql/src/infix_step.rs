//! How the binder treats the operands of an infix expression.
#![allow(unexpected_cfgs)]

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
