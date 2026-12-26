//! JSON operators determine both the path shape and the final text conversion.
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl JsonAccess {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out == Some(JsonAccess::Field)) <==> (op is JsonArrow),
        (out == Some(JsonAccess::FieldText)) <==> (op is JsonArrowText),
        (out == Some(JsonAccess::Path)) <==> (op is JsonPath),
        (out == Some(JsonAccess::PathText)) <==> (op is JsonPathText),
        out is Some <==> (op is JsonArrow || op is JsonArrowText || op is JsonPath || op is JsonPathText),
    ))]
    pub(crate) fn operator(op: BinaryOp) -> Option<Self> {
        match op {
            BinaryOp::JsonArrow => Some(Self::Field),
            BinaryOp::JsonArrowText => Some(Self::FieldText),
            BinaryOp::JsonPath => Some(Self::Path),
            BinaryOp::JsonPathText => Some(Self::PathText),
            BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod
            | BinaryOp::Concat | BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor
            | BinaryOp::ShiftLeft | BinaryOp::ShiftRight | BinaryOp::Eq | BinaryOp::NotEq
            | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq | BinaryOp::And | BinaryOp::Or
            | BinaryOp::RegexMatch | BinaryOp::RegexIMatch | BinaryOp::RegexNotMatch | BinaryOp::RegexNotIMatch => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Path || self is PathText)))]
    pub(crate) fn takes_path(self) -> bool {
        matches!(self, Self::Path | Self::PathText)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is FieldText || self is PathText)))]
    pub(crate) fn returns_text(self) -> bool {
        matches!(self, Self::FieldText | Self::PathText)
    }
}
