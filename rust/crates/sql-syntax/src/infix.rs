//! The parser decodes a symbol once and takes the binding level from the resulting operator.
#![allow(unexpected_cfgs)]

use crate::precedence::Level;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One punctuation or operator symbol.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Punct {
    Comma,
    Dot,
    Semi,
    Colon,
    Question,
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Concat,
    Tilde,
    Ampersand,
    Plus,
    Minus,
    Asterisk,
    Solidus,
    Percent,
    BitwiseOr,
    BitwiseXor,
    ShiftLeft,
    ShiftRight,
    Equal,
    NotEqual,
    LtGt,
    Lt,
    Gt,
    Le,
    Ge,
    PgCast,
    PgRegexI,
    PgNotRegex,
    PgNotRegexI,
    JsonArrow,
    JsonArrowText,
    JsonPath,
    JsonPathText,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    BitAnd,
    BitOr,
    BitXor,
    ShiftLeft,
    ShiftRight,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    RegexMatch,
    RegexIMatch,
    RegexNotMatch,
    RegexNotIMatch,
    JsonArrow,
    JsonArrowText,
    JsonPath,
    JsonPathText,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(BinaryOp::Eq)) <==> (symbol is Equal),
    (out == Some(BinaryOp::NotEq)) <==> (symbol is NotEqual || symbol is LtGt),
    (out == Some(BinaryOp::Lt)) <==> (symbol is Lt),
    (out == Some(BinaryOp::LtEq)) <==> (symbol is Le),
    (out == Some(BinaryOp::Gt)) <==> (symbol is Gt),
    (out == Some(BinaryOp::GtEq)) <==> (symbol is Ge),
    (out == Some(BinaryOp::RegexMatch)) <==> (symbol is Tilde),
    (out == Some(BinaryOp::RegexIMatch)) <==> (symbol is PgRegexI),
    (out == Some(BinaryOp::RegexNotMatch)) <==> (symbol is PgNotRegex),
    (out == Some(BinaryOp::RegexNotIMatch)) <==> (symbol is PgNotRegexI),
    (out == Some(BinaryOp::Concat)) <==> (symbol is Concat),
    (out == Some(BinaryOp::BitOr)) <==> (symbol is BitwiseOr),
    (out == Some(BinaryOp::BitXor)) <==> (symbol is BitwiseXor),
    (out == Some(BinaryOp::BitAnd)) <==> (symbol is Ampersand),
    (out == Some(BinaryOp::ShiftLeft)) <==> (symbol is ShiftLeft),
    (out == Some(BinaryOp::ShiftRight)) <==> (symbol is ShiftRight),
    (out == Some(BinaryOp::Add)) <==> (symbol is Plus),
    (out == Some(BinaryOp::Sub)) <==> (symbol is Minus),
    (out == Some(BinaryOp::Mul)) <==> (symbol is Asterisk),
    (out == Some(BinaryOp::Div)) <==> (symbol is Solidus),
    (out == Some(BinaryOp::Mod)) <==> (symbol is Percent),
    (out == Some(BinaryOp::JsonArrow)) <==> (symbol is JsonArrow),
    (out == Some(BinaryOp::JsonArrowText)) <==> (symbol is JsonArrowText),
    (out == Some(BinaryOp::JsonPath)) <==> (symbol is JsonPath),
    (out == Some(BinaryOp::JsonPathText)) <==> (symbol is JsonPathText),
    out is None <==> (symbol is Comma || symbol is Dot || symbol is Semi || symbol is Colon
        || symbol is Question || symbol is LParen || symbol is RParen || symbol is LBracket
        || symbol is RBracket || symbol is LBrace || symbol is RBrace || symbol is PgCast),
))]
pub(crate) fn infix(symbol: Punct) -> Option<BinaryOp> {
    match symbol {
        Punct::Equal => Some(BinaryOp::Eq),
        Punct::NotEqual | Punct::LtGt => Some(BinaryOp::NotEq),
        Punct::Lt => Some(BinaryOp::Lt),
        Punct::Le => Some(BinaryOp::LtEq),
        Punct::Gt => Some(BinaryOp::Gt),
        Punct::Ge => Some(BinaryOp::GtEq),
        Punct::Tilde => Some(BinaryOp::RegexMatch),
        Punct::PgRegexI => Some(BinaryOp::RegexIMatch),
        Punct::PgNotRegex => Some(BinaryOp::RegexNotMatch),
        Punct::PgNotRegexI => Some(BinaryOp::RegexNotIMatch),
        Punct::Concat => Some(BinaryOp::Concat),
        Punct::BitwiseOr => Some(BinaryOp::BitOr),
        Punct::BitwiseXor => Some(BinaryOp::BitXor),
        Punct::Ampersand => Some(BinaryOp::BitAnd),
        Punct::ShiftLeft => Some(BinaryOp::ShiftLeft),
        Punct::ShiftRight => Some(BinaryOp::ShiftRight),
        Punct::Plus => Some(BinaryOp::Add),
        Punct::Minus => Some(BinaryOp::Sub),
        Punct::Asterisk => Some(BinaryOp::Mul),
        Punct::Solidus => Some(BinaryOp::Div),
        Punct::Percent => Some(BinaryOp::Mod),
        Punct::JsonArrow => Some(BinaryOp::JsonArrow),
        Punct::JsonArrowText => Some(BinaryOp::JsonArrowText),
        Punct::JsonPath => Some(BinaryOp::JsonPath),
        Punct::JsonPathText => Some(BinaryOp::JsonPathText),
        Punct::Comma | Punct::Dot | Punct::Semi | Punct::Colon | Punct::Question | Punct::LParen
        | Punct::RParen | Punct::LBracket | Punct::RBracket | Punct::LBrace | Punct::RBrace | Punct::PgCast => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Or <==> (op is Or),
    out is And <==> (op is And),
    out is Comparison <==> (op is Eq || op is NotEq || op is Lt || op is LtEq || op is Gt || op is GtEq),
    out is Pattern <==> (op is RegexMatch || op is RegexIMatch || op is RegexNotMatch || op is RegexNotIMatch),
    out is Bitwise <==> (op is Concat || op is BitOr || op is BitXor || op is BitAnd || op is ShiftLeft || op is ShiftRight),
    out is Additive <==> (op is Add || op is Sub),
    out is Multiplicative <==> (op is Mul || op is Div || op is Mod),
    out is Json <==> (op is JsonArrow || op is JsonArrowText || op is JsonPath || op is JsonPathText),
    !(out is Sign), !(out is Not), !(out is Zone),
))]
pub(crate) fn level(op: BinaryOp) -> Level {
    match op {
        BinaryOp::Or => Level::Or,
        BinaryOp::And => Level::And,
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => Level::Comparison,
        BinaryOp::RegexMatch | BinaryOp::RegexIMatch | BinaryOp::RegexNotMatch | BinaryOp::RegexNotIMatch => Level::Pattern,
        BinaryOp::Concat | BinaryOp::BitOr | BinaryOp::BitXor | BinaryOp::BitAnd | BinaryOp::ShiftLeft | BinaryOp::ShiftRight => Level::Bitwise,
        BinaryOp::Add | BinaryOp::Sub => Level::Additive,
        BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => Level::Multiplicative,
        BinaryOp::JsonArrow | BinaryOp::JsonArrowText | BinaryOp::JsonPath | BinaryOp::JsonPathText => Level::Json,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_inequality_spellings_take_quantifiers_and_cast_is_not_infix() {
        for symbol in [Punct::NotEqual, Punct::LtGt] {
            assert_eq!(infix(symbol), Some(BinaryOp::NotEq));
            assert_eq!(level(infix(symbol).unwrap()), Level::Comparison);
        }
        assert_eq!(infix(Punct::PgCast), None);
        assert_eq!(level(BinaryOp::JsonPathText), Level::Json);
    }
}
