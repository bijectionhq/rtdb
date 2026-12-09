//! Pure Foundation SQL syntax crate for RTDB (Pass I §3.1, M1, M2).
//!
//! Owns the single keyword [`Lexicon`], the [`Lexer`], the hand-written recursive-descent + Pratt
//! [`Parser`], the exact RTDB-only [`ast`], [`ParseBudget`], and furthest-failure [`SyntaxError`].
//! Depends on Foundation only (`rtdb-budget`, `rtdb-value`).

pub mod ast;
pub mod budget;
pub mod diagnostic;
pub mod lexer;
pub mod lexicon;
pub mod parser;
pub mod errors;

pub use budget::ParseBudget;
pub use diagnostic::{Expected, Found, ParseError, Span, SyntaxError};
pub use lexer::{Lexer, Punct, Token, TokenKind};
pub use lexicon::{Keyword, KeywordClass, Lexicon, fold_unquoted_ident, identifier_needs_quotes, quote_ident};
pub use parser::{Parser, parse_expr, parse_script, parse_statement, parse_tokens_statement};
