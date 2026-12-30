//! Pure Foundation SQL syntax crate for RTDB (Pass I §3.1, M1, M2).
//!
//! [`ident`] provides the SQL lexicon and identifier rules without dependencies.
//! The `parser` feature adds the lexer, recursive-descent and Pratt parser, AST, budgets and diagnostics.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod ident;

#[cfg(feature = "parser")]
pub mod ast;
#[cfg(feature = "parser")]
pub mod budget;
#[cfg(feature = "parser")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod date_time_field;
#[cfg(feature = "parser")]
pub mod diagnostic;
#[cfg(feature = "parser")]
pub mod errors;
#[cfg(feature = "parser")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod infix;
#[cfg(feature = "parser")]
pub mod lexer;
#[cfg(feature = "parser")]
pub mod parser;
#[cfg(feature = "parser")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod parser_step;
#[cfg(feature = "parser")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod precedence;
#[cfg(feature = "parser")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod token_reader;
#[cfg(feature = "parser")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_option;

#[cfg(feature = "parser")]
pub use budget::ParseBudget;
#[cfg(feature = "parser")]
pub use diagnostic::{Expected, Found, ParseError, Span, SyntaxError};
#[cfg(feature = "parser")]
pub use lexer::{Lexer, Punct, Token, TokenKind};
#[cfg(feature = "parser")]
pub use parser::{Parser, parse_expr, parse_script, parse_statement, parse_tokens_statement};
