//! Pure Foundation SQL syntax crate for RTDB (Pass I §3.1, M1, M2).
//!
//! Uses the shared [`Lexicon`](rtdb_sql_ident::Lexicon) and owns the [`Lexer`], the hand-written recursive-descent + Pratt
//! [`Parser`], the exact RTDB-only [`ast`], [`ParseBudget`], and furthest-failure [`SyntaxError`].
//! Depends on Foundation only (`rtdb-budget`, `rtdb-value`).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod ast;
pub mod budget;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod date_time_field;
pub mod diagnostic;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod infix;
pub mod lexer;
pub mod parser;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod parser_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod precedence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod token_reader;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_option;
pub mod errors;

pub use budget::ParseBudget;
pub use diagnostic::{Expected, Found, ParseError, Span, SyntaxError};
pub use lexer::{Lexer, Punct, Token, TokenKind};
pub use parser::{Parser, parse_expr, parse_script, parse_statement, parse_tokens_statement};
