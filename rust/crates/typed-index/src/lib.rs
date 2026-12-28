//! The indexes that RTDB keeps of a typed table: their projections, their keys and the ranges that a read seeks in them.
//!
//! `rtdb-typed-model` states what a client asks. This crate says where the store files the rows that answer it, so only the
//! fold, the write path and the query engine link it. A client never does.
//!
//! The proof harnesses that mount the modules listed under `areas_only` set `typed_area`.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

pub mod index_projection;
pub mod seek;
