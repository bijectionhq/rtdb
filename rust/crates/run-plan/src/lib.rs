//! Decisions over I/O, taken apart from the I/O.
//!
//! A [`Plan`] decides: it names the next request, takes the answer, and ends with a value or a refusal of its own.
//! [`drive`] carries out: it hands each request to a port and each answer back to the plan that asked. The driver decides
//! nothing, so what a caller learns follows from the plan's contract and from what the port may answer.
//!
//! A plan holds what it needs and borrows nothing from an answer. No step allocates or boxes for the interface: the plan,
//! the request and the answer move by value, and the port's future has one static type.
//!
//! A request reads or acts. The answer of an act is an [`Outcome`], and an act without an answer is `Unknown`: the plan
//! hears it and decides what follows. A fault of the port ends the run without the plan, so only requests that read may
//! have one ([`MayStop`]). The port of a plan that acts can't fail: its error is [`Infallible`].
//!
//! A port that needs an owner to itself gets it with each request ([`lent`]).
//!
//! An answer of the wrong kind has to be refused by each plan. A request can't name the type of its own answer here: the
//! port is one function with one answer type, and a plan's next request is chosen at run time.
//!
//! A run can be dropped after any act. What a new run then has to show for the same end is
//! `verification/verus/plan_driver/dropped.rs`.
//!
//! An answer that carries bytes carries the owned reservation that pays for them, after the bytes. The plan then holds the
//! two together and frees them together.
//!
//! For work that runs side by side, or that something interrupts, use `rtdb_effects::actor`.
//!
//! This crate depends on nothing, so a crate of pure decisions can state its plans without the effects of `rtdb-effects`,
//! which re-exports it as `plan`.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use core::convert::Infallible;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod contract;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod driver;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lent;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod outcome;

pub use contract::{Next, Plan};
pub use driver::{MayStop, drive};
pub use lent::{Lent, lent};
pub use outcome::Outcome;

/// A port that can't fail stops no run.
impl<Q> MayStop<Infallible> for Q {}
