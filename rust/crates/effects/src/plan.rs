//! Decisions over I/O, taken apart from the I/O.
//!
//! A [`Plan`] decides: it names the next request, takes the answer, and ends with a value or a refusal of its own.
//! [`drive`] carries out: it hands each request to a port and each answer back to the plan that asked. The driver decides
//! nothing, so what a caller learns follows from the plan's contract and from what the port may answer.
//!
//! A plan holds what it needs and borrows nothing from an answer. No step allocates or boxes for the interface: the plan,
//! the request and the answer move by value, and the port's future has one static type.
//!
//! For work that runs side by side, or that something interrupts, use [`crate::actor`].

pub mod contract;
mod driver;

pub use contract::{Next, Plan};
pub use driver::drive;
