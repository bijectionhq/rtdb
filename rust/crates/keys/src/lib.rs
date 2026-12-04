//! Lineage keyrings and authenticated unit envelopes.

mod cipher;
pub mod keyrings;
pub mod unit;

pub use cipher::{Cipher, SEALED_OVERHEAD};

#[cfg(test)]
extern crate self as rtdb_keys;
#[cfg(test)]
#[path = "../../testkit/src/keyrings.rs"]
mod test_keyrings;
