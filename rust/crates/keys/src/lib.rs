//! Lineage keyrings and authenticated unit envelopes.

mod cipher;
pub mod keyrings;
pub mod unit;
mod unit_name;
pub mod view;

pub use cipher::{Cipher, SEALED_OVERHEAD};

#[cfg(test)]
extern crate self as rtdb_keys;
#[cfg(test)]
#[path = "../../testkit/src/keyrings.rs"]
mod test_keyrings;

pub use unit_name::{KeyFamily, UnitName, is_unit};
