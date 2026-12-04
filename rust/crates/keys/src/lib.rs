//! Lineage keyrings, authenticated units and storage I/O.

pub mod storage;

mod cipher;
pub mod keyrings;
pub mod unit;
mod unit_name;

pub use cipher::{Cipher, SEALED_OVERHEAD};

#[cfg(test)]
extern crate self as rtdb_keys;
#[cfg(test)]
#[path = "../../testkit/src/keyrings.rs"]
mod test_keyrings;

pub use unit_name::{KeyFamily, UnitName, is_unit};
