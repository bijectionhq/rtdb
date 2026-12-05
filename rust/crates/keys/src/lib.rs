//! Lineage keyrings, authenticated units and storage I/O.

pub mod storage;

mod cipher;
pub mod keyrings;
pub mod record_payload;
pub mod unit;
mod unit_name;

pub use cipher::{Cipher, SEALED_OVERHEAD};

#[cfg(test)]
extern crate self as rtdb_keys;
#[cfg(test)]
mod test_keyrings {
    rtdb_testkit::keyring_fixtures!();
}

pub use unit_name::{KeyFamily, UnitName, is_unit};
