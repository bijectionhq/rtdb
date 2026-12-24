//! The types of foreign crates that Verus must know by name. One file for each crate, and nothing in it but the type: no
//! field, no equality, no order and no function. Compiled for Cargo Verus alone.

#[verifier::verify]
mod serde_json;
#[verifier::verify]
mod uuid;
