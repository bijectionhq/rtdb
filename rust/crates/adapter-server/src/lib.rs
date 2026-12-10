#![recursion_limit = "256"]
#![forbid(unsafe_code)]

//! Server bindings for the RTDB adapter's data, cell and admin services.
//! Live and sealed requests share the transport-free adapter protocol.

pub mod admin;
pub mod cell;
pub mod data;
pub mod errors;
pub mod protocol;

#[cfg(test)]
pub(crate) mod test_support;
