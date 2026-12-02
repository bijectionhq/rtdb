//! File-backed implementation of the key service port.

#![forbid(unsafe_code)]

mod provider;
mod slot;

pub use provider::FileKeyService;
