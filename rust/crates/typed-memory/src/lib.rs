//! In-process serving for typed databases.

#![forbid(unsafe_code)]

pub mod memory;

pub use memory::MaterializedSnapshot;
