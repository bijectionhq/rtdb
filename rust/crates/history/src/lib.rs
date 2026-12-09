//! Records and passive register contracts for a database's history.

pub mod admission;
mod entry;
pub mod errors;
pub mod lineage;
mod register;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.history.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}

pub use entry::{Entry, Section};
pub use register::{Register, RegisterSet};
