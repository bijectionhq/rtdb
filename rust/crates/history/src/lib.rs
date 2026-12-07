//! Records and passive register contracts for a database's history.

mod entry;
mod register;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.history.rs"));
}

pub use entry::{Entry, Section};
pub use register::{Register, RegisterSet};
