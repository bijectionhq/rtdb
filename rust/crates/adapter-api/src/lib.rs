#![forbid(unsafe_code)]

//! Wire messages (`rtdb.data.v1` and `rtdb.cell.v1`, compiled once in `rtdb-wire` and
//! published here per DEVIATIONS Amendment 10) and their gRPC clients.

pub use rtdb_wire::{cell, data};

pub mod client;

pub use client::{CellClient, DataClient, cell_paths, data_paths};
