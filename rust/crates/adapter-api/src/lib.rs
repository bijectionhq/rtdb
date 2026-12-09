#![forbid(unsafe_code)]

//! Wire messages (`rtdb.data.v1`, `rtdb.cell.v1` and `rtdb.admin.v1`, compiled once in `rtdb-wire` and
//! published here per DEVIATIONS Amendment 10) and their gRPC clients.

pub use rtdb_wire::{admin, cell, data};

pub mod client;

pub use client::{AdminClient, CellClient, DataClient, RootAdminClient, admin_paths, cell_paths, data_paths};
