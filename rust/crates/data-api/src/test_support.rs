#![allow(dead_code)]

//! A real placed cell for the data calls' race tests: databases on in-process keepers over a memory storage domain
//! (the fixture `rtdb-cell-api` and `rtdb-host` hold too), and the successor and suspension records a race needs.

pub(crate) mod cell_logs;
pub(crate) mod placed_cell;
pub(crate) mod suspension;
