#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
pub mod hash { pub type Digest = [u8; 32]; }
pub mod error {
    #[derive(Clone, Copy)]
    pub enum ReservationStock { Count, LeaseTime }

    #[derive(Clone, Copy)]
    pub struct ReservationStockExhaustion { pub stock: ReservationStock }
}

/// The book reads nothing of a guard. It only copies it.
#[derive(Clone, Copy)]
pub struct Footprint(pub u64);

#[path = "../../../rust/crates/typed-model/src/reservation/book.rs"]
pub mod book;
pub use book::Refusal;

use self::stock::{ChargingLimits, StockLimit};

mod laws;

fn main() {}
