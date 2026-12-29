#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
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

#[path = "../../../rust/crates/tx/src/reservation/book.rs"]
pub mod book;
#[path = "../../../rust/crates/tx-contract/src/reservation/ticket.rs"]
pub mod ticket;

pub struct Limits {
    pub attempt_lease_micros: std::num::NonZeroU64,
}

mod laws;

fn main() {}
