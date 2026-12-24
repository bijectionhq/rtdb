#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erase-ledger/src/retirement/window.rs"]
mod window;

mod retirement {
    pub(crate) use crate::window;
}

#[path = "../../../rust/crates/erase-ledger/src/settled/order.rs"]
mod order;

#[path = "../../../rust/crates/erase-ledger/src/settled/family.rs"]
mod family;

mod laws;

fn main() {}
