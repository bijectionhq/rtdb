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

#[path = "../../../rust/crates/erase-ledger/src/settled/page.rs"]
mod page;

mod laws;

fn main() {}
