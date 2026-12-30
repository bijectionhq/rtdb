#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_unit_contract;
extern crate self as rtdb_effects;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/storage-encoding/src/submessage.rs"]
pub mod submessage;

#[path = "../../../rust/crates/run-plan/src/contract.rs"]
pub mod contract;
#[path = "../../../rust/crates/run-plan/src/outcome.rs"]
pub mod outcome;
pub mod plan {
    pub use crate::contract;
    pub use crate::{contract::{Next, Plan}, outcome::Outcome};
}

#[path = "../../../rust/crates/storage-encoding/src/object/path.rs"]
pub mod key_path;
pub mod object { pub use crate::key_path as path; }
#[path = "../../../rust/crates/unit-contract/src/key/path.rs"]
mod path;
pub use path::ObjectKey;
#[path = "../../../rust/crates/unit-contract/src/key/space.rs"]
mod space;
pub use space::FamilySpace;

#[path = "../../../rust/crates/unit-contract/src/unit_name/family.rs"]
mod family;
mod unit_name {
    pub(crate) use crate::family::KeyFamily;
}

#[path = "../../../rust/crates/unit-store/src/retirement/codec.rs"]
mod codec;
#[path = "../../../rust/crates/unit-store/src/retirement/admission.rs"]
mod admission;
#[path = "../../../rust/crates/unit-store/src/retirement/gate.rs"]
mod gate;
#[path = "../../../rust/crates/unit-store/src/retirement/pay_run.rs"]
mod pay_run;
#[path = "../../../rust/crates/unit-store/src/retirement/close_run.rs"]
mod close_run;
#[path = "../../../rust/crates/unit-store/src/retirement/send_run.rs"]
mod send_run;

mod laws;

fn main() {}
