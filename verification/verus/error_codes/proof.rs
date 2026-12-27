#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/same_kind.rs"]
mod same_kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
pub mod error {
    pub use crate::public;
    pub use crate::kind::*;
    pub(crate) use crate::same_kind;
}

/// The model names each family. Code equality must still distinguish the leaves within it.
mod carried {
    use vstd::prelude::*;

    verus! {
    impl crate::kind::Kind {
        pub fn name(&self) -> (out: &'static str)
            ensures out@ == match *self {
                Self::Incorrect(_) => "incorrect"@,
                Self::Unsupported(_) => "unsupported"@,
                Self::NotFound(_) => "not-found"@,
                Self::Forbidden(_) => "forbidden"@,
                Self::Conflict(_) => "conflict"@,
                Self::Busy(_) => "busy"@,
                Self::Unavailable(_) => "unavailable"@,
                Self::Interrupted(_) => "interrupted"@,
                Self::Fault(_) => "fault"@,
                Self::Route(_) => "route"@,
            },
        {
            match self {
                Self::Incorrect(_) => "incorrect",
                Self::Unsupported(_) => "unsupported",
                Self::NotFound(_) => "not-found",
                Self::Forbidden(_) => "forbidden",
                Self::Conflict(_) => "conflict",
                Self::Busy(_) => "busy",
                Self::Unavailable(_) => "unavailable",
                Self::Interrupted(_) => "interrupted",
                Self::Fault(_) => "fault",
                Self::Route(_) => "route",
            }
        }
    }
    }
}

#[path = "../../../rust/crates/value/src/error/code.rs"]
mod code;

// Context entries cross this boundary without any inspection of JSON.
extern crate self as serde_json;
pub struct Value(Vec<u8>);

#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/value/src/error/reading.rs"]
mod reading;
#[path = "../../../rust/crates/value/src/error/key.rs"]
mod key;
#[path = "../../../rust/crates/value/src/error/diagnostics.rs"]
mod diagnostics;
#[path = "../../../rust/crates/value/src/error/anomaly.rs"]
mod anomaly;
#[path = "../../../rust/crates/value/src/error/after_apply.rs"]
mod after_apply;
#[path = "../../../rust/crates/value/src/error/write_end.rs"]
mod write_end;

use after_apply::MayStand;
use anomaly::{Anomaly, Result};
use code::Code;
use diagnostics::Diagnostics;
use key::Key;
use kind::Kind;
use outcome::OutcomeEffect;

mod laws;

fn main() {}
