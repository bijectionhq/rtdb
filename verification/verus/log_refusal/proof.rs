#![feature(proc_macro_hygiene)]

extern crate self as logkeeper;
extern crate self as rtdb_log;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as serde_json;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error_w43_step.rs"]
mod error_w43_step;
#[path = "../../../rust/crates/value/src/error_w46_step.rs"]
mod error_w46_step;
#[path = "../../../rust/crates/value/src/error/names.rs"]
mod names;
#[path = "../../../rust/crates/value/src/error/same_kind.rs"]
mod same_kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
#[path = "../../../rust/crates/value/src/error/code.rs"]
mod code;
#[path = "../../../rust/crates/value/src/error/key.rs"]
mod key;
#[path = "../../../rust/crates/value/src/error/diagnostics.rs"]
mod diagnostics;
#[path = "../../../rust/crates/value/src/error/anomaly.rs"]
mod anomaly;
#[path = "../../../rust/crates/value/src/error/policy.rs"]
mod policy;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/value/src/error/reading.rs"]
mod reading;
mod carried;
pub use carried::Value;
pub mod error {
    pub use crate::{anomaly::Anomaly, code::Code};
    pub use crate::public;
    pub use crate::kind::*;
    pub(crate) use crate::same_kind;
}

use anomaly::Anomaly;
use code::Code;
use diagnostics::Diagnostics;
use key::Key;
use kind::Kind;
use kind::Overload;
use names::ROW_PAGE_UNBOUNDED;
use outcome::OutcomeEffect;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
mod identity;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{identity::Version, line::Lsn}; }
mod backend;
pub use backend::{Precondition, Refusal, WriteError};

#[path = "../../../rust/crates/log/src/errors/refused.rs"]
mod refused;
#[path = "../../../rust/crates/log/src/errors/raised.rs"]
mod raised;

mod errors {
    use crate::error::{Code, FaultKind, Kind};
    pub use crate::refused::*;
    pub use crate::raised::LOG_REGRESSED;

    // Model the log-owned code from log/src/errors.rs at the served boundary.
    #[vstd::prelude::verus_spec]
    pub const HISTORY_LOST: Code = Code { detail: None, name: "rtdb/history-lost", kind: Kind::Fault(FaultKind::Internal) };
}

#[path = "../../../rust/crates/served/src/served/revocation.rs"]
mod revocation;

#[path = "../../../rust/crates/log/src/refusal_step.rs"]
mod refusal_step;
pub use refusal_step::{MutationError, StorageRefusal};

#[path = "../../../rust/crates/cell/src/standings_step.rs"]
mod standings_step;

mod laws;

#[path = "../../../rust/crates/writer/src/home_log_step.rs"]
mod home_log_step;

fn main() {}
