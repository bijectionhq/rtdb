#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;
extern crate self as rtdb_frame_evidence;
extern crate self as rtdb_history;
extern crate self as rtdb_value;

// Mounted from Cargo and Lake's common Logkeeper commit by
// run_area.py --logkeeper-objects.
mod positions;
pub use positions::Lsn;

extern crate self as rtdb_storage_encoding;
#[path = "../../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;

#[path = "../../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;

pub mod coord {
    pub use crate::database::{DatabaseId, Version};
    pub use crate::line::Lsn;
}

#[path = "../../../../rust/crates/storage-encoding/src/restore_interval.rs"]
mod interval;

#[path = "../../../../rust/crates/history/src/basis/marker_bytes.rs"]
mod marker_bytes;

#[path = "../../../../rust/crates/history/src/basis/reverse.rs"]
mod reverse;

pub mod basis {
    pub use crate::interval::{RestoreLink, UndoneSpan};
    pub use crate::reverse::{RestoreBoundary, RestoreStep};
    pub(crate) use crate::{marker_bytes, reverse};
}

pub mod lineage {
    pub use crate::interval::RestoreMark;
}

#[path = "../../../../rust/crates/frame-evidence/src/frame_header/restored.rs"]
pub mod restored;

pub mod frame_header {
    pub use crate::restored;
    pub use crate::restored::RestoredControlFields;
}

#[path = "../../../../rust/crates/fold-persisted/src/history/restore/chain.rs"]
mod chain;

#[path = "../../../../verification/verus/restore_spans/pages.rs"]
mod pages;

#[path = "../../../../rust/crates/frame-evidence/src/chain_page.rs"]
mod chain_page;

#[path = "../../../../rust/crates/frame-evidence/src/retained_step.rs"]
mod retained_step;

mod served;
mod walk;

fn main() {}
