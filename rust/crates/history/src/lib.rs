//! Records and passive register contracts for a database's history.

pub mod admission;
pub mod certificate;
mod entry;
pub mod erasure_time;
pub mod errors;
pub mod evidence;
pub mod fence_evidence;
pub mod fork_filter;
mod frame_extension;
pub mod frame_facts;
pub mod frame_header;
pub mod history_pin;
pub mod lineage;
pub mod mark_fold;
pub mod merkle;
mod register;
pub mod row_deadline;
pub mod writer_evidence;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.history.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}

pub use entry::{Entry, Section};
pub use register::{Register, RegisterSet};

pub use frame_extension::{AlignedFrames, FrameExtension, FrameWitness};
