#![forbid(unsafe_code)]

//! Flight transport for the RTDB adapter protocol.

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.adapter.v1.rs"));
}

mod feed;
mod flight;
mod validate;

pub use feed::admit_changes;
pub use flight::{Backend, Outcome, ReadStream, Row, Rows, SubmitSuccess, Verb, exchange};
