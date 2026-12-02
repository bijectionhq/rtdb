#![forbid(unsafe_code)]

//! Flight transport for the RTDB adapter protocol.

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.adapter.v1.rs"));
}

mod feed;
mod flight;
mod retention;
mod validate;

pub use feed::{FeedPage, FeedValue, select_changes};
pub use flight::{
    Backend, ChangePoll, Outcome, ReadStream, Row, Rows, SubmitSuccess, Verb, WriterBinding,
    exchange, read_exchange,
};
pub use retention::admit_read_floor;
pub use rtdb_fold::changes::feed::Wait as ChangeWait;
