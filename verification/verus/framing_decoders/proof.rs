#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/envelope/wire.rs"]
mod wire;
mod laws;
mod native_append;

mod bounds;

fn main() {}

#[path = "../../../rust/crates/format/src/envelope/decoder.rs"]
mod decoder;
mod decoder_leaves;

#[path = "../../../rust/crates/format/src/envelope/framing_bytes.rs"]
mod framing_bytes;

#[path = "../../../rust/crates/format/src/envelope/log_headers.rs"]
mod log_headers;
use log_headers::{PROTOBUF_LOG_HEADER, RTDB_EXTENSION_LOG_HEADER, XTDB_REFUSAL_PREFIX};

#[derive(Clone, Copy)]
pub struct Term(i64);
#[derive(Clone, Copy)]
pub struct TermSequence(i64);
pub struct ReplicaBody { variant: u8, value: u64 }
pub struct SourceBody { variant: u8, value: u64 }
#[derive(Clone, Copy)]
pub struct PlacedAttempt { id: u64 }

fn invalid(message: &'static str) -> &'static str { message }
