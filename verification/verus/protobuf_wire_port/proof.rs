#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

#[path = "../../../rust/crates/format/src/envelope/prost_port.rs"]
mod prost_port;

use prost_port::{ProstPort, replica_bytes, replica_from_bytes, source_bytes, source_from_bytes};

pub struct SourceBody { kind: u8 }
pub struct ReplicaBody { kind: u8 }
pub type Result<T> = core::result::Result<T, &'static str>;

verus! {
fn source_round_trip<P: ProstPort>(port: &P, body: &SourceBody) -> (out: Result<Option<SourceBody>>)
    requires source_from_bytes(source_bytes(*body)) == Some(Some(*body)),
    ensures out == Ok(Some(*body)),
{
    let encoded = port.encode_source(&[], body);
    port.decode_source(encoded.as_slice())
}

fn replica_round_trip<P: ProstPort>(port: &P, term: i64, sequence: Option<i64>, body: &ReplicaBody)
    -> (out: Result<(Option<i64>, Option<i64>, Option<ReplicaBody>)>)
    requires replica_from_bytes(replica_bytes(term, sequence, *body)) == Some((Some(term), sequence, Some(*body))),
    ensures out == Ok((Some(term), sequence, Some(*body))),
{
    let encoded = port.encode_replica(&[], term, sequence, body);
    port.decode_replica(encoded.as_slice())
}
}

fn main() {}
