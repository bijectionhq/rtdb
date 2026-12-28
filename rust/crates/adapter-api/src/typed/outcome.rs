//! The recorded outcome an [`Applied`](proto::Applied) reply states, as the decision's signed commitment binds it.

use rtdb_typed_model::submit::{
    AddResult, Evidence, Head,
    erasure_bytes,
};
use rtdb_storage_encoding::coord::{DatabaseId, LogCut, LogId, Version};
use rtdb_value::timestamp::Timestamp;
use rtdb_wire::status::Status;

use super::invalid;
use crate::{v1::tables as proto, status::field_refused};

/// Reads the outcome back. A part that the evidence cannot express is refused, so nothing in the reply escapes the commitment.
pub fn applied(database: DatabaseId, wire: &proto::Applied) -> Result<Evidence, Status> {
    let cut = wire.cut.as_ref().ok_or_else(|| invalid("an applied reply names its cut"))?.told().map_err(field_refused)?;
    let add = |add: &proto::AddResult| AddResult { mutation_ordinal: add.mutation_ordinal, effective_delta: add.effective_delta };
    Ok(Evidence::Applied {
        head: Head {
            cut: LogCut { log: LogId::of(database), through: Version(cut.position) }, time: cut.time_micros.map(Timestamp),
        },
        batch_digest: fixed(&wire.batch_digest)?,
        adds: wire.adds.iter().map(add).collect(),
        erasures: wire.erasures.iter()
            .map(|id| erasure_bytes(id).ok_or_else(|| invalid("an erasure id is 16 bytes"))).collect::<Result<_, _>>()?,
        fences: Vec::new(),
    })
}

fn fixed<const N: usize>(bytes: &[u8]) -> Result<[u8; N], Status> {
    bytes.try_into().map_err(|_| invalid("an applied reply has a digest or identity of the wrong width"))
}

