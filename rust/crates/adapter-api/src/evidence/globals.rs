//! Pool authentication of a generation projection and the exact cut it describes.

use bytes::Bytes;
use minicbor::{Decoder, Encoder};
use prost::Message as _;
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use sha2::{Digest as _, Sha256};

use crate::data::v1 as proto;

struct GlobalGenerationsSeal {
    activation: u64,
    cell: String,
    pool: String,
    reply: [u8; 32],
}

impl Signable for GlobalGenerationsSeal {
    const DOMAIN: &'static str = "rtdb.data.v1/global-generations/v1";
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Encoder::new(Vec::new());
        buffer.array(4)
            .and_then(|b| b.u64(self.activation)?.str(&self.cell)?.str(&self.pool)?.bytes(&self.reply))
            .expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(4) { return None; }
        let activation = decoder.u64().ok()?;
        let cell = decoder.str().ok()?.to_owned();
        let pool = decoder.str().ok()?.to_owned();
        let reply = decoder.bytes().ok()?.try_into().ok()?;
        (decoder.position() == bytes.len()).then_some(Self { activation, cell, pool, reply })
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid global generation evidence")
}

fn digest(reply: &proto::ReadGlobalGenerationsReply) -> Result<[u8; 32]> {
    let cut = reply.cut.as_ref().ok_or_else(invalid)?;
    let incarnation = crate::typed::fences::incarnation(&reply.incarnation).map_err(|_| invalid())?;
    if cut.database_id.as_ref() != incarnation.database.0 || incarnation.marker.0 > cut.position
        || reply.evidence.is_none() || !(1..=rtdb_typed::model::MAX_QUERIES).contains(&reply.entries.len())
        || reply.entries.iter().any(|entry| entry.record.is_none() || entry.generation.is_some_and(|generation| generation > cut.position))
    {
        return Err(invalid());
    }
    let canonical = proto::ReadGlobalGenerationsReply { seal: Bytes::new(), ..reply.clone() };
    Ok(Sha256::digest(canonical.encode_to_vec()).into())
}

pub fn seal(reply: &mut proto::ReadGlobalGenerationsReply, cell: &str, pool: &str, signer: &PoolSigner) -> Result<()> {
    let statement = GlobalGenerationsSeal {
        activation: signer.version(), cell: cell.to_owned(), pool: pool.to_owned(), reply: digest(reply)?,
    };
    reply.seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(())
}

/// Verify the pool commitment to an exact projection and match it to the caller's selection.
pub fn verify(
    reply: &proto::ReadGlobalGenerationsReply, request: &proto::ReadGlobalGenerationsRequest,
    cell: &str, pool: &str, slot: &PoolSignerSlot,
) -> Result<()> {
    let cut = reply.cut.as_ref().ok_or_else(invalid)?;
    let statement = Signed::<GlobalGenerationsSeal>::from_bytes(&reply.seal)?.verify(slot.key())?;
    if statement.activation != slot.version() || statement.cell != cell || statement.pool != pool
        || statement.reply != digest(reply)?
        || cut.database_id != request.database_id || request.at.is_some_and(|at| at != cut.position)
        || !reply.entries.iter().map(|entry| entry.record.as_ref()).eq(request.records.iter().map(Some))
    {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::submit::GlobalRef;
    use rtdb_value::coord::{DatabaseId, Version};
    use rtdb_typed::fence::FenceIncarnation;

    #[test]
    fn signed_global_generations_bind_the_database_cut_incarnation_and_selection() {
        let record = |name: &[u8]| crate::typed::global_ref_to_wire(&GlobalRef::Named(name.to_vec())).unwrap();
        let first = record(b"selector");
        let second = record(b"absent");
        let database = DatabaseId([6; 16]);
        let incarnation = FenceIncarnation { database, marker: Version(2) };
        let request = proto::ReadGlobalGenerationsRequest {
            database_id: Bytes::copy_from_slice(&database.0), at: Some(5),
            records: vec![first.clone(), second.clone()], ..Default::default()
        };
        let entry = |record, generation| proto::read_global_generations_reply::Entry { record: Some(record), generation };
        let mut reply = proto::ReadGlobalGenerationsReply {
            cut: Some(proto::Cut { database_id: request.database_id.clone(), position: 5, time_micros: Some(100) }),
            incarnation: Bytes::copy_from_slice(&incarnation.bytes()),
            entries: vec![entry(first, Some(3)), entry(second, None)],
            evidence: Some(proto::ReadCutEvidence::default()), seal: Bytes::new(),
        };
        let signer = PoolSigner::new(1, &[7; 32]);
        seal(&mut reply, "cell", "pool", &signer).unwrap();
        let slot = signer.slot();
        verify(&reply, &request, "cell", "pool", &slot).unwrap();
        assert!(verify(&reply, &request, "cell", "elsewhere", &slot).is_err());
        assert!(verify(&reply, &proto::ReadGlobalGenerationsRequest { at: Some(4), ..request.clone() }, "cell", "pool", &slot).is_err());
        let mut changed = reply.clone();
        changed.entries[1].generation = Some(3);
        assert!(verify(&changed, &request, "cell", "pool", &slot).is_err());
        changed = reply.clone();
        changed.incarnation = Bytes::copy_from_slice(&FenceIncarnation { marker: Version(1), ..incarnation }.bytes());
        assert!(verify(&changed, &request, "cell", "pool", &slot).is_err());
        changed = reply;
        changed.evidence.as_mut().unwrap().anchor = Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {}));
        assert!(verify(&changed, &request, "cell", "pool", &slot).is_err());
    }
}
