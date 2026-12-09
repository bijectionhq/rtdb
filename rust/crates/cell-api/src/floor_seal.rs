//! The pool signer's seal over a database's restorable floors (wave 46 R2).
//!
//! The floors are sealed as a purge receipt is ([`crate::purge_seal`]): a COSE_Sign1 envelope by the pool signer of
//! the database's pool, under its own domain, over the signer's activation, the cell and pool, and the SHA-256 digest
//! of the floors' canonical content (every field but `seal`, in field order, each length-prefixed or fixed-width).
//! No new key signs it.

use bytes::Bytes;
use minicbor::{Decoder, Encoder};
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest as _, Sha256};

use crate::protocol::proto;

/// What the pool signer signs for a database's restorable floors.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorsSeal {
    /// The pool signer's activation version.
    pub activation: u64,
    pub cell: String,
    pub pool: String,
    /// [`restorable_floors_digest`] of the sealed floors.
    pub floors: [u8; 32],
}

impl Signable for FloorsSeal {
    const DOMAIN: &'static str = "rtdb.data.v1/restorable-floors/v1";
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Encoder::new(Vec::new());
        buffer.array(4)
            .and_then(|b| b.u64(self.activation)?.str(&self.cell)?.str(&self.pool)?.bytes(&self.floors))
            .expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(4) {
            return None;
        }
        let activation = decoder.u64().ok()?;
        let cell = decoder.str().ok()?.to_owned();
        let pool = decoder.str().ok()?.to_owned();
        let floors = decoder.bytes().ok()?.try_into().ok()?;
        (decoder.position() == bytes.len()).then_some(Self { activation, cell, pool, floors })
    }
}

fn put_bytes(hash: &mut Sha256, value: &[u8]) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value);
}

fn put_present(hash: &mut Sha256, present: bool) {
    hash.update([u8::from(present)]);
}

fn put_cut(hash: &mut Sha256, cut: Option<&proto::Cut>) {
    put_present(hash, cut.is_some());
    if let Some(cut) = cut {
        put_bytes(hash, &cut.database_id);
        hash.update(cut.position.to_be_bytes());
        put_present(hash, cut.time_micros.is_some());
        if let Some(micros) = cut.time_micros {
            hash.update(micros.to_be_bytes());
        }
    }
}

fn put_incarnation(hash: &mut Sha256, incarnation: Option<&proto::Incarnation>) {
    use proto::incarnation::Opened;
    match incarnation.and_then(|incarnation| incarnation.opened.as_ref()) {
        None => hash.update([0]),
        Some(Opened::Birth(_)) => hash.update([1]),
        Some(Opened::RestoredAt(marker)) => {
            hash.update([2]);
            hash.update(marker.to_be_bytes());
        }
    }
}

/// The SHA-256 digest of `floors`' canonical content, its `seal` excluded.
pub fn restorable_floors_digest(floors: &proto::RestorableFloors) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.data.v1.restorable-floors.v1");
    hash.update(floors.head_version.to_be_bytes());
    put_cut(&mut hash, floors.database_floor.as_ref());
    hash.update((floors.incarnations.len() as u64).to_be_bytes());
    for entry in &floors.incarnations {
        put_incarnation(&mut hash, entry.incarnation.as_ref());
        put_present(&mut hash, entry.retired.is_some());
        if let Some(retired) = &entry.retired {
            hash.update(retired.marker.to_be_bytes());
            put_cut(&mut hash, retired.cap.as_ref());
        }
        put_cut(&mut hash, entry.floor.as_ref());
    }
    hash.update((floors.targets.len() as u64).to_be_bytes());
    for target in &floors.targets {
        put_bytes(&mut hash, target);
    }
    hash.finalize().into()
}

/// Seals `floors` with `signer`, the pool signer of the database's `pool` in `cell`, over its content as it stands.
pub fn seal(floors: &mut proto::RestorableFloors, cell: &str, pool: &str, signer: &PoolSigner) -> Result<()> {
    floors.seal = Bytes::new();
    let statement = FloorsSeal {
        activation: signer.version(), cell: cell.to_owned(), pool: pool.to_owned(), floors: restorable_floors_digest(floors),
    };
    floors.seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(())
}

/// Verifies `floors`' seal under the pool signer `slot`, and answers what it signed, whose cell and pool the caller
/// checks against the database it asked.
pub fn verify(floors: &proto::RestorableFloors, slot: &PoolSignerSlot) -> Result<FloorsSeal> {
    let statement = Signed::<FloorsSeal>::from_bytes(&floors.seal)?.verify(slot.key())?;
    if statement.activation != slot.version() || statement.floors != restorable_floors_digest(floors) {
        return Err(Anomaly::from_code(crate::errors::FLOORS_SEAL, "The restorable floors' seal does not bind their content"));
    }
    Ok(statement)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(position: u64) -> Option<proto::Cut> {
        Some(proto::Cut { database_id: Bytes::from_static(&[7; 16]), position, time_micros: Some(position as i64) })
    }

    fn floors() -> proto::RestorableFloors {
        use proto::incarnation::Opened;
        proto::RestorableFloors {
            head_version: 3,
            database_floor: cut(25),
            incarnations: vec![
                proto::IncarnationFloor {
                    incarnation: Some(proto::Incarnation { opened: Some(Opened::RestoredAt(50)) }), retired: None, floor: cut(25),
                },
                proto::IncarnationFloor {
                    incarnation: Some(proto::Incarnation { opened: Some(Opened::Birth(proto::Empty {})) }),
                    retired: Some(proto::Retirement { marker: 50, cap: cut(30) }),
                    floor: cut(25),
                },
            ],
            targets: vec![Bytes::from_static(&[1; 16])],
            seal: Bytes::new(),
        }
    }

    #[test]
    fn the_digest_binds_every_incarnations_key_retirement_and_floor_and_every_target() {
        use proto::incarnation::Opened;
        let base = restorable_floors_digest(&floors());
        let changed = |change: fn(&mut proto::RestorableFloors)| {
            let mut floors = floors();
            change(&mut floors);
            restorable_floors_digest(&floors)
        };
        assert_ne!(base, changed(|floors| floors.head_version = 4));
        assert_ne!(base, changed(|floors| floors.database_floor = cut(26)));
        assert_ne!(base, changed(|floors| floors.incarnations[0].floor = cut(26)));
        assert_ne!(base, changed(|floors| floors.incarnations[0].incarnation = Some(proto::Incarnation { opened: Some(Opened::RestoredAt(51)) })));
        assert_ne!(base, changed(|floors| floors.incarnations[1].incarnation = Some(proto::Incarnation { opened: Some(Opened::RestoredAt(0)) })));
        assert_ne!(base, changed(|floors| floors.incarnations[1].retired = Some(proto::Retirement { marker: 50, cap: cut(31) })));
        assert_ne!(base, changed(|floors| floors.incarnations[1].retired = None));
        assert_ne!(base, changed(|floors| { floors.incarnations.pop(); }));
        assert_ne!(base, changed(|floors| floors.targets.clear()));
        assert_eq!(base, changed(|floors| floors.seal = Bytes::from_static(b"x")));
    }

    #[test]
    fn a_floors_seal_verifies_under_the_pool_signer_and_binds_the_floors() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = floors();
        seal(&mut sealed, "cell", "pool", &signer).unwrap();
        let statement = verify(&sealed, &signer.slot()).unwrap();
        assert_eq!((statement.activation, statement.cell.as_str(), statement.pool.as_str()), (1, "cell", "pool"));
        let mut raised = sealed.clone();
        raised.incarnations[1].floor = cut(30);
        assert!(verify(&raised, &signer.slot()).is_err());
        assert!(verify(&sealed, &PoolSigner::new(2, &[7; 32]).slot()).is_err(), "another activation");
        assert!(verify(&floors(), &signer.slot()).is_err(), "unsealed floors");
    }

    #[test]
    fn the_seal_statement_round_trips_under_its_own_domain() {
        let statement = FloorsSeal { activation: 2, cell: "c".into(), pool: "p".into(), floors: [5; 32] };
        assert_eq!(FloorsSeal::decode_cbor(&statement.encode_cbor()), Some(statement));
        assert_ne!(FloorsSeal::DOMAIN, crate::purge_seal::PurgeSeal::DOMAIN);
    }
}
