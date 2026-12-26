//! The pool signer's seals over a database's restorable floors (wave 46 R2) and over a raise of its floor (wave 46 R1).
//!
//! The floors are sealed as a purge receipt is ([`crate::evidence::purge`]): a COSE_Sign1 envelope by the pool signer of
//! the database's pool, under its own domain, over the signer's activation, the cell and pool, and the SHA-256 digest
//! of the floors' canonical content (every field but `seal`, in field order, each length-prefixed or fixed-width).
//! No new key signs it.

use bytes::Bytes;
use rtdb_crypto::cbor::Reader;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use sha2::{Digest as _, Sha256};

use crate::data::v1 as proto;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floors_step;
use floors_step::Opening;

const FLOORS_SEAL: Code = Code::new("rtdb.adapter/floors-seal", Kind::Incorrect(IncorrectKind::Invalid));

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
    const DOMAIN: SigningDomain = SigningDomain::RestorableFloors;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        write_statement(self.activation, &self.cell, &self.pool, &self.floors)
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let (activation, cell, pool, floors) = read_statement(bytes)?;
        Some(Self { activation, cell, pool, floors })
    }
}

/// The statement of each seal of this file: who signed it, for which cell and pool, and the digest of what it binds.
fn write_statement(activation: u64, cell: &str, pool: &str, digest: &[u8; 32]) -> Vec<u8> {
    super::cbor(|b| b.array(floors_step::statement_items()).u64(activation).str(cell).str(pool).bytes(digest))
}

fn read_statement(bytes: &[u8]) -> Option<(u64, String, String, [u8; 32])> {
    let mut decoder = Reader::new(bytes);
    if !floors_step::is_statement(decoder.array()?) {
        return None;
    }
    let activation = decoder.u64()?;
    let cell = decoder.str()?.to_owned();
    let pool = decoder.str()?.to_owned();
    let digest = rtdb_value::record_field::fixed(decoder.bytes()?)?;
    decoder.finished().then_some((activation, cell, pool, digest))
}

fn put_length(hash: &mut Sha256, length: usize) {
    hash.update(floors_step::length_word(length).to_be_bytes());
}

fn put_bytes(hash: &mut Sha256, value: &[u8]) {
    put_length(hash, value.len());
    hash.update(value);
}

fn put_present(hash: &mut Sha256, present: bool) {
    hash.update([floors_step::presence_byte(present)]);
}

/// A cut without its position never has the digest of one that names a position: it gives a mark, and no eight bytes.
fn put_position(hash: &mut Sha256, position: Option<u64>) {
    match position {
        Some(position) => hash.update(position.to_be_bytes()),
        None => hash.update(b"a cut without its position"),
    }
}

fn put_cut(hash: &mut Sha256, cut: Option<&proto::Cut>) {
    put_present(hash, cut.is_some());
    if let Some(cut) = cut {
        put_bytes(hash, &cut.database_id);
        put_position(hash, cut.position);
        let (present, time) = floors_step::time_part(cut.time_micros);
        hash.update([present]);
        if let Some(micros) = time {
            hash.update(micros.to_be_bytes());
        }
    }
}

fn put_incarnation(hash: &mut Sha256, incarnation: Option<&proto::Incarnation>) {
    use proto::incarnation::Opened;
    let (tag, marker) = floors_step::opening_part(match incarnation.and_then(|incarnation| incarnation.opened.as_ref()) {
        None => Opening::Unsaid,
        Some(Opened::Birth(_)) => Opening::Birth,
        Some(Opened::RestoredAt(marker)) => Opening::RestoredAt(*marker),
    });
    hash.update([tag]);
    if let Some(marker) = marker {
        hash.update(marker.to_be_bytes());
    }
}

/// The SHA-256 digest of `floors`' canonical content, its `seal` excluded.
pub fn restorable_floors_digest(floors: &proto::RestorableFloors) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.data.v1.restorable-floors.v1");
    hash.update(floors.head_version.to_be_bytes());
    put_cut(&mut hash, floors.database_floor.as_ref());
    put_length(&mut hash, floors.incarnations.len());
    for entry in &floors.incarnations {
        put_incarnation(&mut hash, entry.incarnation.as_ref());
        put_present(&mut hash, entry.retired.is_some());
        if let Some(retired) = &entry.retired {
            hash.update(retired.marker.to_be_bytes());
            put_cut(&mut hash, retired.cap.as_ref());
        }
        put_cut(&mut hash, entry.floor.as_ref());
    }
    put_length(&mut hash, floors.targets.len());
    for target in &floors.targets {
        put_bytes(&mut hash, target);
    }
    let distinct_versions = floors.incarnations.iter().enumerate().filter_map(|(index, entry)| {
        floors_step::version_row(index, entry.retired.as_ref()?.marker_version)
    });
    for (index, version) in distinct_versions {
        hash.update(b"rtdb.data.v1.retirement.marker_version");
        hash.update(index.to_be_bytes());
        hash.update(version.to_be_bytes());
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
///
/// The seal names no database of its own. Only the cuts among the floors carry a database id, so floors without a cut say
/// nothing of which database of the pool they belong to, and the caller compares the ids of the cuts that are there.
pub fn verify(floors: &proto::RestorableFloors, slot: &PoolSignerSlot) -> Result<FloorsSeal> {
    let statement = Signed::<FloorsSeal>::from_bytes(&floors.seal)?.verify(slot.key())?;
    if !floors_step::seal_binds(statement.activation, slot.version(), &statement.floors, &restorable_floors_digest(floors)) {
        return Err(Anomaly::from_code(FLOORS_SEAL, "The restorable floors' seal does not bind their content"));
    }
    Ok(statement)
}

/// What the pool signer signs for a raise of a database's floor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RaiseSeal {
    /// The pool signer's activation version.
    pub activation: u64,
    pub cell: String,
    pub pool: String,
    /// [`raised_floor_digest`] of the sealed raise.
    pub raised: [u8; 32],
}

impl Signable for RaiseSeal {
    const DOMAIN: SigningDomain = SigningDomain::RaisedFloor;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        write_statement(self.activation, &self.cell, &self.pool, &self.raised)
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let (activation, cell, pool, raised) = read_statement(bytes)?;
        Some(Self { activation, cell, pool, raised })
    }
}

/// The SHA-256 digest of a raise of `database_id`'s floor: the database id, then `raised`'s canonical content, its
/// `seal` excluded.
pub fn raised_floor_digest(database_id: &[u8], raised: &proto::RaisedFloor) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.data.v1.raised-floor.v1");
    put_bytes(&mut hash, database_id);
    hash.update(raised.requested.to_be_bytes());
    hash.update(raised.raised_to.to_be_bytes());
    put_cut(&mut hash, raised.floor.as_ref());
    put_present(&mut hash, raised.clamp.is_some());
    if let Some(clamp) = &raised.clamp {
        hash.update(clamp.holder.to_be_bytes());
        hash.update(clamp.at.to_be_bytes());
        put_present(&mut hash, clamp.pins.is_some());
        if let Some(pins) = &clamp.pins { put_bytes(&mut hash, &prost::Message::encode_to_vec(pins)); }
    }
    hash.finalize().into()
}

/// Seals a raise of `database_id`'s floor with `signer`, the pool signer of the database's `pool` in `cell`.
pub fn seal_raise(raised: &mut proto::RaisedFloor, database_id: &[u8], cell: &str, pool: &str, signer: &PoolSigner) -> Result<()> {
    raised.seal = Bytes::new();
    let statement = RaiseSeal {
        activation: signer.version(), cell: cell.to_owned(), pool: pool.to_owned(), raised: raised_floor_digest(database_id, raised),
    };
    raised.seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(())
}

/// Verifies the seal of a raise of `database_id`'s floor under the pool signer `slot`, and answers what it signed.
pub fn verify_raise(raised: &proto::RaisedFloor, database_id: &[u8], slot: &PoolSignerSlot) -> Result<RaiseSeal> {
    let statement = Signed::<RaiseSeal>::from_bytes(&raised.seal)?.verify(slot.key())?;
    if !floors_step::seal_binds(statement.activation, slot.version(), &statement.raised, &raised_floor_digest(database_id, raised)) {
        return Err(Anomaly::from_code(FLOORS_SEAL, "The raised floor's seal does not bind its content"));
    }
    Ok(statement)
}

/// Pool-signed evidence of a database's floor and collected prefix.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedFloorSeal {
    pub activation: u64,
    pub cell: String,
    pub pool: String,
    pub retained: [u8; 32],
}

impl Signable for RetainedFloorSeal {
    const DOMAIN: SigningDomain = SigningDomain::RetainedFloor;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        write_statement(self.activation, &self.cell, &self.pool, &self.retained)
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let (activation, cell, pool, retained) = read_statement(bytes)?;
        Some(Self { activation, cell, pool, retained })
    }
}

fn retained_floor_digest(retained: &proto::RetainedFloor) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.data.v1.retained-floor.v1");
    put_cut(&mut hash, retained.floor.as_ref());
    hash.update(retained.collected_before.to_be_bytes());
    hash.finalize().into()
}

pub fn seal_retained(retained: &mut proto::RetainedFloor, cell: &str, pool: &str, signer: &PoolSigner) -> Result<()> {
    let statement = RetainedFloorSeal {
        activation: signer.version(), cell: cell.to_owned(), pool: pool.to_owned(), retained: retained_floor_digest(retained),
    };
    retained.seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(())
}

/// Verifies the seal of a retained floor under the pool signer `slot`, and answers what it signed.
///
/// The seal names no database of its own. The caller compares the database id of the floor's cut, and without a cut
/// nothing here says which database of the pool the floor belongs to.
pub fn verify_retained(retained: &proto::RetainedFloor, slot: &PoolSignerSlot) -> Result<RetainedFloorSeal> {
    let statement = Signed::<RetainedFloorSeal>::from_bytes(&retained.seal)?.verify(slot.key())?;
    if !floors_step::seal_binds(statement.activation, slot.version(), &statement.retained, &retained_floor_digest(retained)) {
        return Err(Anomaly::from_code(FLOORS_SEAL, "The retained floor seal does not bind its content"));
    }
    Ok(statement)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(position: u64) -> Option<proto::Cut> {
        Some(proto::Cut { database_id: Bytes::from_static(&[7; 16]), position: Some(position), time_micros: Some(position as i64) })
    }

    #[test]
    fn the_retained_floor_seal_binds_the_floor_and_collection_progress() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut retained = proto::RetainedFloor { floor: cut(10), collected_before: 5, seal: Bytes::new() };
        seal_retained(&mut retained, "cell", "pool", &signer).unwrap();
        let verified = verify_retained(&retained, &signer.slot()).unwrap();
        assert_eq!((verified.activation, verified.cell.as_str(), verified.pool.as_str()), (1, "cell", "pool"));
        let mut changed = retained.clone();
        changed.floor = cut(11);
        assert!(verify_retained(&changed, &signer.slot()).is_err());
        retained.collected_before = 6;
        assert!(verify_retained(&retained, &signer.slot()).is_err());
        assert_ne!(RetainedFloorSeal::DOMAIN, RaiseSeal::DOMAIN);
        assert_ne!(RetainedFloorSeal::DOMAIN, FloorsSeal::DOMAIN);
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
                    retired: Some(proto::Retirement { marker: 50, marker_version: None, cap: cut(30) }),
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
        assert_ne!(base, changed(|floors| floors.incarnations[1].retired = Some(proto::Retirement { marker: 50, marker_version: None, cap: cut(31) })));
        assert_ne!(base, changed(|floors| floors.incarnations[1].retired.as_mut().unwrap().marker_version = Some(51)));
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
        assert_ne!(FloorsSeal::DOMAIN, crate::evidence::purge::PurgeSeal::DOMAIN);
    }

    fn raised() -> proto::RaisedFloor {
        proto::RaisedFloor {
            requested: 40,
            raised_to: 30,
            floor: cut(30),
            clamp: Some(proto::FloorClamp { holder: proto::FloorHolder::Hold as i32, at: 30, pins: None }),
            seal: Bytes::new(),
        }
    }

    #[test]
    fn a_raise_seal_binds_the_database_the_ask_the_floor_and_the_clamp() {
        let database = [7u8; 16];
        let base = raised_floor_digest(&database, &raised());
        let changed = |change: fn(&mut proto::RaisedFloor)| {
            let mut raised = raised();
            change(&mut raised);
            raised_floor_digest(&database, &raised)
        };
        assert_ne!(base, raised_floor_digest(&[8; 16], &raised()));
        assert_ne!(base, changed(|raised| raised.requested = 41));
        assert_ne!(base, changed(|raised| raised.raised_to = 29));
        assert_ne!(base, changed(|raised| raised.floor = cut(31)));
        assert_ne!(base, changed(|raised| raised.clamp = None));
        assert_ne!(base, changed(|raised| raised.clamp = Some(proto::FloorClamp { holder: proto::FloorHolder::ForkBirth as i32, at: 30, pins: None })));
        assert_ne!(base, changed(|raised| raised.clamp.as_mut().unwrap().pins = Some(proto::HoldingPins { name: "feed".into(), ..Default::default() })));
        assert_eq!(base, changed(|raised| raised.seal = Bytes::from_static(b"x")));

        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = raised();
        seal_raise(&mut sealed, &database, "cell", "pool", &signer).unwrap();
        let statement = verify_raise(&sealed, &database, &signer.slot()).unwrap();
        assert_eq!((statement.cell.as_str(), statement.pool.as_str()), ("cell", "pool"));
        assert!(verify_raise(&sealed, &[8; 16], &signer.slot()).is_err(), "another database");
        assert_ne!(RaiseSeal::DOMAIN, FloorsSeal::DOMAIN);
    }

    #[test]
    fn a_raise_seal_authenticates_the_tie_group_clamp() {
        let database = [7u8; 16];
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut receipt = raised();
        receipt.clamp = Some(proto::FloorClamp {
            holder: proto::FloorHolder::Hold as i32, at: receipt.raised_to, pins: None,
        });
        seal_raise(&mut receipt, &database, "cell", "pool", &signer).unwrap();
        assert!(verify_raise(&receipt, &database, &signer.slot()).is_ok());
        receipt.clamp = Some(proto::FloorClamp {
            holder: proto::FloorHolder::TieGroup as i32, at: receipt.raised_to, pins: None,
        });
        assert!(verify_raise(&receipt, &database, &signer.slot()).is_err());
        seal_raise(&mut receipt, &database, "cell", "pool", &signer).unwrap();
        assert!(verify_raise(&receipt, &database, &signer.slot()).is_ok());
    }
}
