//! The pool signer's seals over a database's restorable floors (wave 46 R2) and over a raise of its floor (wave 46 R1).
//!
//! The database's pool signer seals the floors under their own signing domain.
//! The COSE_Sign1 envelope covers the signer's activation, the cell and pool, and the SHA-256 digest of the canonical fields.
//! The digest includes every field except `seal`, in field order, each length-prefixed or fixed-width.

use bytes::Bytes;
use rtdb_history::history_pin::{FloorClamp, FloorHolder, HoldingPins, MAX_INCARNATIONS, MAX_RESTORE_TARGETS, RaisedFloor};
use rtdb_wire::told::cut::Named;
use rtdb_crypto::cbor::Reader;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_crypto::evidence::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use sha2::{Digest as _, Sha256};

use crate::peer::observation::v1 as inventory;
use crate::v1::tables as proto;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floors_step;
use floors_step::Opening;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

const FLOORS_SEAL: Code = Code::new("rtdb.adapter/floors-seal", Kind::Incorrect(IncorrectKind::Invalid));

/// A floor paired with its opening home LSN (absent at birth) and retirement cap in database versions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IncarnationFloor {
    pub opened: Option<u64>,
    pub floor: u64,
    pub retired_cap: Option<u64>,
}

/// The inventory in one head observation. Signature and signer selection are separate from structural admission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Inventory {
    pub own: Named,
    pub live: IncarnationFloor,
    pub retired: Vec<IncarnationFloor>,
    pub targets: Vec<[u8; 16]>,
}

/// The admission floor and the prefix already collected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Retained {
    pub floor: Named,
    pub collected_before: u64,
}

fn malformed() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid floor evidence for this database and request")
}

fn own_cut(database: &[u8], cut: Option<&proto::Cut>) -> Result<Named> {
    let named = cut.ok_or_else(malformed)?.told().map_err(|_| malformed())?;
    if !admission_step::floor_cut(named.database.as_slice() == database, named.position, named.time_micros.is_some()) {
        return Err(malformed());
    }
    Ok(named)
}

fn opening(entry: &inventory::IncarnationFloor) -> Result<Option<u64>> {
    use inventory::incarnation::Opened;
    match entry.incarnation.as_ref().and_then(|inc| inc.opened.as_ref()) {
        Some(Opened::Birth(_)) => Ok(None),
        Some(Opened::RestoredAt(marker)) if admission_step::opener(*marker) => Ok(Some(*marker)),
        _ => Err(malformed()),
    }
}

/// Admit one newest-first chain. Home log positions order openings, while cap and floor
/// comparisons use only database versions. The head's annex version is neither of those.
pub fn admit_inventory(database: &[u8], floors: &inventory::RestorableFloors) -> Result<Inventory> {
    let own = own_cut(database, floors.database_floor.as_ref())?;
    if !admission_step::inventory_fits(
        floors.incarnations.len(), floors.targets.len(), MAX_INCARNATIONS, MAX_RESTORE_TARGETS,
    ) {
        return Err(malformed());
    }
    let (first, rest) = floors.incarnations.split_first().ok_or_else(malformed)?;
    let live = IncarnationFloor {
        opened: opening(first)?, floor: own_cut(database, first.floor.as_ref())?.position, retired_cap: None,
    };
    if !admission_step::live_floor(first.retired.is_some(), live.floor, own.position, floors.targets.len()) {
        return Err(malformed());
    }
    let mut newer = admission_step::Newer { opened: live.opened, retired_at: None };
    let mut retired = Vec::with_capacity(rest.len());
    for entry in rest {
        let retirement = entry.retired.as_ref().ok_or_else(malformed)?;
        let cap = own_cut(database, retirement.cap.as_ref())?.position;
        let opened = opening(entry)?;
        let floor = own_cut(database, entry.floor.as_ref())?.position;
        newer = admission_step::step_back(
            newer, opened, retirement.marker, retirement.marker_version, cap, floor, live.floor,
        ).ok_or_else(malformed)?;
        retired.push(IncarnationFloor { opened, floor, retired_cap: Some(cap) });
    }
    let mut targets = Vec::with_capacity(floors.targets.len());
    for target in &floors.targets {
        let id = rtdb_value::record_field::fixed(target).ok_or_else(malformed)?;
        if !admission_step::foreign_target(
            u128::from_be_bytes(id), u128::from_be_bytes(own.database), targets.last().copied().map(u128::from_be_bytes),
        ) {
            return Err(malformed());
        }
        targets.push(id);
    }
    Ok(Inventory { own, live, retired, targets })
}

/// The collection receipt never certifies history at or above the retained cut.
pub fn admit_retained(database: &[u8], retained: &proto::RetainedFloor) -> Result<Retained> {
    let floor = own_cut(database, retained.floor.as_ref())?;
    if !admission_step::collected_below(retained.collected_before, floor.position) { return Err(malformed()); }
    Ok(Retained { floor, collected_before: retained.collected_before })
}

fn admit_clamp(clamp: &proto::FloorClamp) -> Result<FloorClamp> {
    let holder = match proto::FloorHolder::try_from(clamp.holder).map_err(|_| malformed())? {
        proto::FloorHolder::Unspecified => return Err(malformed()),
        proto::FloorHolder::Hold => FloorHolder::Hold,
        proto::FloorHolder::ScopedHold => FloorHolder::ScopedHold,
        proto::FloorHolder::PinnedCut => FloorHolder::PinnedCut,
        proto::FloorHolder::ForkBirth => FloorHolder::ForkBirth,
        proto::FloorHolder::TieGroup => FloorHolder::TieGroup,
    };
    if let Some(pins) = admission_step::clamp_pins(holder == FloorHolder::Hold, clamp.pins.as_ref()).ok_or_else(malformed)? {
        HoldingPins::try_from(pins).map_err(|_| malformed())?;
    }
    Ok(FloorClamp { holder, at: clamp.at })
}

/// Bind a raise to its database and ask. A repeat can report a floor already above the ask.
pub fn admit_raise(database: &[u8], asked: u64, raised: &proto::RaisedFloor) -> Result<RaisedFloor<Named>> {
    let floor = own_cut(database, raised.floor.as_ref())?;
    let clamp = raised.clamp.as_ref().map(admit_clamp).transpose()?;
    let raise = admission_step::Raise {
        requested: raised.requested, raised_to: raised.raised_to, clamp: clamp.map(|clamp| clamp.at),
    };
    if !admission_step::raise_fits(asked, raise, floor.position) { return Err(malformed()); }
    Ok(RaisedFloor { floor, clamp })
}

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

fn put_incarnation(hash: &mut Sha256, incarnation: Option<&inventory::Incarnation>) {
    use inventory::incarnation::Opened;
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
pub fn restorable_floors_digest(floors: &inventory::RestorableFloors) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.v1.tables.restorable-floors.v1");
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
        hash.update(b"rtdb.v1.tables.retirement.marker_version");
        hash.update(index.to_be_bytes());
        hash.update(version.to_be_bytes());
    }
    hash.finalize().into()
}

/// Seals `floors` with `signer`, the pool signer of the database's `pool` in `cell`, over its content as it stands.
pub fn seal(floors: &mut inventory::RestorableFloors, cell: &str, pool: &str, signer: &PoolSigner) -> Result<()> {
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
pub fn verify(floors: &inventory::RestorableFloors, slot: &PoolSignerSlot) -> Result<FloorsSeal> {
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
    hash.update(b"rtdb.v1.tables.raised-floor.v1");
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
    hash.update(b"rtdb.v1.tables.retained-floor.v1");
    put_cut(&mut hash, retained.floor.as_ref());
    hash.update(retained.collected_before.to_be_bytes());
    put_present(&mut hash, retained.lineage.is_some());
    if let Some(lineage) = &retained.lineage {
        put_bytes(&mut hash, &lineage.challenge);
        put_bytes(&mut hash, &lineage.birth);
        put_position(&mut hash, lineage.writer_epoch);
        put_cut(&mut hash, lineage.head.as_ref());
    }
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
        let mut retained = proto::RetainedFloor { lineage: None, floor: cut(10), collected_before: 5, seal: Bytes::new() };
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

    #[test]
    fn the_pool_binds_every_lineage_field_to_the_same_retained_floor() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut retained = proto::RetainedFloor {
            floor: cut(10), collected_before: 5, seal: Bytes::new(),
            lineage: Some(proto::LineageObservation {
                challenge: Bytes::from(vec![1; 16]), birth: Bytes::from_static(b"birth"), writer_epoch: Some(4), head: cut(25),
            }),
        };
        seal_retained(&mut retained, "cell", "pool", &signer).unwrap();
        assert!(verify_retained(&retained, &signer.slot()).is_ok());
        let reject = |edit: fn(&mut proto::LineageObservation)| {
            let mut changed = retained.clone();
            edit(changed.lineage.as_mut().unwrap());
            assert!(verify_retained(&changed, &signer.slot()).is_err());
        };
        reject(|read| read.challenge = Bytes::from(vec![2; 16]));
        reject(|read| read.birth = Bytes::new());
        reject(|read| read.writer_epoch = None);
        reject(|read| read.head = cut(26));
        retained.lineage = None;
        assert!(verify_retained(&retained, &signer.slot()).is_err());
    }

    fn floors() -> inventory::RestorableFloors {
        use inventory::incarnation::Opened;
        inventory::RestorableFloors {
            head_version: 3,
            database_floor: cut(25),
            incarnations: vec![
                inventory::IncarnationFloor {
                    incarnation: Some(inventory::Incarnation { opened: Some(Opened::RestoredAt(50)) }), retired: None, floor: cut(25),
                },
                inventory::IncarnationFloor {
                    incarnation: Some(inventory::Incarnation { opened: Some(Opened::Birth(proto::Empty {})) }),
                    retired: Some(inventory::Retirement { marker: 50, marker_version: None, cap: cut(30) }),
                    floor: cut(25),
                },
            ],
            targets: vec![Bytes::from_static(&[1; 16])],
            seal: Bytes::new(),
        }
    }

    #[test]
    fn an_authentic_inventory_must_still_form_one_restore_chain_for_this_database() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let database = [7; 16];
        let mut valid = floors();
        valid.incarnations[1].retired.as_mut().unwrap().marker_version = Some(35);
        let admitted = admit_inventory(&database, &valid).unwrap();
        assert_eq!(admitted.live.opened, Some(50));
        assert_eq!(admitted.retired[0].retired_cap, Some(30));
        assert!(admit_inventory(&[8; 16], &valid).is_err());
        let rejected = |change: fn(&mut inventory::RestorableFloors)| {
            let mut bad = valid.clone();
            change(&mut bad);
            seal(&mut bad, "cell", "pool", &signer).unwrap();
            verify(&bad, &signer.slot()).unwrap();
            assert!(admit_inventory(&database, &bad).is_err());
        };
        rejected(|bad| bad.incarnations.clear());
        rejected(|bad| bad.incarnations[1].retired.as_mut().unwrap().marker = 51);
        rejected(|bad| bad.incarnations[1].retired.as_mut().unwrap().marker_version = Some(30));
        rejected(|bad| bad.incarnations[1].floor = cut(26));
        rejected(|bad| bad.incarnations[1].floor = cut(24));
        rejected(|bad| bad.incarnations[1].retired.as_mut().unwrap().cap = cut(22));
        rejected(|bad| bad.incarnations[1].retired = None);
        rejected(|bad| bad.incarnations[0].floor.as_mut().unwrap().position = None);
        rejected(|bad| bad.targets.push(bad.targets[0].clone()));
        rejected(|bad| bad.targets.push(Bytes::from_static(&[7; 16])));
        rejected(|bad| bad.targets[0] = Bytes::from_static(&[0; 16]));
        rejected(|bad| bad.targets[0] = Bytes::from_static(&[1; 15]));
        rejected(|bad| bad.incarnations.resize(MAX_INCARNATIONS + 1, bad.incarnations[1].clone()));
    }

    #[test]
    fn a_retained_prefix_and_a_raise_are_bounded_by_the_floor_in_force() {
        let db = [7; 16];
        let mut retained = proto::RetainedFloor { lineage: None, floor: cut(10), collected_before: 10, seal: Bytes::new() };
        assert_eq!(admit_retained(&db, &retained).unwrap().collected_before, 10);
        assert!(admit_retained(&[8; 16], &retained).is_err());
        retained.collected_before = 11;
        assert!(admit_retained(&db, &retained).is_err());
        let mut receipt = raised();
        assert_eq!(admit_raise(&db, 40, &receipt).unwrap().clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: 30 }));
        assert!(admit_raise(&db, 39, &receipt).is_err());
        receipt.floor = cut(29);
        assert!(admit_raise(&db, 40, &receipt).is_err());
        receipt.floor = cut(50);
        receipt.clamp = None;
        receipt.raised_to = 40;
        assert_eq!(admit_raise(&db, 40, &receipt).unwrap().floor.position, 50, "repeat below the floor");
    }

    #[test]
    fn the_digest_binds_every_incarnations_key_retirement_and_floor_and_every_target() {
        use inventory::incarnation::Opened;
        let base = restorable_floors_digest(&floors());
        let changed = |change: fn(&mut inventory::RestorableFloors)| {
            let mut floors = floors();
            change(&mut floors);
            restorable_floors_digest(&floors)
        };
        assert_ne!(base, changed(|floors| floors.head_version = 4));
        assert_ne!(base, changed(|floors| floors.database_floor = cut(26)));
        assert_ne!(base, changed(|floors| floors.incarnations[0].floor = cut(26)));
        assert_ne!(base, changed(|floors| floors.incarnations[0].incarnation = Some(inventory::Incarnation { opened: Some(Opened::RestoredAt(51)) })));
        assert_ne!(base, changed(|floors| floors.incarnations[1].incarnation = Some(inventory::Incarnation { opened: Some(Opened::RestoredAt(0)) })));
        assert_ne!(base, changed(|floors| floors.incarnations[1].retired = Some(inventory::Retirement { marker: 50, marker_version: None, cap: cut(31) })));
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
        assert_ne!(FloorsSeal::DOMAIN, crate::evidence::cut::judge::AnswerClaim::DOMAIN);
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
