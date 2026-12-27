//! The pool signer's seal over a purge receipt.
//!
//! A purge receipt is sealed the way RTDB attests its other data-plane evidence (row-due tickets): a COSE_Sign1
//! envelope by the pool signer of the database's pool, under its own domain.
//! Its payload names the signer's activation, the cell and pool, and the SHA-256 digest of the receipt's canonical
//! content: every field but `seal`, in field order, each length-prefixed or fixed-width.
//! The seal does not expire: a receipt is evidence for as long as the activation's key is known.

#[path = "purge_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The step contracts and loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purge_step;
use purge_step as step;

use bytes::Bytes;
use rtdb_crypto::cbor::Reader;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use sha2::{Digest as _, Sha256};

use crate::data::v1 as proto;

const PURGE_SEAL: Code = Code::new("rtdb.adapter/purge-seal", Kind::Incorrect(IncorrectKind::Invalid));
const PURGE_ASSURANCE: Code = Code::new("rtdb.adapter/purge-assurance", Kind::Incorrect(IncorrectKind::Invalid));

/// Which erasure assurances a verifier takes a purge under.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AcceptedAssurance {
    /// Distributed, attested key custody. A receipt that states local custody, or nothing, is refused.
    #[default]
    DistributedAttested,
    /// Any, stated or not. For development over local custody.
    Any,
}

/// What the pool signer signs for a purge receipt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PurgeSeal {
    /// The pool signer's activation version.
    pub activation: u64,
    pub cell: String,
    pub pool: String,
    /// [`receipt_digest`] of the sealed receipt.
    pub receipt: [u8; 32],
}

impl Signable for PurgeSeal {
    const DOMAIN: SigningDomain = SigningDomain::PurgeReceipt;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let form = step::seal_form(self.activation, &self.cell, &self.pool, &self.receipt);
        super::cbor(|b| b.array(step::seal_items()).u64(form.activation).str(form.cell).str(form.pool).bytes(form.receipt))
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if !step::is_seal(decoder.array()?) {
            return None;
        }
        let form = step::Seal {
            activation: decoder.u64()?, cell: decoder.str()?, pool: decoder.str()?, receipt: decoder.bytes()?,
        };
        let seal = step::read_seal(form, decoder.finished())?;
        Some(Self {
            activation: seal.activation, cell: seal.cell.to_owned(), pool: seal.pool.to_owned(), receipt: seal.receipt,
        })
    }
}

fn put_bytes(hash: &mut Sha256, value: &[u8]) {
    hash.update(step::part_word(value.len()).to_be_bytes());
    hash.update(value);
}

fn put_optional(hash: &mut Sha256, value: Option<i64>) {
    let (tag, micros) = step::optional_time(value);
    hash.update([tag]);
    if let Some(micros) = micros { hash.update(micros.to_be_bytes()); }
}

/// The SHA-256 digest of `receipt`'s canonical content, its `seal` excluded.
pub fn receipt_digest(receipt: &proto::PurgeReceipt) -> [u8; 32] {
    content_digest(receipt, receipt.retired.as_ref())
}

/// The content the pool archived before amending the receipt. This is a
/// comparison identity only. Verification always uses the complete receipt.
pub(crate) fn archived_digest(receipt: &proto::PurgeReceipt) -> [u8; 32] {
    content_digest(receipt, None)
}

fn content_digest(receipt: &proto::PurgeReceipt, retirement: Option<&proto::purge_receipt::Retirement>) -> [u8; 32] {
    use proto::purge_receipt::member_settlement::Discharge;
    use proto::surface_purge::Status;
    let mut hash = Sha256::new();
    hash.update(b"rtdb.data.v1.purge-receipt.v2");
    put_bytes(&mut hash, &receipt.erasure);
    hash.update([step::presence_byte(receipt.erased.is_some())]);
    if let Some(cut) = &receipt.erased {
        put_bytes(&mut hash, &cut.database_id);
        match cut.position {
            Some(position) => hash.update(position.to_be_bytes()),
            None => hash.update(b"a cut without its position"),
        }
        put_optional(&mut hash, cut.time_micros);
    }
    for micros in [receipt.purged_micros, receipt.target_micros, receipt.deadline_micros] {
        hash.update(micros.to_be_bytes());
    }
    hash.update(step::part_word(receipt.surfaces.len()).to_be_bytes());
    for line in &receipt.surfaces {
        hash.update(line.surface.to_be_bytes());
        let status = line.status.as_ref().map(|status| match status {
            Status::Pending(_) => step::Surface::Pending,
            Status::Deleted(_) => step::Surface::Deleted,
            Status::Punctured(_) => step::Surface::Punctured,
        });
        hash.update([step::surface_tag(status)]);
        hash.update(line.deleted_count.to_be_bytes());
        hash.update(line.punctured_count.to_be_bytes());
        put_bytes(&mut hash, &line.digest);
        put_optional(&mut hash, line.settled_micros);
    }
    put_bytes(&mut hash, &receipt.key_posture);
    hash.update(step::part_word(receipt.databases.len()).to_be_bytes());
    for database in &receipt.databases {
        put_bytes(&mut hash, database);
    }
    hash.update([step::presence_byte(receipt.held.is_some())]);
    if let Some(held) = receipt.held {
        hash.update(held.to_be_bytes());
    }
    put_bytes(&mut hash, &receipt.audit);
    if let Some(count) = step::extension_count(receipt.kept_totals.len()) {
        hash.update(b"kept-totals\0");
        hash.update(count.to_be_bytes());
        for total in &receipt.kept_totals {
            put_bytes(&mut hash, &total.database_id);
            hash.update([step::presence_byte(total.table.is_some())]);
            if let Some(table) = &total.table {
                put_bytes(&mut hash, table.schema.as_bytes());
                put_bytes(&mut hash, table.name.as_bytes());
            }
            put_bytes(&mut hash, total.index.as_bytes());
            hash.update(total.generation.to_be_bytes());
            put_bytes(&mut hash, &total.projection);
        }
    }
    if let Some(settlement) = &receipt.durable_settlement {
        hash.update(b"durable-settlement\0");
        hash.update(step::part_word(settlement.members.len()).to_be_bytes());
        for member in &settlement.members {
            put_bytes(&mut hash, &member.database_id);
            hash.update(member.erase_position.to_be_bytes());
            let value = member.discharge.as_ref().map(|cause| match cause {
                Discharge::RewrittenAt(at) => step::Member::Rewritten(*at),
                Discharge::ClearAt(at) => step::Member::Clear(*at),
                Discharge::Disposed(disposal) => step::Member::Disposed { issuer: disposal.at, terminal: disposal.end },
                Discharge::CoveredThrough(through) => step::Member::Covered(*through),
            });
            let (tag, first, terminal) = step::discharge(value);
            hash.update([tag]);
            if let Some(first) = first { hash.update(first.to_be_bytes()); }
            if let Some(terminal) = terminal { hash.update(terminal.to_be_bytes()); }
        }
        hash.update(step::part_word(settlement.key_shredded_positions.len()).to_be_bytes());
        for position in &settlement.key_shredded_positions {
            hash.update(position.to_be_bytes());
        }
    }
    if !receipt.family_mask_digest.is_empty() {
        hash.update(b"family-mask\0");
        put_bytes(&mut hash, &receipt.family_mask_digest);
    }
    if let Some(retired) = retirement {
        hash.update(b"retirement\0");
        hash.update(retired.floor.to_be_bytes());
        put_bytes(&mut hash, &retired.digest);
    }
    if let Some(count) = step::extension_count(receipt.log_holds.len()) {
        hash.update(b"log-holds\0");
        hash.update(count.to_be_bytes());
        for hold in &receipt.log_holds {
            put_bytes(&mut hash, &hold.database_id);
            hash.update(hold.reason.to_be_bytes());
            put_optional(&mut hash, hold.since_micros);
        }
    }
    if let Some(count) = step::extension_count(receipt.lost_regions.len()) {
        hash.update(b"lost-regions\0");
        hash.update(count.to_be_bytes());
        for lost in &receipt.lost_regions {
            put_bytes(&mut hash, lost.cell.as_bytes());
            put_bytes(&mut hash, lost.region.as_bytes());
            put_bytes(&mut hash, &lost.loss_operation_id);
            hash.update(lost.recorded_micros.to_be_bytes());
            put_bytes(&mut hash, &lost.statement_digest);
        }
    }
    if let Some(requested) = receipt.requested_micros {
        hash.update(b"requested\0");
        hash.update(requested.to_be_bytes());
    }
    if step::states_assurance(receipt.erasure_assurance, proto::ErasureAssurance::Unspecified as i32) {
        hash.update(b"erasure-assurance\0");
        hash.update(receipt.erasure_assurance.to_be_bytes());
    }
    hash.finalize().into()
}

/// Seals `receipt` with `signer`, the pool signer of the database's `pool` in `cell`, over its content as it stands.
pub fn seal(receipt: &mut proto::PurgeReceipt, cell: &str, pool: &str, signer: &PoolSigner) -> Result<()> {
    receipt.seal = Bytes::new();
    let statement = PurgeSeal { activation: signer.version(), cell: cell.to_owned(), pool: pool.to_owned(), receipt: receipt_digest(receipt) };
    receipt.seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(())
}

/// Verifies `receipt`'s seal under the pool signer `slot`, and answers what it signed, whose cell and pool the caller
/// checks against the database it asked. The purge must rest on distributed, attested key custody.
pub fn verify(receipt: &proto::PurgeReceipt, slot: &PoolSignerSlot) -> Result<PurgeSeal> {
    verify_accepting(receipt, slot, AcceptedAssurance::default())
}

/// [`verify`] with the caller's own choice of erasure assurances.
pub fn verify_accepting(receipt: &proto::PurgeReceipt, slot: &PoolSignerSlot, accepted: AcceptedAssurance) -> Result<PurgeSeal> {
    let statement = Signed::<PurgeSeal>::from_bytes(&receipt.seal)?.verify(slot.key())?;
    let unbound = || Anomaly::from_code(PURGE_SEAL, "The purge receipt's seal does not bind its content");
    let signed = step::signed_receipt(statement.activation, slot.version(), statement.receipt).ok_or_else(unbound)?;
    let required = match accepted {
        AcceptedAssurance::DistributedAttested => Some(proto::ErasureAssurance::DistributedAttested as i32),
        AcceptedAssurance::Any => None,
    };
    step::check(signed, receipt_digest(receipt), required, receipt.erasure_assurance).map_err(|fault| match fault {
        step::Fault::Content => unbound(),
        step::Fault::Assurance => Anomaly::from_code(PURGE_ASSURANCE, "The purge does not rest on distributed, attested key custody"),
    })?;
    Ok(statement)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt() -> proto::PurgeReceipt {
        proto::PurgeReceipt {
            erasure: Bytes::from_static(&[1; 16]),
            erased: Some(proto::Cut { database_id: Bytes::from_static(&[2; 16]), position: Some(10), time_micros: Some(51) }),
            requested_micros: Some(40),
            purged_micros: 900,
            target_micros: 700,
            deadline_micros: 800,
            surfaces: vec![proto::SurfacePurge {
                surface: proto::PurgeSurface::Pages as i32,
                status: Some(proto::surface_purge::Status::Deleted(proto::Empty {})),
                deleted_count: 3,
                punctured_count: 0,
                digest: Bytes::from_static(&[3; 32]),
                settled_micros: Some(650),
            }],
            key_posture: Bytes::from_static(&[4; 32]),
            databases: vec![Bytes::from_static(&[2; 16])],
            held: Some(1),
            audit: Bytes::from_static(&[5; 32]),
            seal: Bytes::new(),
            kept_totals: vec![proto::purge_receipt::KeptTotal {
                database_id: Bytes::from_static(&[2; 16]), table: Some(proto::Table { schema: "app".into(), name: "items".into() }),
                index: "total".into(), generation: 3, projection: Bytes::from_static(&[6; 32]),
            }],
            family_mask_digest: Bytes::from_static(&[7; 32]),
            retired: None,
            log_holds: Vec::new(),
            lost_regions: Vec::new(),
            erasure_assurance: proto::ErasureAssurance::DistributedAttested as i32,
            durable_settlement: Some(proto::purge_receipt::DurableSettlement {
                members: vec![proto::purge_receipt::MemberSettlement {
                    database_id: Bytes::from_static(&[2; 16]),
                    erase_position: 10,
                    discharge: Some(proto::purge_receipt::member_settlement::Discharge::RewrittenAt(12)),
                }],
                key_shredded_positions: vec![10, 12],
            }),
        }
    }

    #[test]
    fn a_purge_seal_round_trips_only_as_one_complete_four_field_frame() {
        let seal = PurgeSeal {
            activation: u64::MAX, cell: "cell".into(), pool: "pool".into(),
            receipt: std::array::from_fn(|i| i as u8),
        };
        let mut bytes = seal.encode_cbor();
        let opened = PurgeSeal::decode_cbor(&bytes).unwrap();
        assert_eq!(opened, seal);
        assert_eq!(opened.encode_cbor(), bytes);
        for end in 0..bytes.len() {
            assert!(PurgeSeal::decode_cbor(&bytes[..end]).is_none());
        }
        bytes.push(0);
        assert!(PurgeSeal::decode_cbor(&bytes).is_none());
        for (items, size) in [(3, 32), (5, 32), (4, 31), (4, 33)] {
            let malformed = crate::evidence::cbor(|b| b.array(items).u64(1).str("c").str("p").bytes(&vec![1; size]));
            assert!(PurgeSeal::decode_cbor(&malformed).is_none());
        }
    }

    #[test]
    fn a_purge_seal_authenticates_retirement_floor_and_digest() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = receipt();
        let original = receipt_digest(&sealed);
        sealed.retired = Some(proto::purge_receipt::Retirement {
            floor: 11,
            digest: Bytes::from_static(&[8; 32]),
        });
        seal(&mut sealed, "cell", "pool", &signer).unwrap();
        assert!(verify(&sealed, &signer.slot()).is_ok());

        assert_ne!(original, receipt_digest(&sealed));
        assert_eq!(original, super::archived_digest(&sealed));
        let mut revised = sealed.clone();
        revised.requested_micros = Some(12345);
        assert_ne!(original, super::archived_digest(&revised));

        let mut different_floor = sealed.clone();
        different_floor.retired.as_mut().unwrap().floor += 1;
        assert!(verify(&different_floor, &signer.slot()).is_err());

        let mut different_digest = sealed.clone();
        different_digest.retired.as_mut().unwrap().digest = Bytes::from_static(&[9; 32]);
        assert!(verify(&different_digest, &signer.slot()).is_err());

        sealed.retired = None;
        assert!(verify(&sealed, &signer.slot()).is_err());
    }

    #[test]
    fn a_purge_seal_binds_every_field_of_the_receipt_and_the_signers_activation() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = receipt();
        seal(&mut sealed, "cell", "pool", &signer).unwrap();
        let statement = verify(&sealed, &signer.slot()).unwrap();
        assert_eq!((statement.activation, statement.cell.as_str(), statement.pool.as_str()), (1, "cell", "pool"));

        let mut recounted = sealed.clone();
        recounted.surfaces[0].deleted_count = 2;
        assert!(verify(&recounted, &signer.slot()).is_err());
        let mut redated = sealed.clone();
        redated.surfaces[0].settled_micros = None;
        assert!(verify(&redated, &signer.slot()).is_err());
        for requested in [None, Some(41)] {
            let mut asked = sealed.clone();
            asked.requested_micros = requested;
            assert!(verify(&asked, &signer.slot()).is_err(), "nobody changes when the erasure was asked for");
        }
        for held in [None, Some(0)] {
            let mut rehead = sealed.clone();
            rehead.held = held;
            assert!(verify(&rehead, &signer.slot()).is_err());
        }
        let mut rewrote_total = sealed.clone();
        rewrote_total.kept_totals[0].generation += 1;
        assert!(verify(&rewrote_total, &signer.slot()).is_err());
        let mut omitted_totals = sealed.clone();
        omitted_totals.kept_totals.clear();
        assert!(verify(&omitted_totals, &signer.slot()).is_err());
        assert!(verify(&sealed, &PoolSigner::new(2, &[7; 32]).slot()).is_err(), "another activation");
        assert!(verify(&sealed, &PoolSigner::new(1, &[8; 32]).slot()).is_err(), "another key");
        assert!(verify(&receipt(), &signer.slot()).is_err(), "an unsealed receipt");
    }

    #[test]
    fn a_purge_under_a_local_or_unstated_assurance_is_refused_unless_the_verifier_takes_any() {
        use proto::ErasureAssurance::{DistributedAttested, Local, Unspecified};
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut unknown = receipt();
        unknown.erasure_assurance = i32::MAX;
        seal(&mut unknown, "cell", "pool", &signer).unwrap();
        assert_eq!(verify(&unknown, &signer.slot()).unwrap_err().code, PURGE_ASSURANCE);
        assert!(verify_accepting(&unknown, &signer.slot(), AcceptedAssurance::Any).is_ok());
        unknown.erasure_assurance = i32::MIN;
        assert_eq!(verify(&unknown, &signer.slot()).unwrap_err().code, PURGE_SEAL);
        for (stated, admitted) in [(DistributedAttested, true), (Local, false), (Unspecified, false)] {
            let mut sealed = receipt();
            sealed.erasure_assurance = stated as i32;
            seal(&mut sealed, "cell", "pool", &signer).unwrap();
            match verify(&sealed, &signer.slot()) {
                Ok(_) => assert!(admitted, "{stated:?}"),
                Err(error) => assert!(!admitted && error.code == PURGE_ASSURANCE, "{stated:?}"),
            }
            assert!(verify_accepting(&sealed, &signer.slot(), AcceptedAssurance::Any).is_ok(), "{stated:?}");
            for other in [DistributedAttested, Local, Unspecified].into_iter().filter(|other| *other != stated) {
                let mut altered = sealed.clone();
                altered.erasure_assurance = other as i32;
                let error = verify_accepting(&altered, &signer.slot(), AcceptedAssurance::Any).unwrap_err();
                assert_eq!(error.code, PURGE_SEAL, "nobody changes {stated:?} to {other:?}");
            }
        }
    }

    #[test]
    fn a_purge_seal_binds_the_family_mask_alongside_durable_settlement() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = receipt();
        seal(&mut sealed, "cell", "pool", &signer).unwrap();
        assert!(verify(&sealed, &signer.slot()).is_ok());

        let mut changed = sealed.clone();
        changed.family_mask_digest = Bytes::from_static(&[8; 32]);
        assert!(verify(&changed, &signer.slot()).is_err());
        let mut omitted = sealed;
        omitted.family_mask_digest = Bytes::new();
        assert!(verify(&omitted, &signer.slot()).is_err());
    }

    #[test]
    fn purge_receipt_preserves_surface_and_discharge_variants_with_equal_positions() {
        use proto::purge_receipt::member_settlement::Discharge;
        use proto::surface_purge::Status;
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = receipt();
        seal(&mut sealed, "cell", "pool", &signer).unwrap();
        for status in [None, Some(Status::Pending(proto::Empty {})), Some(Status::Punctured(proto::Empty {}))] {
            let mut changed = sealed.clone();
            changed.surfaces[0].status = status;
            assert!(verify(&changed, &signer.slot()).is_err());
        }
        for discharge in [None, Some(Discharge::ClearAt(12)), Some(Discharge::CoveredThrough(12))] {
            let mut changed = sealed.clone();
            changed.durable_settlement.as_mut().unwrap().members[0].discharge = discharge;
            assert!(verify(&changed, &signer.slot()).is_err());
        }
    }

    #[test]
    fn disposal_binds_both_log_coordinates() {
        use proto::purge_receipt::{Disposal, member_settlement::Discharge};
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = receipt();
        let member = |at, end| Some(Discharge::Disposed(Disposal { at, end }));
        sealed.durable_settlement.as_mut().unwrap().members[0].discharge = member(12, 4);
        seal(&mut sealed, "cell", "pool", &signer).unwrap();
        assert!(verify(&sealed, &signer.slot()).is_ok());
        for altered in [member(10, 4), member(12, 5)] {
            sealed.durable_settlement.as_mut().unwrap().members[0].discharge = altered;
            assert!(verify(&sealed, &signer.slot()).is_err());
        }
    }

    #[test]
    fn a_purge_seal_binds_each_durable_settlement_position() {
        use proto::purge_receipt::member_settlement::Discharge;
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sealed = receipt();
        seal(&mut sealed, "cell", "pool", &signer).unwrap();
        assert!(verify(&sealed, &signer.slot()).is_ok());

        let mut altered = sealed.clone();
        altered.durable_settlement.as_mut().unwrap().members[0].erase_position += 1;
        assert!(verify(&altered, &signer.slot()).is_err());
        let mut altered = sealed.clone();
        altered.durable_settlement.as_mut().unwrap().members[0].discharge = Some(Discharge::RewrittenAt(13));
        assert!(verify(&altered, &signer.slot()).is_err());
        let mut altered = sealed.clone();
        altered.durable_settlement.as_mut().unwrap().members[0].discharge = Some(Discharge::Disposed(proto::purge_receipt::Disposal { at: 10, end: 12 }));
        assert!(verify(&altered, &signer.slot()).is_err());
        let mut altered = sealed.clone();
        altered.durable_settlement.as_mut().unwrap().key_shredded_positions.pop();
        assert!(verify(&altered, &signer.slot()).is_err());
        sealed.durable_settlement = None;
        assert!(verify(&sealed, &signer.slot()).is_err());
    }
}
