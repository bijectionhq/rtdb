use std::sync::Arc;

use rtdb_format::data::StoredEvent;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, Iid, TableRef}, time::Interval, timestamp::Timestamp, position::WireBasis as Basis},
    crate::valid_time::{ValidTime, ValidTimeBound},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Addresses, CustodyGroupId, Cut, FoldMeta, custody::Custody};
use rtdb_format::{protected_row::custody_payload, protected_row::written_basis};
use rtdb_format::custody_group;

pub type CustodyPlacementId = [u8; 16];

/// A protected row as a request names it. Only requests and the log carry it; fold metadata holds its
/// [`CustodyAddress`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustodyTarget<T = Interval> {
    pub table: TableRef,
    pub id: EntityId,
    pub valid: T,
}

impl<T> CustodyTarget<T> {
    pub fn address(self, addresses: &Addresses<'_>) -> Result<CustodyAddress<T>> {
        Ok(CustodyAddress { table: addresses.oid(&self.table)?, iid: addresses.iid(&self.table, &self.id), valid: self.valid })
    }
}

/// A protected row as fold metadata holds it: its table's catalog oid and its keyed iid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustodyAddress<T = Interval> {
    pub table: u32,
    pub iid: Iid,
    pub valid: T,
}

impl<T> CustodyAddress<T> {
    /// Binds the row by its iid alone, which binds its table too. A table first written in the committing record has
    /// its oid only once the record is staged, after the resolve has computed the commitment.
    fn commit_row(&self, hash: &mut Sha256) {
        hash.update(self.iid.as_bytes());
    }

    fn with_valid<U>(&self, valid: U) -> CustodyAddress<U> {
        CustodyAddress { table: self.table, iid: self.iid, valid }
    }
}

fn commit_interval(hash: &mut Sha256, valid: Interval) {
    hash.update(valid.lower().0.to_be_bytes());
    hash.update(valid.upper().0.to_be_bytes());
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedCustodyReservation {
    pub original_placement_id: CustodyPlacementId,
    pub link: CustodyPlacementId,
    pub review_sha256: [u8; 32],
    pub carrier_sha256: [u8; 32],
    pub link_sha256: [u8; 32],
}

/// A placement's reservation: fold metadata holds it with its target's [`CustodyAddress`], a request as a
/// [`ReservationRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustodyReservation<A = CustodyAddress<ValidTime>> {
    pub original: [u8; 32],
    pub source: [u8; 32],
    pub destination: CustodyPlacementId,
    pub link: CustodyPlacementId,
    pub target: A,
    pub review_sha256: [u8; 32],
    pub carrier_sha256: [u8; 32],
    pub link_sha256: [u8; 32],
}

pub type ReservationRequest = CustodyReservation<CustodyTarget<ValidTime>>;

impl ReservationRequest {
    pub fn address(self, addresses: &Addresses<'_>) -> Result<CustodyReservation> {
        let Self { original, source, destination, link, target, review_sha256, carrier_sha256, link_sha256 } = self;
        Ok(CustodyReservation {
            original, source, destination, link, target: target.address(addresses)?, review_sha256, carrier_sha256, link_sha256,
        })
    }
}

impl CustodyReservation {
    pub fn commitment(&self, database_id: [u8; 16], group: CustodyGroupId) -> [u8; 32] {
        let mut hash = Sha256::new();
        if self.target.valid.is_literal() {
            hash.update(b"rtdb/v2/custody-reservation\0");
        } else {
            hash.update(b"rtdb/v2/custody-reservation-relative\0");
        }
        hash.update(database_id);
        hash.update(group);
        hash.update(self.original);
        hash.update(self.source);
        hash.update(self.destination);
        hash.update(self.link);
        self.target.commit_row(&mut hash);
        match self.target.valid {
            ValidTime::Literal(valid) => commit_interval(&mut hash, valid),
            ValidTime::Relative { from, to } => {
                for bound in [from, to] {
                    let (tag, micros) = match bound {
                        ValidTimeBound::Instant(at) => (0, at.0),
                        ValidTimeBound::TransactionMicros(offset) => (1, offset),
                    };
                    hash.update([tag]);
                    hash.update(micros.to_be_bytes());
                }
            }
        }
        hash.update(self.review_sha256);
        hash.update(self.carrier_sha256);
        hash.update(self.link_sha256);
        hash.finalize().into()
    }
}

/// A placed protected row: fold metadata holds it with the row's [`CustodyAddress`], the placing record as a
/// [`PlacedOccurrence`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustodyOccurrence<A = CustodyAddress> {
    pub placement_id: CustodyPlacementId,
    pub target: A,
    pub written: Basis,
    /// The system time of the transaction at `written`, which the protected row's version carries.
    pub written_at: Timestamp,
    /// Locator for the applied carrier receipt.
    #[serde(default)]
    pub receipt_key: Vec<u8>,
    pub ordinal: u64,
    pub carrier_sha256: [u8; 32],
    pub envelope_sha256: [u8; 32],
    pub reservation: Option<[u8; 32]>,
    pub link_sha256: Option<[u8; 32]>,
}

pub type PlacedOccurrence = CustodyOccurrence<CustodyTarget>;

impl PlacedOccurrence {
    pub fn address(self, addresses: &Addresses<'_>) -> Result<CustodyOccurrence> {
        let Self { placement_id, target, written, written_at, receipt_key, ordinal, carrier_sha256, envelope_sha256, reservation, link_sha256 } = self;
        Ok(CustodyOccurrence {
            placement_id, target: target.address(addresses)?, written, written_at, receipt_key, ordinal, carrier_sha256, envelope_sha256,
            reservation, link_sha256,
        })
    }
}

impl CustodyOccurrence {
    /// Whether `row`, read at the target's IID, is the protected version this occurrence placed.
    pub fn matches_row(&self, group: CustodyGroupId, row: &StoredEvent) -> bool {
        written_basis(row) == Some(self.written)
            && row.valid_time == self.target.valid
            && row.iid == self.target.iid
            && custody_group(row) == Some(group)
            && custody_payload(row).is_some_and(|payload| <[u8; 32]>::from(Sha256::digest(&payload.envelope)) == self.envelope_sha256)
    }

    pub fn commitment(&self, group: CustodyGroupId) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v2/custody-occurrence\0");
        hash.update(group);
        hash.update(self.placement_id);
        self.target.commit_row(&mut hash);
        commit_interval(&mut hash, self.target.valid);
        hash.update(self.written.to_bytes());
        hash.update(self.ordinal.to_be_bytes());
        hash.update(self.carrier_sha256);
        hash.update(self.envelope_sha256);
        for commitment in [self.reservation, self.link_sha256] {
            hash.update([u8::from(commitment.is_some())]);
            if let Some(commitment) = commitment {
                hash.update(commitment);
            }
        }
        hash.finalize().into()
    }
}

pub struct CustodyPlacementEntry<'a> {
    pub group: CustodyGroupId,
    pub placement_id: CustodyPlacementId,
    pub enrolled: Basis,
    pub reservation: Option<[u8; 32]>,
    pub occurrence: Option<&'a CustodyOccurrence>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ReservedPlacement {
    pub at: Basis,
    pub reservation: CustodyReservation,
    pub occurrence: Option<CustodyOccurrence>,
}

impl ReservedPlacement {
    /// Committed under the database id that made the reservation, which a fork child's reader is not.
    pub(super) fn commitment(&self, group: CustodyGroupId) -> [u8; 32] {
        self.reservation.commitment(self.at.database_id(), group)
    }
}

/// Whether a placement at `placed` is applied at `at`.
/// A fold holds its own database id's bases and the ancestors' it inherited at or below the fork position, and positions
/// continue across a fork, so the position alone orders them: the bases' derived order compares database ids first.
pub(super) fn placed_by(placed: Basis, at: Basis) -> bool { placed.position() <= at.position() }

impl FoldMeta {
    pub fn custody_placement_at(
        &self, group: CustodyGroupId, placement_id: CustodyPlacementId, at: Basis,
    ) -> Result<Option<CustodyPlacementEntry<'_>>> {
        self.require_applied(at)?;
        let record = self.custody.live(group)?;
        if let Some(original) = record.original.as_ref().filter(|original| original.placement_id == placement_id && placed_by(original.written, at)) {
            return Ok(Some(CustodyPlacementEntry {
                group, placement_id, enrolled: original.written, reservation: None, occurrence: Some(original),
            }));
        }
        Ok(record.reservations.get(&placement_id).filter(|entry| placed_by(entry.at, at)).map(|entry| CustodyPlacementEntry {
            group, placement_id, enrolled: entry.at,
            reservation: Some(entry.commitment(group)),
            occurrence: entry.occurrence.as_ref().filter(|occurrence| placed_by(occurrence.written, at)),
        }))
    }

    /// Resolve one exact commitment from a captured inventory. The caller confirms the selected occurrence's row with
    /// [`CustodyOccurrence::matches_row`] over its read set.
    pub fn custody_read_occurrence(
        &self, selected: Basis, group: CustodyGroupId, commitment: [u8; 32],
    ) -> Result<([u8; 32], &CustodyOccurrence)> {
        self.require_applied(selected)?;
        let record = self.custody.live(group)?;
        let original = record.original.as_ref().ok_or_else(placement_conflict)?;
        let occurrence = record.occurrence(group, commitment).ok_or_else(placement_conflict)?;
        if !placed_by(original.written, selected) || !placed_by(occurrence.written, selected) || occurrence.receipt_key.is_empty() {
            return Err(placement_conflict());
        }
        Ok((original.commitment(group), occurrence))
    }

    pub fn custody_reservation_at(
        &self, group: CustodyGroupId, placement: CustodyPlacementId, at: Basis,
    ) -> Result<(&CustodyReservation, Basis)> {
        self.require_applied(at)?;
        let reservation = self.custody.live(group)?.reservations.get(&placement)
            .filter(|entry| placed_by(entry.at, at))
            .ok_or_else(placement_conflict)?;
        Ok((&reservation.reservation, reservation.at))
    }

    /// The sealed payload of the occurrence `commitment` names, read from its protected `row`.
    pub fn custody_occurrence_payload(
        &self, selected: Basis, group: CustodyGroupId, commitment: [u8; 32], row: &StoredEvent,
    ) -> Result<rtdb_format::protected_row::CustodyPayload> {
        let (_, occurrence) = self.custody_read_occurrence(selected, group, commitment)?;
        if !occurrence.matches_row(group, row) { return Err(placement_conflict()); }
        custody_payload(row).ok_or_else(placement_conflict)
    }

}

impl Custody {
    /// The group and occurrence commitment a protected `row` contributes, when exactly one placed it.
    pub fn row_contributor(&self, row: &StoredEvent) -> Option<(CustodyGroupId, [u8; 32])> {
        let group = custody_group(row)?;
        let mut matches = self.live(group).ok()?.occurrences()
            .filter(|occurrence| occurrence.matches_row(group, row));
        let occurrence = matches.next()?;
        if matches.next().is_some() { return None; }
        Some((group, occurrence.commitment(group)))
    }

    pub fn check_reservation(&self, group: CustodyGroupId, reservation: &CustodyReservation) -> Result<bool> {
        let record = self.live(group)?;
        if let Some(prior) = record.reservations.get(&reservation.destination) {
            return if &prior.reservation == reservation { Ok(false) } else { Err(placement_conflict()) };
        }
        if reservation.destination <= self.placement_floor
            || reservation.link <= self.placement_floor
            || reservation.destination == reservation.link
            || reservation.review_sha256 == [0; 32]
            || reservation.carrier_sha256 == [0; 32]
            || reservation.link_sha256 == [0; 32]
            || record.original.as_ref().map(|original| original.commitment(group)) != Some(reservation.original)
            || record.occurrence(group, reservation.source).is_none()
        {
            return Err(placement_conflict());
        }
        Ok(true)
    }

    fn check_occurrence(&self, group: CustodyGroupId, occurrence: &CustodyOccurrence, now: Timestamp) -> Result<()> {
        let record = self.live(group)?;
        match occurrence.reservation {
            None if record.original.is_none() && occurrence.link_sha256.is_none()
                && occurrence.placement_id > self.placement_floor => Ok(()),
            Some(commitment) => {
                let pending = record.reservations.get(&occurrence.placement_id).ok_or_else(placement_conflict)?;
                let reservation = &pending.reservation;
                if pending.occurrence.is_some()
                    || placed_by(occurrence.written, pending.at)
                    || pending.commitment(group) != commitment
                    || reservation.target.with_valid(reservation.target.valid.resolve(now)?) != occurrence.target
                    || reservation.carrier_sha256 != occurrence.carrier_sha256
                    || Some(reservation.link_sha256) != occurrence.link_sha256
                {
                    return Err(placement_conflict());
                }
                Ok(())
            }
            None => Err(placement_conflict()),
        }
    }

    pub(super) fn reserve(&mut self, group: CustodyGroupId, reservation: CustodyReservation, at: Basis) -> Result<()> {
        if !self.check_reservation(group, &reservation)? {
            return Err(placement_conflict());
        }
        self.record_reservation(group, reservation, None, at);
        Ok(())
    }

    fn record_reservation(&mut self, group: CustodyGroupId, reservation: CustodyReservation, occurrence: Option<CustodyOccurrence>, at: Basis) {
        self.placement_floor = reservation.destination.max(reservation.link);
        let record = Arc::make_mut(self.groups.get_mut(&group).expect("checked custody group"));
        record.reservations.insert(reservation.destination, ReservedPlacement { at, reservation, occurrence });
    }

    fn derived_reservation(
        &self, group: CustodyGroupId, occurrence: &CustodyOccurrence, derived: DerivedCustodyReservation,
    ) -> Result<CustodyReservation> {
        let original = self.live(group)?.original.as_ref().ok_or_else(placement_conflict)?;
        if occurrence.reservation.is_some()
            || occurrence.receipt_key.is_empty()
            || original.placement_id != derived.original_placement_id
            || original.written != occurrence.written
            || original.receipt_key != occurrence.receipt_key
            || original.ordinal >= occurrence.ordinal
            || occurrence.carrier_sha256 != derived.carrier_sha256
            || occurrence.link_sha256 != Some(derived.link_sha256)
        {
            return Err(placement_conflict());
        }
        let original = original.commitment(group);
        let reservation = CustodyReservation {
            original,
            source: original,
            destination: occurrence.placement_id,
            link: derived.link,
            target: occurrence.target.with_valid(occurrence.target.valid.into()),
            review_sha256: derived.review_sha256,
            carrier_sha256: derived.carrier_sha256,
            link_sha256: derived.link_sha256,
        };
        if !self.check_reservation(group, &reservation)? {
            return Err(placement_conflict());
        }
        Ok(reservation)
    }

    /// Records an occurrence written at the head. The protected row it names is staged in the same transaction, which
    /// the resolver checks; this fold sees no rows.
    pub(super) fn activate(
        &mut self, group: CustodyGroupId, mut occurrence: CustodyOccurrence, derived: Option<DerivedCustodyReservation>, head: Cut,
    ) -> Result<()> {
        if occurrence.written != head.basis
            || occurrence.placement_id == [0; 16]
            || occurrence.carrier_sha256 == [0; 32]
            || occurrence.envelope_sha256 == [0; 32]
            || !occurrence.receipt_key.is_empty() && !(16..=64).contains(&occurrence.receipt_key.len())
        {
            return Err(placement_conflict());
        }
        if let Some(derived) = derived {
            let reservation = self.derived_reservation(group, &occurrence, derived)?;
            occurrence.reservation = Some(reservation.commitment(head.basis.database_id(), group));
            self.record_reservation(group, reservation, Some(occurrence), head.basis);
            return Ok(());
        }
        self.check_occurrence(group, &occurrence, head.system_time)?;
        let record = Arc::make_mut(self.groups.get_mut(&group).expect("checked custody group"));
        if occurrence.reservation.is_some() {
            let reservation = record.reservations.get_mut(&occurrence.placement_id).expect("checked custody reservation");
            reservation.occurrence = Some(occurrence);
        } else {
            self.placement_floor = occurrence.placement_id;
            record.original = Some(occurrence);
        }
        Ok(())
    }
}

pub(super) fn placement_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/custody-placement", "Custody placement differs from its original, reservation or ordered occurrence")
}

#[cfg(test)]
mod tests {
    use rtdb_format::data::StoredOperation;
    use rtdb_value::{ordered::StructFields, timestamp::Timestamp, value::Value};

    use super::*;
    use crate::meta::fold_meta::FoldMetaEffect;
    use rtdb_log::applied_cut::Cut;
    use rtdb_format::{protected_row::{CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN}, CUSTODY_GROUP_COLUMN};
    use rtdb_format::protected_row::WRITTEN_BASIS_COLUMN;
    use crate::table_catalog::TableCatalog;

    #[test]
    fn certified_placement_ids_cannot_be_replayed_in_another_group() -> Result<()> {
        let own = [1; 16];
        let first = [2; 16];
        let second = [3; 16];
        let head = Cut { basis: Basis::new(own, 1), system_time: Timestamp(1) };
        let mut custody = Custody::default();
        custody.create_group(first, head)?;
        custody.create_group(second, head)?;
        let occurrence = |placement: u128| CustodyOccurrence {
            placement_id: placement.to_be_bytes(),
            target: CustodyAddress { table: 1, iid: Iid([4; 16]), valid: Interval::ALL },
            written: head.basis, written_at: head.system_time, receipt_key: vec![5; 16], ordinal: 1,
            carrier_sha256: [6; 32], envelope_sha256: [7; 32], reservation: None, link_sha256: None,
        };
        let original = occurrence(10);
        let commitment = original.commitment(first);
        custody.activate(first, original, None, head)?;
        let reservation = CustodyReservation {
            original: commitment, source: commitment, destination: 12_u128.to_be_bytes(), link: 11_u128.to_be_bytes(),
            target: occurrence(12).target.with_valid(Interval::ALL.into()),
            review_sha256: [8; 32], carrier_sha256: [9; 32], link_sha256: [10; 32],
        };
        custody.reserve(first, reservation.clone(), Basis::new(own, 2))?;
        assert!(!custody.check_reservation(first, &reservation)?);
        assert_eq!(custody.placement_floor, 12_u128.to_be_bytes());
        custody.revoke_group(first, Cut { basis: Basis::new(own, 3), system_time: Timestamp(3) })?;
        for replay in [10, 11, 12] {
            assert_eq!(custody.activate(second, occurrence(replay), None, head).unwrap_err().code, "rtdb/custody-placement");
        }
        custody.activate(second, occurrence(13), None, head)?;
        assert_eq!(custody.placement_floor, 13_u128.to_be_bytes());
        Ok(())
    }

    #[test]
    fn a_placed_row_is_found_by_the_keyed_iid_its_occurrence_folded() -> Result<()> {
        let secrets = TableRef::new("public", "secrets");
        let catalog = TableCatalog::default().with_entries_for([secrets.clone()])?;
        let key = rtdb_testkit::keys::lineage_keys();
        let (group, written, envelope) = ([5; 16], Basis::new([1; 16], 1), b"sealed".to_vec());
        let meta = FoldMeta::new([1; 16]).advance(Cut { basis: written, system_time: Timestamp(1) })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group })?
            .apply_above(FoldMetaEffect::ActivateCustodyOccurrence { group, occurrence: PlacedOccurrence {
                placement_id: [4; 16], target: CustodyTarget { table: secrets.clone(), id: EntityId::Integer(1), valid: Interval::ALL },
                written, written_at: Timestamp(1), receipt_key: vec![9; 16], ordinal: 1, carrier_sha256: [1; 32], envelope_sha256: Sha256::digest(&envelope).into(),
                reservation: None, link_sha256: None,
            } }, Timestamp::MIN, &Addresses::new(&catalog, &key))?;
        let row = |id: i64| StoredEvent {
            position: None, origin: None, entity_key: None, iid: key.table(&secrets).of(&EntityId::Integer(id)), system_from: Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(id)),
                (WRITTEN_BASIS_COLUMN.into(), Value::Binary(written.to_bytes().to_vec())),
                (CUSTODY_GROUP_COLUMN.into(), Value::Binary(group.to_vec())),
                (CUSTODY_BINDING_COLUMN.into(), Value::Binary(vec![3; 32])),
                (CUSTODY_PAYLOAD_COLUMN.into(), Value::Binary(envelope.clone())),
            ])),
        };
        let (contributed, commitment) = meta.custody().row_contributor(&row(1)).expect("the protected row has its occurrence");
        assert_eq!(contributed, group);
        assert_eq!(meta.custody_occurrence_payload(written, group, commitment, &row(1))?.envelope, envelope);
        assert_eq!(meta.custody().row_contributor(&row(2)), None, "another row of the table was not placed");
        Ok(())
    }
}
