use std::sync::Arc;

use rtdb_types::{Anomaly, AnomalyCategory, Result, StructFields, TableRef, Value, rtdb_v1::{Basis, ManagedCheckpointReservation, NativeCheckpointCustody}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CustodyGroupId, CustodyInventory, CustodyReleasePhase, FoldMeta, Map, entries};
use crate::store::StoreWriterState;

mod dependent;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Forward {
    custody: NativeCheckpointCustody,
    destination: Option<Basis>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    dependents: Map<CustodyGroupId, dependent::Dependent>,
}

impl FoldMeta {
    pub fn inherited_custody(&self) -> Option<&NativeCheckpointCustody> {
        self.inherited_custody.as_ref()
    }

    pub fn require_local_custody(&self) -> Result<()> {
        if self.inherited_custody.is_some() {
            return Err(Anomaly::unsupported(
                "rtdb/inherited-custody",
                "Inherited custody requires its original transfer and response authority",
            ));
        }
        Ok(())
    }

    /// The group commitments a native transfer of this database at its head binds. Every protected row names its group
    /// in a cell, so the census is over the groups' placements rather than over the rows.
    pub fn native_checkpoint_groups(&self) -> Result<Vec<(CustodyGroupId, [u8; 32])>> {
        self.require_local_custody()?;
        if self.custody.is_empty() || self.custody.len() > 512 {
            return Err(inventory_unavailable());
        }
        let mut groups = Vec::with_capacity(self.custody.len());
        for (&group, record) in &self.custody {
            if record.original.is_none() || record.revoked.is_some()
                || record.occurrences().any(|occurrence| occurrence.receipt_key.is_empty())
            {
                return Err(inventory_unavailable());
            }
            groups.push((group, self.native_group_commitment(group)?));
        }
        Ok(groups)
    }

    pub fn native_checkpoint_receipts(&self) -> impl Iterator<Item = (&[u8], Basis)> {
        self.custody.values().flat_map(|group| group.occurrences())
            .map(|occurrence| (occurrence.receipt_key.as_slice(), occurrence.written))
    }

    /// Identifies owned relations and carrier encodings that need their Original custody authority.
    pub fn has_unowned_checkpoint_carrier(table: &TableRef, cells: &StructFields<Value>) -> bool {
        TableRef::owned_schema(&table.schema) || cells.iter().any(|(column, value)| unowned_carrier(column, value))
    }

    /// The destination's metadata for a native transfer of this database at its head, rebased into the target
    /// database id with custody inherited from the source.
    pub fn restore_native_checkpoint(&self, custody: &NativeCheckpointCustody) -> Result<Self> {
        require_binding_shape(custody)?;
        let reservation = custody.reservation;
        if self.head.basis != reservation.source.basis
            || !self.custody_transfers.is_empty()
            || self.native_checkpoint_groups()? != custody.groups
        {
            return Err(transfer_conflict());
        }
        let database_id = reservation.target.database_id;
        let rebase = |basis: Basis| Basis::new(database_id, basis.position());
        let mut next = self.clone();
        next.store_writer_fences = self.store_writer_fences.values().next_back().map_or_else(Map::new, |fence| {
            Map::unit(self.head.basis.position(), StoreWriterState { writer: None, claim: None, handoff: None, ..*fence })
        });
        next.head.basis = rebase(self.head.basis);
        next.changed_catalog = self.changed_catalog.map(rebase);
        next.scoped_holds = Map::new();
        next.definitions = self.definitions.iter().map(|(table, history)| {
            let mut history = Arc::clone(history);
            for defined in Arc::make_mut(&mut history) {
                defined.basis = rebase(defined.basis);
                for since in defined.carried.index_since.values_mut() { *since = rebase(*since); }
            }
            (table.clone(), history)
        }).collect();
        next.inherited_custody = Some(custody.clone());
        Ok(next)
    }

    fn native_group_commitment(&self, group: CustodyGroupId) -> Result<[u8; 32]> {
        let record = self.live_custody(group)?;
        let inventory = record
            .inventory(group, self.head.basis)
            .ok_or_else(inventory_unavailable)?;
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v1/native-checkpoint-group\0");
        hash.update(inventory.sha256);
        for (attempt, release) in &record.releases {
            let registration = release.registration;
            hash.update(attempt);
            hash.update(registration.authority.installation);
            hash.update(registration.authority.registry);
            hash.update(registration.authority.original_writer);
            hash.update(registration.carrier_receipt_sha256);
            hash.update(registration.expires_at.0.to_be_bytes());
            match release.phase {
                CustodyReleasePhase::Private => hash.update([0]),
                CustodyReleasePhase::Promoted => hash.update([1]),
                CustodyReleasePhase::Cancelled => hash.update([2]),
                CustodyReleasePhase::Disposed { evidence_sha256 } => {
                    hash.update([3]);
                    hash.update(evidence_sha256);
                }
            }
        }
        Ok(hash.finalize().into())
    }

    pub fn native_checkpoint_forward(
        &self,
        reservation: ManagedCheckpointReservation,
    ) -> Result<Option<(&NativeCheckpointCustody, Option<Basis>)>> {
        let Some(forward) = self.custody_transfers.get(&reservation.target.database_id) else {
            return Ok(None);
        };
        if forward.custody.reservation != reservation {
            return Err(transfer_conflict());
        }
        Ok(Some((&forward.custody, forward.destination)))
    }

    pub fn native_checkpoint_pin_used(&self, pin: [u8; 16]) -> bool {
        self.custody_transfers
            .values()
            .any(|forward| forward.custody.reservation.source.pin == pin)
    }

    pub fn check_native_custody_transfer(
        &self,
        custody: &NativeCheckpointCustody,
        destination: Option<Basis>,
    ) -> Result<()> {
        self.require_local_custody()?;
        require_binding_shape(custody)?;
        let reservation = custody.reservation;
        if reservation.source.basis.database_id() != self.head.basis.database_id() {
            return Err(transfer_conflict());
        }
        let prior = self.native_checkpoint_forward(reservation)?;
        match (destination, prior) {
            (None, None)
                if custody.enrolled_at == self.head.basis
                    && !self.native_checkpoint_pin_used(reservation.source.pin) =>
            {
                for &(group, expected) in &custody.groups {
                    if self.native_group_commitment(group)? != expected {
                        return Err(transfer_conflict());
                    }
                }
                Ok(())
            }
            (Some(destination), Some((prior, None)))
                if prior == custody
                    && destination
                        == Basis::new(
                            reservation.target.database_id,
                            reservation.source.basis.position(),
                        ) =>
            {
                Ok(())
            }
            _ => Err(transfer_conflict()),
        }
    }

    pub(super) fn apply_native_custody_transfer(
        &mut self,
        custody: NativeCheckpointCustody,
        destination: Option<Basis>,
    ) -> Result<()> {
        self.check_native_custody_transfer(&custody, destination)?;
        self.custody_transfers.insert(
            custody.reservation.target.database_id,
            Forward {
                custody,
                destination,
                dependents: Map::new(),
            },
        );
        Ok(())
    }

    pub fn custody_inventory_at(
        &self,
        group: CustodyGroupId,
        at: Basis,
    ) -> Option<CustodyInventory> {
        if self.inherited_custody.is_some() {
            return None;
        }
        let mut inventory = self.custody.get(&group)?.inventory(group, at)?;
        let forwards = self.custody_transfers.values().filter(|forward| {
            forward.custody.enrolled_at <= at && contains(&forward.custody, group)
        });
        let mut hash = None::<Sha256>;
        for forward in forwards {
            let reservation = forward.custody.reservation;
            let hash = hash.get_or_insert_with(|| {
                let mut hash = Sha256::new();
                hash.update(b"rtdb/v1/native-checkpoint-fanout\0");
                hash.update(inventory.sha256);
                hash
            });
            hash.update(reservation.source.basis.to_bytes());
            hash.update(reservation.source.pin);
            hash.update(reservation.source.manifest_sha256);
            hash.update(reservation.target.database_id);
            hash.update(reservation.target.request);
            hash.update(reservation.reserved_at.to_bytes());
            hash.update(forward.custody.enrolled_at.to_bytes());
        }
        if let Some(hash) = hash {
            inventory.sha256 = hash.finalize().into();
        }
        Some(inventory)
    }

    pub(super) fn native_custody_dependents_drained(&self, group: CustodyGroupId) -> bool {
        self.custody_transfers
            .values()
            .filter(|forward| contains(&forward.custody, group))
            .all(|forward| forward.destination.is_some()
                && forward.dependents.get(&group).is_some_and(|dependent| dependent.disposition.is_some()))
    }

    pub fn check_native_export_read(
        &self,
        custody: &NativeCheckpointCustody,
        destination: Basis,
        group: CustodyGroupId,
        occurrence: [u8; 32],
    ) -> Result<()> {
        if !contains(custody, group)
            || self.native_checkpoint_forward(custody.reservation)?
                != Some((custody, Some(destination)))
            || self
                .live_custody(group)?
                .occurrence(group, occurrence)
                .is_none()
        {
            return Err(transfer_conflict());
        }
        for &(group, _) in &custody.groups {
            self.live_custody(group)?;
        }
        Ok(())
    }
}

fn require_binding_shape(custody: &NativeCheckpointCustody) -> Result<()> {
    let reservation = custody.reservation;
    if reservation.target.database_id == reservation.source.basis.database_id()
        || reservation.target.database_id == [0; 16]
        || reservation.source.pin == [0; 16]
        || reservation.source.until.is_some()
        || reservation.target.request == [0; 32]
        || reservation.source.manifest_sha256 == [0; 32]
        || reservation.reserved_at.database_id() == [0; 16]
        || reservation.reserved_at.position() == 0
        || custody.enrolled_at.database_id() != reservation.source.basis.database_id()
        || custody.enrolled_at <= reservation.source.basis
        || custody.groups.is_empty()
        || custody.groups.len() > 512
        || custody.groups.windows(2).any(|pair| pair[0].0 >= pair[1].0)
    {
        return Err(transfer_conflict());
    }
    Ok(())
}

fn contains(custody: &NativeCheckpointCustody, group: CustodyGroupId) -> bool {
    custody
        .groups
        .binary_search_by_key(&group, |(group, _)| *group)
        .is_ok()
}

fn unowned_carrier(column: &str, value: &Value) -> bool {
    matches!(
        column,
        "sealed_payload" | "sealed_world_projection" | "sealed_root_projection"
    ) || match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => [
            b"BJWC1".as_slice(),
            b"BJWP1",
            b"BJRL1",
            b"RTAS\x02",
            b"RTDBE\x01",
        ]
        .iter()
        .any(|prefix| bytes.starts_with(prefix)),
        Value::Struct(fields) => fields
            .iter()
            .any(|(column, value)| unowned_carrier(column, value)),
        Value::Set(values) => values.iter().any(|value| unowned_carrier("", value)),
        Value::Map { entries, .. } => entries
            .iter()
            .any(|(key, value)| unowned_carrier("", key) || unowned_carrier("", value)),
        Value::List(values) | Value::FixedSizeList(values) => values
            .view()
            .iter()
            .any(|value| unowned_carrier("", value.as_ref())),
        _ => false,
    }
}

fn transfer_conflict() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/native-checkpoint-binding",
        "The native transfer differs from its original and reciprocal checkpoint binding",
    )
}

fn inventory_unavailable() -> Anomaly {
    Anomaly::unsupported(
        "rtdb/native-checkpoint-inventory",
        "The retained checkpoint requires complete native carrier and group evidence",
    )
}
