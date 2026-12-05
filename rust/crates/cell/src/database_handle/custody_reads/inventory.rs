use rtdb_keys::plaintext_delivery::erased_under_view;
use rtdb_fold_persisted::meta::FoldMetaView;
use std::collections::BTreeSet;

use rtdb_fold_persisted::meta::CustodyOccurrence;
use rtdb_format::data::StoredOperation;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, time::Interval, position::WireBasis as Basis},
    rtdb_store::writer::StoreWriterClaim,
};
use rtdb_fold_persisted::custody_release::{CustodyCarrierAuthority, CustodyGroupId, CustodyReleasePhase, CustodyReleaseRegistration, CustodyResponsePart};

use crate::{custody_retirement::release_unavailable, database_handle::{read_capture::CapturedHead, read_files::DatabaseFiles}};

impl CapturedHead {
    pub fn custody_occurrence<'a>(
        &'a self, files: &'a DatabaseFiles, basis: Basis, group: CustodyGroupId, commitment: [u8; 32],
    ) -> Result<([u8; 32], HeldOccurrence<'a>)> {
        let head = self.fold();
        let (original, occurrence) = head.meta.custody_read_occurrence(basis, group, commitment)?;
        Ok((original, HeldOccurrence { head: self, files, group, occurrence }))
    }

    pub fn require_live_custody_group(&self, group: CustodyGroupId) -> Result<()> {
        if self.fold().meta.custody_group_live(group)? { Ok(()) } else { Err(erased_under_view()) }
    }

    pub fn check_custody_release_input(&self, registration: CustodyReleaseRegistration) -> Result<()> {
        self.fold().meta.check_custody_release_input(registration)
    }

    pub fn custody_release_phase(&self, registration: CustodyReleaseRegistration) -> Result<Option<CustodyReleasePhase>> {
        self.fold().meta.custody_release_phase(registration)
    }

    pub fn check_custody_carrier_receipt(&self, registration: CustodyReleaseRegistration, basis: Basis, key: &[u8]) -> Result<()> {
        self.fold().meta.check_custody_carrier_receipt(registration, basis, key)
    }

    pub fn custody_releases_drained(&self, group: CustodyGroupId, revoked_at: Basis, inventory_sha256: [u8; 32]) -> Result<bool> {
        let meta = &self.fold().meta;
        let inventory = meta.custody_inventory(group).ok_or_else(release_unavailable)?;
        if inventory.revoked_at != Some(revoked_at) || inventory.sha256 != inventory_sha256 {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb/custody-inventory-changed",
                "Drain requires the exact ordered revocation inventory",
            ));
        }
        Ok(meta.custody_releases_drained(group))
    }

    pub fn promoted_registrations(
        &self, authority: CustodyCarrierAuthority, part: CustodyResponsePart, contributors: &BTreeSet<(CustodyGroupId, [u8; 32])>,
    ) -> Result<Vec<CustodyReleaseRegistration>> {
        self.fold().meta.promoted_custody_registrations(authority, part, contributors)
    }

    pub fn store_writer_claim_at(&self, position: u64) -> Option<StoreWriterClaim> {
        self.fold().meta.writer_claim_at(position)
    }
}

/// The selected occurrence in a captured custody inventory.
pub struct HeldOccurrence<'a> {
    head: &'a CapturedHead,
    files: &'a DatabaseFiles,
    group: CustodyGroupId,
    occurrence: &'a CustodyOccurrence,
}

impl HeldOccurrence<'_> {
    pub fn written(&self) -> Basis { self.occurrence.written }
    pub fn receipt_key(&self) -> &[u8] { &self.occurrence.receipt_key }
    pub fn valid(&self) -> Interval { self.occurrence.target.valid }
    pub fn commitment(&self) -> [u8; 32] { self.occurrence.commitment(self.group) }
    pub fn carrier_sha256(&self) -> [u8; 32] { self.occurrence.carrier_sha256 }
    pub fn ordinal(&self) -> u64 { self.occurrence.ordinal }
    pub fn placement_id(&self) -> [u8; 16] { self.occurrence.placement_id }
    pub fn reservation(&self) -> Option<[u8; 32]> { self.occurrence.reservation }
    pub fn link_sha256(&self) -> Option<[u8; 32]> { self.occurrence.link_sha256 }

    pub async fn target_row(&self) -> Result<(TableRef, EntityId)> {
        custody_target_row(self.head, self.files, self.group, self.occurrence).await
    }
}

/// The bytes reading one protected row's history may take.
const TARGET_READ_BYTES: u64 = 1 << 20;

/// The table and id of the protected row `occurrence` placed in `group`. Fold metadata names the row only by its
/// table's oid and keyed iid, so the table's name comes from the catalog's sealed schema and the id from the row.
async fn custody_target_row(
    head: &CapturedHead, storage: &DatabaseFiles, group: CustodyGroupId, occurrence: &CustodyOccurrence,
) -> Result<(TableRef, EntityId)> {
    let unavailable = || Anomaly::new(AnomalyCategory::NotFound, "rtdb/custody-target", "The placed protected row is unavailable");
    let table = head.fold().snapshot.table_catalog().table_of(occurrence.target.table).cloned().ok_or_else(unavailable)?;
    let iid = occurrence.target.iid;
    let reads = storage.point_histories(head, head.cut(), [(table.clone(), iid)], TARGET_READ_BYTES).await?;
    let id = reads.point(&table, iid)?.iter()
        .find(|row| occurrence.matches_row(group, row))
        .and_then(|row| match &row.operation {
            StoredOperation::Put(cells) => cells.get("_id")?.entity_id().ok(),
            _ => None,
        })
        .ok_or_else(unavailable)?;
    Ok((table, id))
}
