//! Cell-owned enrollment directory and conditional lineage register for tenure fences.

pub mod census;
pub mod rebuild;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod set_aside;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fences_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

use std::{collections::BTreeSet, num::NonZeroU64};

use rtdb_blob::ListContinuation;
use rtdb_store::{removable_family, register::{
    Attempts, CasOutcome, Cell, Exchanged, Register, RegisterKey, RegisterStore, RemovableRegister, Ruling, Tag, Tagged,
}};
use rtdb_typed::fence::{FenceIssuer, FenceLineage, FenceNamespace, FenceRegister, LineageStamp};
use rtdb_lineage::lineage;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{
    coord::DatabaseId,
    error::{Anomaly, FaultKind, IncorrectKind, Kind, OutcomeEffect, Result},
    ordered_hex::hex_bytes,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use self::{mark_step::{Proposed, Swap, swapping, usable}, step::{Asked, Failure, Told}};
use crate::{records::ControlFamily, settlement::{InstallStep, Installation, install_step}};

pub struct HostedFenceRegisters(RegisterStore);

impl HostedFenceRegisters {
    pub fn new(store: RegisterStore) -> Self {
        Self(store)
    }
}

#[async_trait::async_trait]
impl rtdb_writer::FenceRegisters for HostedFenceRegisters {
    async fn enroll(
        &self, cell: &Cell, namespace: FenceNamespace, ledger: DatabaseId, database: DatabaseId,
    ) -> Result<()> {
        FenceEnrollments::new(self.0.clone(), cell.clone())
            .enroll(namespace, FenceEnrollment { ledger, database }).await.map_err(before_own_write)
    }

    async fn current_lineage(&self, cell: &Cell, namespace: FenceNamespace) -> Result<LineageStamp> {
        FenceLineages::new(self.0.clone(), cell.clone()).current(namespace).await
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FenceEnrollment {
    pub ledger: DatabaseId,
    pub database: DatabaseId,
}

#[derive(Debug, Eq, PartialEq)]
pub struct FenceEnrollmentStatus {
    pub enrollment: FenceEnrollment,
    pub name: Option<String>,
    pub disposed: bool,
}

impl FenceEnrollment {
    fn parse(suffix: &str) -> Option<Self> {
        let (ledger, database) = suffix.split_once('/')?;
        Some(Self { ledger: parse_database(ledger)?, database: parse_database(database)? })
    }
}

const ENROLLMENTS_BY_DATABASE: &str = "by-database";
const DISPOSAL_INDEX_CUTOVER: &str = "enrollment-disposal-index";
const ENROLLMENT_PAGE_SIZE: usize = 128;
/// How often a creation without an answer goes out.
const ENSURE_ATTEMPTS: usize = 3;

fn parse_namespace(text: &str) -> Option<FenceNamespace> {
    if !fences_step::namespace_hex_len_valid(text.len()) {
        return None;
    }
    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        let start = 2 * index;
        *byte = u8::from_str_radix(text.get(start..start + 2)?, 16).ok()?;
    }
    fences_step::namespace_hex_roundtrip_matches(hex_bytes(&bytes) == text).then_some(FenceNamespace(bytes))
}

/// A passive directory over the cell's conditional register store.
#[derive(Clone)]
pub struct FenceEnrollments {
    store: RemovableRegister<HeldEnrollment>,
    disposal_index: RemovableRegister<()>,
    cutover: Register<EnrollmentCutover>,
    rebuilds: Register<rebuild::RebuildStatus>,
    cell: Cell,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum HeldEnrollment {
    Entry { write_id: Uuid, rebuild: Option<Uuid> },
    Legacy(()),
}

#[derive(Serialize, Deserialize)]
enum EnrollmentCutover {
    /// An earlier lexical checkpoint restarts at the beginning of the native inventory.
    #[serde(rename = "IndexedThrough")]
    RestartBackfill(String),
    Scanning(ListContinuation),
    Complete,
}

impl FenceEnrollments {
    pub fn new(store: RegisterStore, cell: Cell) -> Self {
        let family = removable_family!(ControlFamily::FenceEnrollment.declaration());
        Self {
            store: RemovableRegister::new(store.clone(), family),
            disposal_index: RemovableRegister::new(store.clone(), family),
            cutover: Register::new(store.clone(), ControlFamily::FenceRebuild.declaration()),
            rebuilds: Register::new(store, ControlFamily::FenceRebuild.declaration()),
            cell,
        }
    }

    pub async fn enroll(&self, namespace: FenceNamespace, enrollment: FenceEnrollment) -> Result<()> {
        self.create(namespace, enrollment, None).await
    }

    /// An ordinary enrollment writes its disposal entry, then reads the lineage's rebuild admission, and is refused
    /// while a rebuild drains that lineage.
    /// The rebuild writes its drain admission before its census reads the disposal index, so over one linearizable
    /// register store either this read observes the drain and the enrollment never takes effect, or the census
    /// observes this disposal entry: no member can join after the freeze and be missed.
    /// A rebuild's own directory restoration enrolls under that rebuild and skips the check.
    async fn create(&self, namespace: FenceNamespace, enrollment: FenceEnrollment, rebuild: Option<Uuid>) -> Result<()> {
        self.index(namespace, enrollment).await?;
        let key = self.enrollment_key(namespace, enrollment)?;
        let value = HeldEnrollment::Entry { write_id: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()), rebuild };
        ensure(&self.store, &key, &value).await.map_err(after_write)?;
        if rebuild.is_none() {
            self.require_unfrozen(namespace).await.map_err(after_write)?;
        }
        Ok(())
    }

    async fn require_unfrozen(&self, namespace: FenceNamespace) -> Result<()> {
        let admission = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let held = self.rebuilds.read(&admission).await.map_err(read_error)?;
        if usable(held.map(|held| held.value.mark())) { Ok(()) } else { Err(registers_unavailable()) }
    }

    /// Every enrollment attempt of `namespace` the database-keyed disposal index still holds, in database order.
    /// A namespace rebuild clears namespace entries but keeps these until terminal disposal, so this is the census's
    /// complete record of the members enrolled before the freeze.
    pub async fn indexed_enrollments(&self, namespace: FenceNamespace) -> Result<Vec<FenceEnrollment>> {
        self.complete_disposal_index().await?;
        let wanted = hex_bytes(&namespace.0);
        let prefix = self.disposal_index.prefix(self.cell.as_str(), &[ENROLLMENTS_BY_DATABASE])?;
        let mut walk = rtdb_blob::ListingWalk::begin();
        let mut found = Vec::new();
        while let Some(after) = walk.asks() {
            let (page, next) = self.disposal_index.scan_page(&prefix, after, ENROLLMENT_PAGE_SIZE).await.map_err(read_error)?;
            walk.advance(next, None).map_err(|_| registers_unavailable())?;
            for key in page {
                let mut parts = key.as_str().strip_prefix(prefix.as_str()).ok_or_else(invalid_record)?.split('/');
                let (Some(database), Some(entry_namespace), Some(ledger), None) = (parts.next(), parts.next(), parts.next(), parts.next())
                else { return Err(invalid_record()) };
                parse_namespace(entry_namespace).ok_or_else(invalid_record)?;
                if entry_namespace != wanted { continue; }
                let database = parse_database(database).ok_or_else(invalid_record)?;
                let ledger = parse_database(ledger).ok_or_else(invalid_record)?;
                found.push(FenceEnrollment { ledger, database });
            }
        }
        found.sort_by_key(|enrollment| (enrollment.database, enrollment.ledger));
        Ok(found)
    }

    pub async fn enroll_birth(&self, database: DatabaseId, floors: &FenceRegister) -> Result<()> {
        for (namespace, ledger, _) in floors.ledgers() {
            self.enroll(namespace, FenceEnrollment { ledger, database }).await.map_err(before_own_write)?;
        }
        Ok(())
    }

    async fn preceding_directory_entries(
        &self, namespace: FenceNamespace, rebuild: Uuid,
    ) -> Result<Vec<Tag>> {
        let prefix = self.store.prefix(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let mut walk = rtdb_blob::ListingWalk::begin();
        let mut preceding = Vec::new();
        while let Some(after) = walk.asks() {
            let (page, next) = self.store.scan_page(&prefix, after, 128).await?;
            walk.advance(next, None).map_err(|_| registers_unavailable())?;
            for key in page {
                if let Some(held) = self.store.read(&key).await? {
                    let is_active = matches!(held.value, HeldEnrollment::Entry { rebuild: Some(active), .. } if active == rebuild);
                    if fences_step::preceding_entry_removable(is_active) {
                        preceding.push(held.tag);
                    }
                }
            }
        }
        Ok(preceding)
    }

    async fn clear_preceding_directory(&self, preceding: Vec<Tag>) -> Result<()> {
        for tag in preceding {
            self.store.delete_tagged(&tag).await?;
        }
        Ok(())
    }

    pub async fn list(
        &self, namespace: FenceNamespace, after: Option<FenceEnrollment>, limit: usize,
    ) -> Result<Vec<FenceEnrollment>> {
        let namespace = hex_bytes(&namespace.0);
        let prefix = self.store.prefix(self.cell.as_str(), &[&namespace])?;
        let after = after.map(|after| self.store.key(
            self.cell.as_str(), &[&namespace, &after.ledger.hex(), &after.database.hex()],
        )).transpose()?;
        self.store.list_page(&prefix, after.as_ref().map(|key| key.as_str()), limit).await
            .map_err(read_error)?.as_slice().iter().map(|key| {
                key.strip_prefix(prefix.as_str()).and_then(FenceEnrollment::parse).ok_or_else(invalid_record)
            }).collect()
    }

    fn enrollment_key(&self, namespace: FenceNamespace, enrollment: FenceEnrollment) -> Result<RegisterKey> {
        self.store.key(self.cell.as_str(), &[&hex_bytes(&namespace.0), &enrollment.ledger.hex(), &enrollment.database.hex()])
    }

    async fn index(&self, namespace: FenceNamespace, enrollment: FenceEnrollment) -> Result<()> {
        let key = self.disposal_index.key(self.cell.as_str(), &[
            ENROLLMENTS_BY_DATABASE, &enrollment.database.hex(), &hex_bytes(&namespace.0), &enrollment.ledger.hex(),
        ])?;
        ensure(&self.disposal_index, &key, &()).await
    }

    async fn backfill_disposal_page(&self, prefix: &rtdb_store::register::RegisterPrefix, page: Vec<RegisterKey>) -> Result<()> {
        for key in page {
            let (namespace, enrollment) = key.as_str().strip_prefix(prefix.as_str())
                .and_then(|suffix| suffix.split_once('/')).ok_or_else(invalid_record)?;
            if fences_step::disposal_entry_skipped(namespace == ENROLLMENTS_BY_DATABASE) { continue; }
            let namespace = parse_namespace(namespace).ok_or_else(invalid_record)?;
            let enrollment = FenceEnrollment::parse(enrollment).ok_or_else(invalid_record)?;
            self.index(namespace, enrollment).await?;
        }
        Ok(())
    }

    fn cutover_continuation<'a>(
        progress: &'a rtdb_store::register::Observed<EnrollmentCutover>, scanned: &mut BTreeSet<String>,
    ) -> Result<Option<Option<&'a ListContinuation>>> {
        let kind = match progress.value() {
            Some(EnrollmentCutover::Complete) => fences_step::CutoverKind::Complete,
            Some(EnrollmentCutover::Scanning(_)) => fences_step::CutoverKind::Scanning,
            Some(EnrollmentCutover::RestartBackfill(_)) | None => fences_step::CutoverKind::RestartOrNone,
        };
        let continuation = match (fences_step::disposal_cutover_action(kind), progress.value()) {
            (fences_step::CutoverAction::Done, _) => return Ok(None),
            (fences_step::CutoverAction::ResumeFromCursor, Some(EnrollmentCutover::Scanning(next))) => Some(next),
            _ => None,
        };
        // Another worker can win the checkpoint CAS. Track the inputs actually scanned here.
        if let Some(cursor) = continuation {
            if fences_step::disposal_cursor_cycle_detected(scanned.insert(cursor.as_str().to_owned())) {
                return Err(registers_unavailable());
            }
        }
        Ok(Some(continuation))
    }

    /// The first disposal after upgrade backfills the durable directory before collecting any enrollment.
    /// New enrollments publish the disposal key first, including entries inserted behind the cutover scan's cursor.
    async fn complete_disposal_index(&self) -> Result<()> {
        let cursor = self.cutover.key(self.cell.as_str(), &[DISPOSAL_INDEX_CUTOVER])?;
        let prefix = self.store.prefix(self.cell.as_str(), &[])?;
        let mut scanned = BTreeSet::new();
        loop {
            let progress = self.cutover.observe(&cursor).await.map_err(read_error)?;
            let Some(continuation) = Self::cutover_continuation(&progress, &mut scanned)? else { return Ok(()); };
            let (page, next) = self.store.scan_page(&prefix, continuation, ENROLLMENT_PAGE_SIZE).await.map_err(read_error)?;
            let seen = next.as_ref().is_some_and(|c| scanned.contains(c.as_str()));
            if fences_step::disposal_next_cursor_seen(next.is_some(), seen) {
                return Err(registers_unavailable());
            }
            self.backfill_disposal_page(&prefix, page).await?;
            let has_next = next.is_some();
            let next_state = match next {
                Some(next) => EnrollmentCutover::Scanning(next),
                None => EnrollmentCutover::Complete,
            };
            let advanced = self.cutover.replace_observed(&progress, &next_state).await.map_err(write_error)?;
            if fences_step::disposal_cutover_finished(has_next, matches!(advanced, CasOutcome::Applied(_))) {
                return Ok(());
            }
        }
    }

    /// The terminal head proves no writer can enroll the database again.
    pub async fn remove_disposed(&self, database: DatabaseId) -> Result<()> {
        self.complete_disposal_index().await?;
        let prefix = self.disposal_index.prefix(self.cell.as_str(), &[ENROLLMENTS_BY_DATABASE, &database.hex()])?;
        let mut walk = rtdb_blob::ListingWalk::begin();
        while let Some(after) = walk.asks() {
            let (page, next) = self.disposal_index.scan_page(&prefix, after, ENROLLMENT_PAGE_SIZE).await.map_err(read_error)?;
            walk.advance(next, None).map_err(|_| registers_unavailable())?;
            for key in page {
                let (namespace, ledger) = key.as_str().strip_prefix(prefix.as_str())
                    .and_then(|suffix| suffix.split_once('/')).ok_or_else(invalid_record)?;
                let namespace = parse_namespace(namespace).ok_or_else(invalid_record)?;
                let ledger = parse_database(ledger).ok_or_else(invalid_record)?;
                self.store.delete(&self.enrollment_key(namespace, FenceEnrollment { ledger, database })?).await.map_err(write_error)?;
                self.disposal_index.delete(&key).await.map_err(write_error)?;
            }
        }
        Ok(())
    }
}

pub fn require_move_cell(from: &str, to: &str, floors: &FenceRegister) -> Result<()> {
    if from != to && floors.ledgers().next().is_some() {
        return Err(Anomaly::from_code(crate::errors::FENCE_ENROLLED_CELL_MOVE,
            "A database with fence enrollments must stay in its cell"));
    }
    Ok(())
}

fn parse_database(text: &str) -> Option<DatabaseId> {
    let id = DatabaseId::from_uuid(Uuid::parse_str(text).ok()?);
    fences_step::database_hex_roundtrip_matches(id.hex() == text).then_some(id)
}

#[derive(Clone, Debug)]
pub struct FenceLineageProposal {
    pub next: FenceLineage,
    pub sealed_ids: BTreeSet<DatabaseId>,
    pub sealed_below: FenceLineage,
}

/// Force is selected by the authenticated operator route.
#[derive(Clone, Copy)]
pub enum FenceSwapAuthority<'a> {
    Installation(&'a UnitStore),
    Operator,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FenceLineageSwap {
    Swapped(LineageStamp),
    Current(FenceIssuer),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeldFenceLineage {
    store_epoch: u64,
    generation: NonZeroU64,
    lineage: FenceLineage,
    sealed_ids: BTreeSet<DatabaseId>,
    sealed_below: FenceLineage,
}

impl HeldFenceLineage {
    fn stamp(self) -> Result<LineageStamp> {
        LineageStamp::new(
            FenceIssuer { store_epoch: self.store_epoch, generation: self.generation, lineage: self.lineage },
            self.sealed_ids,
            self.sealed_below,
        ).ok_or_else(invalid_record)
    }
}

impl From<&LineageStamp> for HeldFenceLineage {
    fn from(stamp: &LineageStamp) -> Self {
        let issuer = stamp.issuer();
        Self {
            store_epoch: issuer.store_epoch,
            generation: issuer.generation,
            lineage: issuer.lineage,
            sealed_ids: stamp.sealed_ids().clone(),
            sealed_below: stamp.sealed_below(),
        }
    }
}

/// A passive register. Each admission returns the full register from a fresh conditional-store read.
#[derive(Clone)]
pub struct FenceLineages {
    store: Register<HeldFenceLineage>,
    cell: Cell,
    installs: Register<InstallationState>,
    rebuilds: Register<rebuild::RebuildStatus>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum InstallationState {
    Installing { first: FenceLineage },
    Installed,
}

impl FenceLineages {
    pub fn new(store: RegisterStore, cell: Cell) -> Self {
        Self {
            store: Register::new(store.clone(), ControlFamily::FenceLineage.declaration()),
            installs: Register::new(store.clone(), ControlFamily::FenceInstallation.declaration()),
            rebuilds: Register::new(store, ControlFamily::FenceRebuild.declaration()),
            cell,
        }
    }

    /// Puts the lineage that the ledgers gave over an older one, in one write, and answers the lineage that stands then.
    /// [`step::rebuilt`] judges the lineage that the write replaces, so an earlier epoch never ends over a later one.
    async fn publish_rebuilt(&self, namespace: FenceNamespace, recovered: Option<&LineageStamp>) -> Result<LineageStamp> {
        let key = self.store.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let epoch = |stamp: &LineageStamp| stamp.issuer().store_epoch;
        let settled = change(&self.store, &key, Attempts::Unbounded, |held| {
            let standing = match held.map(|held| held.clone().stamp()).transpose() {
                Ok(standing) => standing,
                Err(error) => return Ruling::Refuse(error),
            };
            match (step::rebuilt(standing.as_ref().map(epoch), recovered.map(epoch)), recovered) {
                (Ruling::Write(()), Some(recovered)) => Ruling::Write(HeldFenceLineage::from(recovered)),
                (Ruling::Keep, _) => Ruling::Keep,
                (Ruling::Write(()) | Ruling::Refuse(()), _) => Ruling::Refuse(registers_unavailable()),
            }
        }).await?;
        settled.ok_or_else(registers_unavailable)?.value.stamp()
    }

    pub async fn current(&self, namespace: FenceNamespace) -> Result<LineageStamp> {
        let installed = self.require_installed_or_unseen(namespace).await?;
        let held = self.require_available(namespace).await?;
        let key = self.store.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let lineage = self.store.read(&key).await.map_err(read_error)?
            .ok_or_else(registers_unavailable)?;
        let avail_eq = self.require_available(namespace).await? == held;
        let install_eq = self.require_installed_or_unseen(namespace).await? == installed;
        if !fences_step::current_read_consistent(avail_eq, install_eq) {
            return Err(registers_unavailable());
        }
        lineage.value.stamp()
    }

    fn installation_key(&self, namespace: FenceNamespace) -> Result<RegisterKey> {
        self.installs.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])
    }

    async fn require_installed_or_unseen(&self, namespace: FenceNamespace) -> Result<Option<Tag>> {
        let key = self.installation_key(namespace)?;
        let observed = self.installs.read(&key).await.map_err(read_error)?;
        let kind = match &observed {
            Some(Tagged { value: InstallationState::Installed, .. }) => fences_step::InstallRecordKind::Installed,
            None => fences_step::InstallRecordKind::Missing,
            Some(Tagged { value: InstallationState::Installing { .. }, .. }) => fences_step::InstallRecordKind::Installing,
        };
        if !fences_step::install_record_admitted(kind) {
            return Err(registers_unavailable());
        }
        Ok(observed.map(|tagged| tagged.tag))
    }

    /// Records the installation of a rebuilt lineage, over an installation left pending or none. An installer that read
    /// the identity before the rebuild finds this record and answers the rebuilt lineage.
    async fn settle_installation(&self, namespace: FenceNamespace) -> Result<()> {
        let admission = self.installation_key(namespace)?;
        change(&self.installs, &admission, Attempts::Unbounded, |held| match held {
            Some(InstallationState::Installed) => Ruling::Keep,
            Some(InstallationState::Installing { .. }) | None => Ruling::Write(InstallationState::Installed),
        }).await?;
        Ok(())
    }

    /// Registers the first lineage during installation of a fresh identity.
    ///
    /// A lineage already in the register completes any pending installation, also one of another first lineage: a rebuild
    /// can publish between the availability read below and the installation record. Without a lineage, the next installer
    /// takes the pending installation over, whichever ledger asks. No reader ever saw the lineage that the first
    /// installer proposed, and its ledger may never ask again. If that installer still runs, one of the two creates the
    /// lineage, and both answer it. [`install_step`] decides each write, and every write is judged again by the next read.
    /// `wrote` tells the caller that a write went out, also where this fails.
    async fn install(&self, namespace: FenceNamespace, first: FenceLineage, wrote: &mut bool) -> Result<LineageStamp> {
        self.require_available(namespace).await?;
        let admission = self.installation_key(namespace)?;
        let key = self.store.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        loop {
            let read = self.installs.observe(&admission).await.map_err(read_error)?;
            let held = match read.value() {
                None => Installation::Unrecorded,
                Some(InstallationState::Installed) => Installation::Installed,
                Some(InstallationState::Installing { first: held }) => Installation::Pending { own: *held == first },
            };
            let registered = !matches!(held, Installation::Installed)
                && self.store.read(&key).await.map_err(read_error)?.is_some();
            match install_step(held, registered) {
                InstallStep::Answer => return self.current(namespace).await,
                InstallStep::Settle => { self.settle_installation(namespace).await?; *wrote = true; }
                InstallStep::Propose => { self.installs.replace_observed(&read, &InstallationState::Installing { first }).await.map_err(write_error)?; *wrote = true; }
                InstallStep::Create => { self.create_first(&key, first).await?; *wrote = true; }
            }
        }
    }

    /// Creates the first lineage of an identity. Another installer's, or a rebuild's, stands if this one lost.
    async fn create_first(&self, key: &RegisterKey, first: FenceLineage) -> Result<()> {
        let initial = LineageStamp::new(
            FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage: first },
            BTreeSet::new(),
            FenceLineage::first(first.ledger),
        ).ok_or_else(invalid_proposal)?;
        change(&self.store, key, Attempts::Unbounded, |held| match held {
            Some(_) => Ruling::Keep,
            None => Ruling::Write(HeldFenceLineage::from(&initial)),
        }).await?;
        Ok(())
    }

    /// Switches the lineage to the proposed one, where that one dominates the lineage that stands.
    ///
    /// An error that leaves the outcome open says that the switch may have happened. Repeating the same proposal is safe: it
    /// finds its own lineage, or answers the one that stands.
    pub async fn swap(
        &self, namespace: FenceNamespace, proposal: &FenceLineageProposal, authority: FenceSwapAuthority<'_>,
    ) -> Result<FenceLineageSwap> {
        let mut wrote = false;
        let swapped = self.swap_once(namespace, proposal, authority, &mut wrote).await;
        swapped.map_err(|error| if wrote { after_write(error) } else { error })
    }

    async fn maybe_install_first(
        &self, namespace: FenceNamespace, proposal: &FenceLineageProposal, authority: FenceSwapAuthority<'_>, wrote: &mut bool,
    ) -> Result<()> {
        if fences_step::swap_needs_initial_install(
            matches!(authority, FenceSwapAuthority::Installation(_)),
            proposal.next == FenceLineage::first(proposal.next.ledger),
            proposal.sealed_ids.is_empty(),
            proposal.sealed_below == proposal.next,
        ) {
            self.install(namespace, proposal.next, wrote).await?;
        }
        Ok(())
    }

    async fn swap_once(
        &self, namespace: FenceNamespace, proposal: &FenceLineageProposal, authority: FenceSwapAuthority<'_>, wrote: &mut bool,
    ) -> Result<FenceLineageSwap> {
        self.maybe_install_first(namespace, proposal, authority, wrote).await?;
        let key = self.store.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        loop {
            let current = self.current(namespace).await?;
            let issuer = current.issuer();
            let proposed = if proposal.next == issuer.lineage {
                Proposed::Same
            } else if current.sealed_ids().contains(&proposal.next.ledger) {
                Proposed::SealedLedger
            } else if proposal.next.ledger == issuer.lineage.ledger {
                Proposed::SameLedger { later: proposal.next > issuer.lineage }
            } else {
                Proposed::OtherLedger
            };
            let dominant = match (swapping(proposed, matches!(authority, FenceSwapAuthority::Operator)), &authority) {
                (Swap::Done, _) => return Ok(FenceLineageSwap::Swapped(current)),
                (Swap::Switch, _) => true,
                (Swap::IfDescendant, FenceSwapAuthority::Installation(units)) =>
                    descends_from(units, proposal.next.ledger, issuer.lineage.ledger).await?,
                (Swap::Refused, _) | (Swap::IfDescendant, FenceSwapAuthority::Operator) => false,
            };
            if !dominant {
                return Ok(FenceLineageSwap::Current(issuer));
            }
            let next = successor(&current, proposal)?;
            // The proposal was judged over `current`. A lineage that moved since is judged again from the start.
            let switched = self.store.exchange(&key, Attempts::UpTo(1), |held| match held.map(|held| held.clone().stamp()) {
                Some(Ok(standing)) if standing == current => Ruling::Write(HeldFenceLineage::from(&next)),
                Some(_) | None => Ruling::Refuse(()),
            }).await.map_err(read_error)?;
            match switched {
                Exchanged::Written(_) => return Ok(FenceLineageSwap::Swapped(next)),
                Exchanged::Refused(()) | Exchanged::Contended | Exchanged::Kept(_) => {}
                Exchanged::Unsettled => return Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN,
                    "The switch of the fence lineage has no answer, so it may have happened. Repeating the same proposal is safe: \
                     it answers the lineage that stands")),
            }
        }
    }
}

fn successor(current: &LineageStamp, proposal: &FenceLineageProposal) -> Result<LineageStamp> {
    let previous = current.issuer().lineage;
    let mut sealed_ids = current.sealed_ids().clone();
    sealed_ids.extend(&proposal.sealed_ids);
    let sealed_below = match fences_step::successor_sealed_below_action(
        previous.ledger == proposal.next.ledger,
        proposal.sealed_below.ledger == previous.ledger,
    ) {
        fences_step::SealedBelowAction::Invalid => return Err(invalid_proposal()),
        fences_step::SealedBelowAction::MaxCurrentAndProposal => current.sealed_below().max(proposal.sealed_below),
        fences_step::SealedBelowAction::InsertPrevAndUseProposal => {
            sealed_ids.insert(previous.ledger);
            proposal.sealed_below
        }
    };
    let generation = current.issuer().generation.get().checked_add(1)
        .and_then(NonZeroU64::new).ok_or_else(|| {
            Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "Fence lineage generation exhausted")
        })?;
    LineageStamp::new(
        FenceIssuer { generation, lineage: proposal.next, ..current.issuer() }, sealed_ids, sealed_below,
    ).ok_or_else(invalid_proposal)
}

async fn descends_from(units: &UnitStore, child: DatabaseId, ancestor: DatabaseId) -> Result<bool> {
    let mut ancestry = lineage::Ancestry::of(units, child.uuid());
    while let Some(inherited) = ancestry.parent().await? {
        if inherited.birth.database == ancestor.uuid() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn invalid_proposal() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid fence lineage proposal")
}

pub fn invalid_record() -> Anomaly {
    Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "Invalid cell fence register")
}

pub fn registers_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE, "The cell fence registers are unavailable")
}

/// The error of a read, or of an exchange, which fails only where it wrote nothing.
fn read_error(error: Anomaly) -> Anomaly { tell(error, Asked::Read, false) }

/// The error of a single write or removal.
fn write_error(error: Anomaly) -> Anomaly { tell(error, Asked::Write, false) }

/// The error of a call that wrote before, or may have. It never says that nothing was applied.
pub fn after_write(error: Anomaly) -> Anomaly { tell(error, Asked::Write, true) }

fn tell(error: Anomaly, asked: Asked, wrote: bool) -> Anomaly {
    let failure = if error.effect() == OutcomeEffect::MayHaveApplied {
        Failure::Unanswered
    } else if matches!(error.kind, Kind::Unavailable(_) | Kind::Busy(_)) {
        Failure::Passing
    } else {
        Failure::Lasting
    };
    match step::told(asked, failure, wrote) {
        Told::AsItIs => error,
        Told::Unavailable => registers_unavailable(),
        Told::AfterWrite => error.with_prior_use_unknown(),
    }
}

/// The error of an enrollment to a caller that enrolls before it writes anything of its own. That write did not happen, and
/// will not. An enrollment that stands without it only lists a database for the next census and for its disposal.
fn before_own_write(error: Anomaly) -> Anomaly {
    if fences_step::before_own_write_maps_unavailable(error.effect() == OutcomeEffect::MayHaveApplied) {
        registers_unavailable()
    } else {
        error
    }
}

fn unanswered(key: &RegisterKey) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN,
        format!("The write to the fence register {key} has no answer, so it may have happened. Repeating the same call is safe"))
}

/// Changes the register by the rule of `step`, and answers what it holds then.
async fn change<T: Serialize + DeserializeOwned>(
    register: &Register<T>, key: &RegisterKey, attempts: Attempts, step: impl FnMut(Option<&T>) -> Ruling<T, Anomaly>,
) -> Result<Option<Tagged<T>>> {
    match register.exchange(key, attempts, step).await.map_err(read_error)? {
        Exchanged::Written(written) => Ok(Some(written)),
        Exchanged::Kept(held) => Ok(held),
        Exchanged::Refused(refusal) => Err(refusal),
        Exchanged::Contended => Err(registers_unavailable()),
        Exchanged::Unsettled => Err(unanswered(key)),
    }
}

fn ensure_outcome_kind<T>(exchanged: &Exchanged<T, ()>) -> fences_step::ExchangeKind {
    match exchanged {
        Exchanged::Written(_) | Exchanged::Kept(_) => fences_step::ExchangeKind::WrittenOrKept,
        Exchanged::Unsettled => fences_step::ExchangeKind::Unsettled,
        Exchanged::Refused(()) | Exchanged::Contended => fences_step::ExchangeKind::RefusedOrContended,
    }
}

fn ensure_error(key: &RegisterKey, wrote: bool) -> Anomaly {
    if wrote { unanswered(key) } else { registers_unavailable() }
}

/// Creates the register unless it stands. Whoever made it, it says the same, so a creation without an answer goes out again.
async fn ensure<T: Clone + Serialize + DeserializeOwned>(register: &Register<T>, key: &RegisterKey, value: &T) -> Result<()> {
    let mut wrote = false;
    for _ in 0..ENSURE_ATTEMPTS {
        match ensure_once(register, key, value, wrote).await? {
            fences_step::EnsureStep::Done => return Ok(()),
            fences_step::EnsureStep::RetryMarkedWrote => wrote = true,
            fences_step::EnsureStep::StopFail { wrote: w } => return Err(ensure_error(key, w)),
        }
    }
    Err(ensure_error(key, wrote))
}

async fn ensure_once<T: Clone + Serialize + DeserializeOwned>(
    register: &Register<T>, key: &RegisterKey, value: &T, wrote: bool,
) -> Result<fences_step::EnsureStep> {
    let ended = register.exchange(key, Attempts::Unbounded, |held| match held {
        Some(_) => Ruling::<T, ()>::Keep,
        None => Ruling::Write(value.clone()),
    }).await.map_err(|error| if wrote { after_write(error) } else { read_error(error) })?;
    Ok(fences_step::ensure_exchange_step(ensure_outcome_kind(&ended), wrote))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log::terminal_register::Registers;

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use crate::cyclic_inventory::cyclic_inventory;

    /// Loses a register whose family is declared without deletion, as a fault of the provider would.
    async fn lose(store: &RegisterStore, key: &str) {
        let key = rtdb_blob::key::ObjectKey::new(key).unwrap();
        let current = store.space().get_tagged(&key, &rtdb_blob::ReadContext::foreground()).await.unwrap().unwrap().1;
        assert!(store.space().delete_tagged(&key, &current).await.unwrap().is_deleted());
    }

    async fn indexed_cycle() -> (FenceEnrollments, Arc<AtomicUsize>) {
        let (store, requests) = cyclic_inventory();
        let enrollments = FenceEnrollments::new(store, Cell::new("cell"));
        let key = enrollments.cutover.key("cell", &[DISPOSAL_INDEX_CUTOVER]).unwrap();
        enrollments.cutover.create(&key, &EnrollmentCutover::Complete).await.unwrap();
        (enrollments, requests)
    }

    #[tokio::test]
    async fn incomplete_scan_preserves_the_last_advancing_checkpoint() {
        let (store, requests) = cyclic_inventory();
        let enrollments = FenceEnrollments::new(store, Cell::new("cell"));
        assert_eq!(enrollments.complete_disposal_index().await.unwrap_err().code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
        assert_eq!(requests.load(Ordering::SeqCst), 3);
        let key = enrollments.cutover.key("cell", &[DISPOSAL_INDEX_CUTOVER]).unwrap();
        let progress = enrollments.cutover.read(&key).await.unwrap().unwrap();
        assert!(matches!(progress.value, EnrollmentCutover::Scanning(cursor) if cursor.as_str() == "a"));
    }

    #[tokio::test]
    async fn incomplete_scan_cannot_certify_the_enrollment_census() {
        let (enrollments, requests) = indexed_cycle().await;
        assert_eq!(enrollments.indexed_enrollments(FenceNamespace([5; 32])).await.unwrap_err().code,
            rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn incomplete_scan_cannot_clear_the_preceding_directory() {
        let (enrollments, requests) = indexed_cycle().await;
        let result = enrollments.preceding_directory_entries(FenceNamespace([5; 32]), Uuid::from_u128(1)).await;
        assert_eq!(result.unwrap_err().code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn incomplete_scan_cannot_finish_disposal() {
        let (enrollments, requests) = indexed_cycle().await;
        assert_eq!(enrollments.remove_disposed(DatabaseId([2; 16])).await.unwrap_err().code,
            rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn fence_directory_pages_one_namespace_and_disposes_idempotently() {
        let registers = Registers::in_memory();
        let enrollments = FenceEnrollments::new(registers.objects().clone(), Cell::new("cell"));
        let namespace = FenceNamespace([5; 32]);
        let other_namespace = FenceNamespace([7; 32]);
        let first = FenceEnrollment { ledger: DatabaseId([1; 16]), database: DatabaseId([2; 16]) };
        let second = FenceEnrollment { ledger: DatabaseId([3; 16]), ..first };
        let kept = FenceEnrollment { database: DatabaseId([4; 16]), ..first };
        for (ns, entry) in [(namespace, first), (namespace, first), (namespace, second), (other_namespace, kept)] {
            enrollments.enroll(ns, entry).await.unwrap();
        }
        let mut inherited = FenceRegister::default();
        inherited.remember_ledger(namespace, first.ledger);
        let child = FenceEnrollment { database: DatabaseId([6; 16]), ..first };
        enrollments.enroll_birth(child.database, &inherited).await.unwrap();
        assert_eq!(enrollments.list(namespace, None, 1).await.unwrap(), vec![first]);
        assert_eq!(enrollments.list(namespace, Some(first), 2).await.unwrap(), vec![child, second]);
        for _ in 0..2 {
            enrollments.remove_disposed(first.database).await.unwrap();
        }
        assert_eq!(enrollments.list(namespace, None, 10).await.unwrap(), vec![child]);
        assert_eq!(enrollments.list(other_namespace, None, 10).await.unwrap(), vec![kept]);
    }

    #[tokio::test]
    async fn an_enrollment_is_refused_while_its_lineage_drains_and_the_index_keeps_every_earlier_attempt() {
        let registers = Registers::in_memory();
        let cell = Cell::new("cell");
        let enrollments = FenceEnrollments::new(registers.objects().clone(), cell.clone());
        let lineages = FenceLineages::new(registers.objects().clone(), cell);
        let (namespace, other_namespace) = (FenceNamespace([5; 32]), FenceNamespace([7; 32]));
        let ledger = DatabaseId([1; 16]);
        let before = FenceEnrollment { ledger, database: DatabaseId([2; 16]) };
        let during = FenceEnrollment { ledger, database: DatabaseId([3; 16]) };
        let elsewhere = FenceEnrollment { ledger, database: DatabaseId([4; 16]) };
        enrollments.enroll(namespace, before).await.unwrap();
        let rebuild::FenceRebuild::Draining(drain) = lineages.begin_rebuild(namespace, Uuid::from_u128(9)).await.unwrap()
        else { panic!("a first rebuild drains") };
        assert_eq!(enrollments.enroll(namespace, during).await.unwrap_err().code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
        enrollments.enroll(other_namespace, elsewhere).await.unwrap();
        assert_eq!(enrollments.indexed_enrollments(namespace).await.unwrap(), vec![before, during],
            "an attempt refused by the freeze stays visible to the census, which over-approximates and never misses");
        assert_eq!(enrollments.indexed_enrollments(other_namespace).await.unwrap(), vec![elsewhere]);
        drain.enroll(&enrollments, during).await.unwrap();
    }

    #[tokio::test]
    async fn disposal_backfills_old_entries_once_then_lists_only_its_database() {
        let cell = Cell::new("cell");
        let enrollments = FenceEnrollments::new(RegisterStore::in_memory(), cell.clone());
        let database = DatabaseId([2; 16]);
        let namespace = FenceNamespace([5; 32]);
        let other_namespace = FenceNamespace([7; 32]);
        let legacy = FenceEnrollment { ledger: DatabaseId([1; 16]), database };
        let other = FenceEnrollment { ledger: DatabaseId([3; 16]), database };
        let key = enrollments.enrollment_key(namespace, legacy).unwrap();
        enrollments.store.create(&key, &HeldEnrollment::Legacy(())).await.unwrap();
        enrollments.enroll(other_namespace, other).await.unwrap();
        let scanned = enrollments.store.key(cell.as_str(), &["0"]).unwrap();
        enrollments.store.create(&scanned, &HeldEnrollment::Legacy(())).await.unwrap();
        let cursor = enrollments.cutover.key(cell.as_str(), &[DISPOSAL_INDEX_CUTOVER]).unwrap();
        let family = enrollments.store.prefix(cell.as_str(), &[]).unwrap();
        let (page, next) = enrollments.store.scan_page(&family, None, 1).await.unwrap();
        assert_eq!(page, vec![scanned]);
        enrollments.cutover.create(&cursor, &EnrollmentCutover::Scanning(next.unwrap())).await.unwrap();

        enrollments.remove_disposed(database).await.unwrap();
        assert!(enrollments.list(namespace, None, 10).await.unwrap().is_empty());
        assert!(enrollments.list(other_namespace, None, 10).await.unwrap().is_empty());

        let unrelated = enrollments.store.key(cell.as_str(), &["unrelated-malformed-key"]).unwrap();
        enrollments.store.create(&unrelated, &HeldEnrollment::Legacy(())).await.unwrap();
        enrollments.enroll(namespace, legacy).await.unwrap();
        enrollments.remove_disposed(database).await.unwrap();
        assert!(enrollments.list(namespace, None, 10).await.unwrap().is_empty());
        assert!(enrollments.store.read(&unrelated).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn fence_swap_increments_once_and_operator_cannot_resurrect_a_sealed_ledger() {
        let registers = Registers::in_memory();
        let lineages = FenceLineages::new(registers.objects().clone(), Cell::new("cell"));
        let namespace = FenceNamespace([5; 32]);
        let original = FenceLineage::first(DatabaseId([1; 16]));
        let first = lineages.install(namespace, original, &mut false).await.unwrap();
        let units = rtdb_unit_store::memory::units();
        let next = FenceLineage::first(DatabaseId([2; 16]));
        let proposal = FenceLineageProposal { next, sealed_ids: BTreeSet::new(), sealed_below: next };
        let FenceLineageSwap::Swapped(swapped) = lineages.swap(
            namespace, &proposal, FenceSwapAuthority::Operator,
        ).await.unwrap() else { panic!("operator swap refused") };
        assert_eq!(swapped.issuer().generation.get(), first.issuer().generation.get() + 1);
        assert!(swapped.sealed_ids().contains(&original.ledger));
        assert_eq!(lineages.swap(namespace, &proposal, FenceSwapAuthority::Installation(&units)).await.unwrap(),
                   FenceLineageSwap::Swapped(swapped.clone()));
        let resurrection = FenceLineageProposal { next: original, sealed_below: original, ..proposal };
        assert_eq!(lineages.swap(namespace, &resurrection, FenceSwapAuthority::Operator).await.unwrap(),
                   FenceLineageSwap::Current(swapped.issuer()));
    }

    #[tokio::test]
    async fn one_actor_holds_independent_named_lineages_and_an_override_touches_only_its_own() {
        use rtdb_typed::fence::FenceLineageName;

        let registers = Registers::in_memory();
        let cell = Cell::new("cell");
        let lineages = FenceLineages::new(registers.objects().clone(), cell.clone());
        let enrollments = FenceEnrollments::new(registers.objects().clone(), cell);
        let actor = rtdb_typed::fence::FenceActor::new([5; 32]);
        let named = |name| FenceNamespace::of_lineage(actor, &FenceLineageName::new(name).unwrap());
        let (installation_a, installation_b) = (named("installation-a"), named("installation-b"));
        let units = rtdb_unit_store::memory::units();
        let first = |ledger| {
            let next = FenceLineage::first(DatabaseId([ledger; 16]));
            FenceLineageProposal { next, sealed_ids: BTreeSet::new(), sealed_below: next }
        };
        let FenceLineageSwap::Swapped(a) = lineages.swap(installation_a, &first(1), FenceSwapAuthority::Installation(&units))
            .await.unwrap() else { panic!("installation a refused") };
        let FenceLineageSwap::Swapped(b) = lineages.swap(installation_b, &first(2), FenceSwapAuthority::Installation(&units))
            .await.unwrap() else { panic!("an unrelated ledger under a second name must install its own lineage") };
        assert_eq!(b.issuer().lineage, first(2).next);

        let FenceLineageSwap::Swapped(overridden) = lineages.swap(installation_a, &first(3), FenceSwapAuthority::Operator)
            .await.unwrap() else { panic!("operator override refused") };
        assert!(overridden.sealed_ids().contains(&a.issuer().lineage.ledger));
        assert_eq!(lineages.current(installation_b).await.unwrap(), b, "the override left the other lineage intact");
        let resurrection = first(1);
        assert_eq!(lineages.swap(installation_b, &resurrection, FenceSwapAuthority::Operator).await.unwrap(),
                   FenceLineageSwap::Swapped(lineages.current(installation_b).await.unwrap()),
                   "a ledger sealed in one lineage is not sealed in another");
        assert_eq!(lineages.current(installation_a).await.unwrap(), overridden);

        let enrollment = |ledger| FenceEnrollment { ledger: DatabaseId([ledger; 16]), database: DatabaseId([9; 16]) };
        enrollments.enroll(installation_a, enrollment(1)).await.unwrap();
        enrollments.enroll(installation_b, enrollment(2)).await.unwrap();
        assert_eq!(enrollments.list(installation_a, None, 10).await.unwrap(), vec![enrollment(1)]);
        assert_eq!(enrollments.list(installation_b, None, 10).await.unwrap(), vec![enrollment(2)]);
        assert!(enrollments.list(FenceNamespace(actor.digest()), None, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_first_swap_refuses_to_recreate_a_lost_lineage_register() {
        let registers = Registers::in_memory();
        let cell = Cell::new("cell");
        let lineages = FenceLineages::new(registers.objects().clone(), cell.clone());
        let namespace = FenceNamespace([5; 32]);
        let first = FenceLineage::first(DatabaseId([1; 16]));
        let proposal = FenceLineageProposal { next: first, sealed_ids: BTreeSet::new(), sealed_below: first };
        let units = rtdb_unit_store::memory::units();
        let authority = FenceSwapAuthority::Installation(&units);
        assert!(matches!(lineages.swap(namespace, &proposal, authority).await.unwrap(), FenceLineageSwap::Swapped(_)));
        let key = lineages.store.key(cell.as_str(), &[&hex_bytes(&namespace.0)]).unwrap();
        lose(registers.objects(), key.as_str()).await;
        assert_eq!(lineages.swap(namespace, &proposal, authority).await.unwrap_err().code,
                   rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
    }

    /// The first installer died before it created a lineage, and its ledger is gone. The next ledger installs its own.
    #[tokio::test]
    async fn a_pending_installation_without_a_lineage_passes_to_the_next_ledger() {
        let lineages = FenceLineages::new(RegisterStore::in_memory(), Cell::new("cell"));
        let namespace = FenceNamespace([5; 32]);
        let [gone, next] = [1, 2].map(|ledger| FenceLineage::first(DatabaseId([ledger; 16])));
        let admission = lineages.installation_key(namespace).unwrap();
        lineages.installs.create(&admission, &InstallationState::Installing { first: gone }).await.unwrap().applied().unwrap();
        assert!(lineages.current(namespace).await.is_err());

        let installed = lineages.install(namespace, next, &mut false).await.unwrap();
        assert_eq!(installed.issuer().lineage, next);
        assert_eq!(lineages.current(namespace).await.unwrap(), installed);
        assert_eq!(lineages.install(namespace, gone, &mut false).await.unwrap(), installed, "the first installer answers the lineage that stands");
    }

    /// An installation is pending when a rebuild starts. The rebuild settles it, so its lineage is read at once, and the
    /// loss of that lineage's object authorizes no fresh installation.
    #[tokio::test]
    async fn a_rebuild_settles_a_pending_installation_and_records_its_own() {
        let registers = Registers::in_memory();
        let lineages = FenceLineages::new(registers.objects().clone(), Cell::new("cell"));
        let namespace = FenceNamespace([5; 32]);
        let [stalled, other] = [1, 2].map(|ledger| FenceLineage::first(DatabaseId([ledger; 16])));
        let rebuild = Uuid::from_u128(7);
        let admission = lineages.installation_key(namespace).unwrap();
        lineages.installs.create(&admission, &InstallationState::Installing { first: stalled }).await.unwrap().applied().unwrap();
        let rebuild::FenceRebuild::Draining(drain) = lineages.begin_rebuild(namespace, rebuild).await.unwrap() else { panic!() };
        let rebuilt = LineageStamp::new(
            FenceIssuer { store_epoch: 1, generation: NonZeroU64::MIN, lineage: other }, BTreeSet::new(), other,
        ).unwrap();
        drain.publish(Some(&rebuilt)).await.unwrap();
        assert_eq!(lineages.current(namespace).await.unwrap(), rebuilt);
        for ledger in [other, stalled] {
            assert_eq!(lineages.install(namespace, ledger, &mut false).await.unwrap(), rebuilt);
        }

        let key = lineages.store.key("cell", &[&hex_bytes(&namespace.0)]).unwrap();
        lose(registers.objects(), key.as_str()).await;
        for ledger in [other, stalled] {
            assert_eq!(lineages.install(namespace, ledger, &mut false).await.unwrap_err().code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
        }
    }

    #[tokio::test]
    async fn a_rebuild_is_open_until_it_is_published() {
        let registers = Registers::in_memory();
        let cell = Cell::new("cell");
        let lineages = FenceLineages::new(registers.objects().clone(), cell.clone());
        let census = census::FenceCensus::new(registers.objects().clone(), cell);
        let identity = census::FenceRebuildIdentity {
            rebuild: Uuid::from_u128(7),
            actor: rtdb_typed::fence::FenceActor::new([4; 32]),
            lineage: rtdb_typed::fence::FenceLineageName::new("orders").unwrap(),
        };
        census.bind(&identity).await.unwrap();
        assert!(lineages.open_rebuilds().await.unwrap().is_empty(), "a census alone refuses no lineage");

        let rebuild::FenceRebuild::Draining(drain) =
            lineages.begin_rebuild(identity.namespace(), identity.rebuild).await.unwrap() else { panic!() };
        assert_eq!(lineages.open_rebuilds().await.unwrap(), BTreeSet::from([identity.rebuild]));

        let first = FenceLineage::first(DatabaseId([1; 16]));
        drain.publish(Some(&LineageStamp::new(
            FenceIssuer { store_epoch: 1, generation: NonZeroU64::MIN, lineage: first }, BTreeSet::new(), first,
        ).unwrap())).await.unwrap();
        assert!(lineages.open_rebuilds().await.unwrap().is_empty());
    }

    const NAMESPACE: FenceNamespace = FenceNamespace([5; 32]);

    fn stamp(store_epoch: u64, ledger: u8) -> LineageStamp {
        let lineage = FenceLineage::first(DatabaseId([ledger; 16]));
        LineageStamp::new(FenceIssuer { store_epoch, generation: NonZeroU64::MIN, lineage }, BTreeSet::new(), lineage).unwrap()
    }

    async fn stand(lineages: &FenceLineages, held: &LineageStamp) {
        let key = lineages.store.key("cell", &[&hex_bytes(&NAMESPACE.0)]).unwrap();
        lineages.store.create(&key, &HeldFenceLineage::from(held)).await.unwrap().applied().unwrap();
        lineages.settle_installation(NAMESPACE).await.unwrap();
    }

    async fn standing(held: &LineageStamp) -> FenceLineages {
        let lineages = FenceLineages::new(RegisterStore::in_memory(), Cell::new("cell"));
        stand(&lineages, held).await;
        lineages
    }

    async fn draining(lineages: &FenceLineages, rebuild: Uuid) -> rebuild::FenceRebuildDrain<'_> {
        match lineages.begin_rebuild(NAMESPACE, rebuild).await.unwrap() {
            rebuild::FenceRebuild::Draining(drain) => drain,
            rebuild::FenceRebuild::Published(_) => panic!("the rebuild is not published"),
        }
    }

    /// The cell was restored from an older copy, so the lineage stands at epoch 7, and the ledgers give epoch 8. The first
    /// attempt stops after its mark, the second one after it wrote the lineage.
    #[tokio::test]
    async fn a_rebuild_replaces_an_older_lineage_and_a_repeat_goes_on_after_a_failed_attempt() {
        let (older, recovered) = (stamp(7, 1), stamp(8, 1));
        let lineages = standing(&older).await;
        let rebuild = Uuid::from_u128(9);
        drop(draining(&lineages, rebuild).await);
        assert_eq!(lineages.current(NAMESPACE).await.unwrap_err().code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
        assert!(lineages.begin_rebuild(NAMESPACE, Uuid::from_u128(10)).await.is_err(), "the mark belongs to one rebuild");

        drop(draining(&lineages, rebuild).await);
        assert_eq!(lineages.publish_rebuilt(NAMESPACE, Some(&recovered)).await.unwrap(), recovered);
        assert!(lineages.current(NAMESPACE).await.is_err(), "the mark still stands");

        assert_eq!(draining(&lineages, rebuild).await.publish(Some(&recovered)).await.unwrap(), recovered);
        assert_eq!(lineages.current(NAMESPACE).await.unwrap(), recovered);
        let rebuild::FenceRebuild::Published(published) = lineages.begin_rebuild(NAMESPACE, rebuild).await.unwrap()
        else { panic!("the rebuild is published") };
        assert_eq!(published.stamp().unwrap(), recovered);
        drop(draining(&lineages, Uuid::from_u128(10)).await);
    }

    #[tokio::test]
    async fn a_rebuild_keeps_a_lineage_at_the_same_or_a_later_epoch_and_one_that_no_ledger_recorded() {
        for (held, recovered) in [(stamp(8, 1), Some(stamp(8, 2))), (stamp(9, 1), Some(stamp(8, 2))), (stamp(7, 1), None)] {
            let lineages = standing(&held).await;
            let drain = draining(&lineages, Uuid::from_u128(9)).await;
            assert_eq!(drain.publish(recovered.as_ref()).await.unwrap(), held);
            assert_eq!(lineages.current(NAMESPACE).await.unwrap(), held, "the cell uses the lineage again");
        }
    }

    #[tokio::test]
    async fn a_rebuild_of_a_lineage_that_nothing_recorded_publishes_none() {
        let lineages = FenceLineages::new(RegisterStore::in_memory(), Cell::new("cell"));
        let drain = draining(&lineages, Uuid::from_u128(9)).await;
        assert_eq!(drain.publish(None).await.unwrap_err().code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
    }

    /// One cell store twice: with every reply, and without the replies named, each by its operation and its place in the order
    /// of the calls of that operation.
    fn losing_replies(name: &str, lost: &[(&str, usize)]) -> (rtdb_effects::deterministic::DeterministicEffects, [FenceLineages; 2]) {
        use rtdb_blob::{StorageRoot, faulty::Faulty, memory::MemoryBlobStore};
        use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

        let faults = lost.iter().fold(FaultPlan::empty(), |faults, (operation, occurrence)| faults.with_call_rule(CallRule {
            process: None, domain: "blob".into(), operation: Some((*operation).into()), detail: None,
            occurrence: Occurrence::At(*occurrence), fault: CallFault::LoseAck,
        }));
        let effects = DeterministicEffects::new(Seed(5), faults).unwrap();
        let blob = MemoryBlobStore::new(name);
        let (plain, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
        let (losing, _) = blob.open_decorated(&StorageRoot::root(), |inner| {
            Arc::new(Faulty::new(inner, effects.consultation(), ProcessIdentity::new("control")))
        }).unwrap();
        let both = [plain.registers, losing.registers]
            .map(|registers| FenceLineages::new(RegisterStore::new(registers), Cell::new("cell")));
        (effects, both)
    }

    /// The rebuild replaces two registers: the lineage, then its own mark. It reads one register before the first offer, one
    /// for the offer, and the third reading settles that offer. A repeat ends with the lineage that landed.
    #[test]
    fn a_rebuild_whose_own_write_has_no_answer_ends_with_the_lineage_that_landed() {
        for (name, lost, open) in [
            ("lineage-read", &[("replace", 0)][..], false),
            ("lineage-unread", &[("replace", 0), ("get_tagged", 2)][..], true),
            ("mark-read", &[("replace", 1)][..], false),
        ] {
            let (effects, [plain, losing]) = losing_replies(name, lost);
            effects.block_on(async {
                let (older, recovered) = (stamp(7, 1), stamp(8, 1));
                stand(&plain, &older).await;
                let rebuild = Uuid::from_u128(9);
                let told = draining(&losing, rebuild).await.publish(Some(&recovered)).await;
                if open {
                    let error = told.unwrap_err();
                    assert_eq!((error.code.clone(), error.effect()), (rtdb_store::errors::OUTCOME_UNKNOWN, OutcomeEffect::MayHaveApplied));
                    assert!(plain.current(NAMESPACE).await.is_err(), "the mark still stands");
                    assert_eq!(draining(&losing, rebuild).await.publish(Some(&recovered)).await.unwrap(), recovered);
                } else {
                    assert_eq!(told.unwrap(), recovered, "{name}");
                }
                assert_eq!(plain.current(NAMESPACE).await.unwrap(), recovered);
            });
        }
    }

    /// The switch lands and its reply is lost. A reading finds it. Where that reading is lost too, the operator learns that the
    /// switch may have happened, and the same proposal answers the lineage that stands.
    #[test]
    fn a_switch_without_an_answer_is_never_told_as_not_applied() {
        // The switch reads five registers to judge the lineage and one to offer over it. The seventh reading settles the offer.
        for (reading_lost, name, lost) in [
            (false, "read", &[("replace", 0)][..]),
            (true, "unread", &[("replace", 0), ("get_tagged", 6)][..]),
        ] {
            let (effects, [plain, losing]) = losing_replies(name, lost);
            effects.block_on(async {
                let [first, next] = [1, 2].map(|ledger| FenceLineage::first(DatabaseId([ledger; 16])));
                plain.install(NAMESPACE, first, &mut false).await.unwrap();
                let proposal = FenceLineageProposal { next, sealed_ids: BTreeSet::new(), sealed_below: next };
                let told = losing.swap(NAMESPACE, &proposal, FenceSwapAuthority::Operator).await;
                let stands = plain.current(NAMESPACE).await.unwrap();
                assert_eq!(stands.issuer().lineage, next, "the switch landed");
                if reading_lost {
                    let error = told.unwrap_err();
                    assert_eq!((error.code.clone(), error.effect()), (rtdb_store::errors::OUTCOME_UNKNOWN, OutcomeEffect::MayHaveApplied));
                } else {
                    assert_eq!(told.unwrap(), FenceLineageSwap::Swapped(stands.clone()));
                }
                assert_eq!(losing.swap(NAMESPACE, &proposal, FenceSwapAuthority::Operator).await.unwrap(), FenceLineageSwap::Swapped(stands));
            });
        }
    }

    #[test]
    fn a_failure_is_told_by_what_was_asked_and_what_was_written_before() {
        let unknown = || Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "No answer");
        assert_eq!(read_error(unknown()).effect(), OutcomeEffect::NotApplied);
        assert_eq!(write_error(unknown()).code, rtdb_store::errors::OUTCOME_UNKNOWN);
        assert_eq!(write_error(registers_unavailable()).effect(), OutcomeEffect::NotApplied);
        let after = after_write(registers_unavailable());
        assert_eq!((after.code.clone(), after.effect()), (rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE, OutcomeEffect::MayHaveApplied));
        assert_eq!(before_own_write(after).effect(), OutcomeEffect::NotApplied);
    }

    #[test]
    fn a_fence_birth_cannot_move_across_cells() {
        let mut floors = FenceRegister::default();
        assert!(require_move_cell("here", "there", &floors).is_ok());
        floors.remember_ledger(FenceNamespace([3; 32]), DatabaseId([4; 16]));
        assert!(require_move_cell("here", "here", &floors).is_ok());
        assert_eq!(require_move_cell("here", "there", &floors).unwrap_err().code,
                   crate::errors::FENCE_ENROLLED_CELL_MOVE);
    }
}
