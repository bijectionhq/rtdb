//! The passive directory of immutable part references rooted by the ordered writer.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_cow_tree::{Edit, StagedPageStore};
use rtdb_fold_persisted::{
    history::{DbHead, StagedFoldSet, StagedUnchangedPrefix, StagingDisposition, StagingPartRef, StagingRelease,
        StagingRoot, StagingRootEdit, unit_custody_address, unit_custody_key as custody_key, staging_range},
    snapshot::Snapshot,
};
use rtdb_cow_tree::cow_page::{RootRef, Row};
use rtdb_tx_derive::{publication::{self, Part, PartKey, PublicationId, PublicationPlacements, StoredPartBody}, model::GuardedWrite};
use rtdb_submit::submit::HistoryWindow;
use {rtdb_storage_encoding::{hash::Digest, key_id::KeyId}, rtdb_value::{error::{Anomaly, ConflictKind, ForbiddenKind, Kind, PublicationMoveCause, Result}, timestamp::Timestamp}, rtdb_domain::{scope::{DecisionScope, RowAnswers}, retry_identity::split_derived}};

use super::{
    balance::{Refusal, retire, revise},
    directory_step::{self, DispositionTag},
    stock::part_charge,
};
use crate::publication_step::release_stands;

pub struct Directory<'a> {
    pages: &'a dyn StagedPageStore,
    memory: &'a Arc<MemoryBudget>,
}

/// A durable Stage answers the commitment to the part and the exact new manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagedPart {
    pub part: Digest,
    pub manifest: Digest,
}

/// The stored form of `part`. Refuses a part that its bytes would not answer.
pub fn stored_body(part: Part) -> Result<StoredPartBody> {
    StoredPartBody::seal(part).map_err(|_| invalid("The bytes of a staged part do not answer the part"))
}

/// A part with the guard checks obtained by the writer before allocation.
pub struct PreparedStagePart {
    body: StoredPartBody,
    /// What a new leaf commits to its body under. A retry of the same body keeps the held leaf and its salt.
    salt: [u8; 32],
    unchanged_prefix: Option<StagedUnchangedPrefix>,
    decision_fold_set: Option<StagedFoldSet>,
}

/// Only the leaf at the proposed address can contribute a prior charge or custody entries to this update.
struct StageUpdate<'a> {
    previous: Option<&'a StagingPartRef>,
    proposed: PreparedStagePart,
}

#[cfg(any(test, feature = "test-support"))]
impl PreparedStagePart {
    /// `part` with its admitted lease, or with one until [`Self::HELD_UNTIL`].
    fn held(part: Part, salt: [u8; 32]) -> Self {
        let body = StoredPartBody::seal(part).expect("a stored body");
        let lease = body.stage_lease().unwrap_or(publication::StageLease::Admitted { until: Self::HELD_UNTIL, witnessed_upper: Timestamp(0) });
        Self::new(body.with_stage_lease(lease), salt)
    }

    const HELD_UNTIL: Timestamp = Timestamp(30_000_000);
}

#[cfg(any(test, feature = "test-support"))]
impl From<Part> for PreparedStagePart {
    fn from(part: Part) -> Self { Self::held(part, [6; 32]) }
}

impl PreparedStagePart {
    /// `salt` is drawn at random for this call and never derived from the part, whose erased body it hides.
    pub fn new(body: StoredPartBody, salt: [u8; 32]) -> Self {
        Self { body, salt, unchanged_prefix: None, decision_fold_set: None }
    }

    pub fn with_unchanged_prefix(self, unchanged_prefix: Option<StagedUnchangedPrefix>) -> Self {
        Self { unchanged_prefix, ..self }
    }

    /// Use the owner's held predecessor of the attach grant, including its folded closure copies.
    pub fn at_attach_grant(
        body: StoredPartBody, salt: [u8; 32], closures: impl IntoIterator<Item = u64>, database_mark: Option<u64>, lineage: LedgerMark,
    ) -> Result<Self> {
        let decision_fold_set = StagedFoldSet::capture(closures, database_mark, lineage)?;
        Ok(Self { decision_fold_set: Some(decision_fold_set), ..Self::new(body, salt) })
    }
}

#[derive(Clone, Copy)]
pub enum ReleaseSlot {
    /// What the caller abandoned.
    Abandon,
    /// What a lapse, an erase or a restore took.
    Discard,
}

fn disposition_tag(disposition: StagingDisposition) -> DispositionTag {
    match disposition {
        StagingDisposition::Abandoned => DispositionTag::Abandoned,
        StagingDisposition::Erased => DispositionTag::Erased,
        StagingDisposition::Restored { .. } => DispositionTag::Restored,
        StagingDisposition::Lapsed => DispositionTag::Lapsed,
    }
}

pub fn release_refusal(release: StagingRelease) -> Anomaly {
    let position = release.position;
    let released_bytes = release.released_bytes.get();
    let tag = disposition_tag(release.disposition);
    let kind = match (directory_step::release_disposition_ordinal(tag), release.disposition) {
        (0, _) => ConflictKind::PublicationAbandoned { position, released_bytes },
        (1, _) => ConflictKind::StagedErased { position, released_bytes: Some(released_bytes) },
        (2, StagingDisposition::Restored { cap }) => ConflictKind::StagedRestored { position, cap, released_bytes },
        _ => ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease },
    };
    Anomaly::from_code(Kind::Conflict(kind).code(), "The staged manifest was already released")
}

impl<'a> Directory<'a> {
    pub fn new(pages: &'a dyn StagedPageStore, memory: &'a Arc<MemoryBudget>) -> Self {
        Self { pages, memory }
    }

    /// The strict append bound for a Stage whose lease ends at `until` is the earlier of the held and proposed deadlines.
    pub async fn stage_lease_cutoff(
        &self, root: &StagingRoot, id: &PublicationId, address: &PartKey, until: Timestamp,
    ) -> Result<Timestamp> {
        let previous = self.leaf(root, &entry_key(id, address)).await?;
        Ok(previous.and_then(|part| part.lease_until).map_or(until, |previous| previous.min(until)))
    }

    /// Stages one part of `id` in `root` (`expected` the digest it replaces), charged against `limit`; answers the part and
    /// the manifest of what `root` holds of the publication, with the edit that installs it.
    #[allow(clippy::too_many_arguments)]
    pub async fn stage(
        &self, root: &StagingRoot, id: &PublicationId, address: PartKey, expected: Option<Digest>,
        part: impl Into<PreparedStagePart> + Send, limit: u64,
    ) -> Result<(StagedPart, Option<StagingRootEdit>)> {
        let proposed: PreparedStagePart = part.into();
        check_part_name(&address)?;
        let mut parts = BTreeMap::new();
        let mut held = None;
        self.visit_entries(root, id.receipt_key().as_bytes(), |key, part| {
            let selected = key == address;
            parts.insert(key, part.digest);
            if selected { held = Some(part); }
        }).await?;
        let previous = held.as_mut();
        let body = &proposed.body;
        let until = admitted_lease(body.stage_lease())?;
        let replay = previous.and_then(|part| directory_step::replay_part(part.commits(body.bytes()), part));
        if let Some(previous) = replay {
            use directory_step::Renewal;
            let staged = StagedPart { part: previous.digest, manifest: manifest(&parts) };
            return match directory_step::renewal(previous.lease_until.map(|time| time.0), until.0, expected == Some(previous.digest)) {
                Renewal::Keep => Ok((staged, None)),
                Renewal::Moved => Err(moved(PublicationMoveCause::Manifest)),
                Renewal::Extend => self.renew_staged_part(root, id, &address, previous, until, staged, limit).await,
            };
        }
        let prepared = StageUpdate { previous: held.as_ref(), proposed };
        self.stage_new_part(root, id, address, expected, prepared, until, &mut parts, limit).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn renew_staged_part(
        &self, root: &StagingRoot, id: &PublicationId, address: &PartKey, previous: &mut StagingPartRef,
        until: Timestamp, staged: StagedPart, limit: u64,
    ) -> Result<(StagedPart, Option<StagingRootEdit>)> {
        let growth = previous.renewal_growth();
        let next_charge = revise(root.charged_bytes(), 0, growth, limit).map_err(stock_refusal)?;
        previous.lease_until = Some(until);
        let put = Edit::Put(Row { key: entry_key(id, address), value: previous.encode() });
        let edit = self.edit(root, vec![put], Vec::new(), next_charge, root.release_ledger().cloned()).await?;
        Ok((staged, Some(edit)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn stage_new_part(
        &self, root: &StagingRoot, id: &PublicationId, address: PartKey, expected: Option<Digest>,
        prepared: StageUpdate<'_>, until: Timestamp, parts: &mut BTreeMap<PartKey, Digest>, limit: u64,
    ) -> Result<(StagedPart, Option<StagingRootEdit>)> {
        let StageUpdate { previous, proposed } = prepared;
        let PreparedStagePart { body, salt, unchanged_prefix, decision_fold_set } = proposed;
        if previous.map(|part| part.digest) != expected {
            return Err(moved(PublicationMoveCause::Manifest));
        }
        let key = entry_key(id, &address);
        let units = body.units();
        let old_charge = directory_step::prior_charge(previous.map(|part| stored_charge(&address, &key, part)))
            .ok_or_else(exhausted)?;
        let body_bytes = body.bytes().len() as u64;
        let extensions = StagingPartRef::charge_extensions(
            body_bytes, !units.is_empty(), unchanged_prefix.as_ref(), decision_fold_set.as_ref(), true,
        ).ok_or_else(exhausted)?;
        let charge = part_charge(&address, &key, body_bytes, units.len(), extensions).ok_or_else(exhausted)?;
        let next_charge = revise(root.charged_bytes(), old_charge, charge, limit).map_err(stock_refusal)?;
        let mut part = StagingPartRef::store_body(self.pages, self.memory, body.bytes(), salt, units).await?;
        part.unchanged_prefix = unchanged_prefix;
        part.decision_fold_set = decision_fold_set;
        part.lease_until = Some(until);
        let empty = BTreeSet::new();
        let previous_units = previous.map_or(&empty, StagingPartRef::units);
        let custody = custody_edits(&key, previous_units, part.units());
        let edit = self.edit(root, vec![Edit::Put(Row { key, value: part.encode() })], custody,
            next_charge, root.release_ledger().cloned()).await?;
        let digest = part.digest;
        parts.insert(address, digest);
        Ok((StagedPart { part: digest, manifest: manifest(parts) }, Some(edit)))
    }

    pub async fn abandon(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, position: u64, decided_at: Timestamp,
    ) -> Result<(u64, StagingRootEdit)> {
        let parts = self.require_manifest(root, id, expected).await?;
        let (released, mut edit) = self.remove(root, id, &parts).await?;
        let release = release_fact(expected, released, position, decided_at, StagingDisposition::Abandoned)?;
        let key = id.receipt_key().into_bytes();
        let ledger = self.record_releases(root, [(key, release)]).await?;
        edit.next = edit.next.with_releases(ledger);
        Ok((released, edit))
    }

    /// The newest release of `id` in `slot` that stands, whatever manifest it names.
    pub async fn release_for(
        &self, head: &DbHead, id: &PublicationId, slot: ReleaseSlot, retention: std::time::Duration,
    ) -> Result<Option<StagingRelease>> {
        let Some(ledger) = head.staging_root().release_ledger() else { return Ok(None); };
        let key = id.receipt_key();
        let prefix = release_prefix(key.as_bytes(), slot);
        let (by_caller, named) = release_slot_params(slot);
        let end = release_scan_end(&prefix, named)?;
        let mut found: Option<StagingRelease> = None;
        rtdb_cow_tree::visit(self.pages, ledger, prefix..end, self.memory, |row| {
            let suffix = release_position_suffix(&row.key, key.as_bytes(), by_caller, named)?;
            let position = !u64::from_be_bytes(suffix);
            if !release_stands(by_caller, head.undone_restore(position).is_some()) { return Ok(true); }
            let release = checked_release(&row, key.as_bytes(), position)?;
            let (replace, more) = directory_step::scan_release(found.map(|held| held.position), release.position, named);
            if replace { found = Some(release); }
            Ok(more)
        }).await?;
        found.map(|release| {
            rtdb_tx_contract::ledger::require_retained_staging_release(release.decided_at, retention, head.witnessed_lower())?;
            Ok(release)
        }).transpose()
    }

    async fn record_releases(
        &self, root: &StagingRoot, records: impl IntoIterator<Item = (Vec<u8>, StagingRelease)>,
    ) -> Result<Option<RootRef>> {
        let mut rows: Vec<_> = records.into_iter().flat_map(|(key, release)| {
            let key = release_key(&key, release);
            [
                Row { key: release_retirement_key(release.position, &key), value: Vec::new() },
                Row { key, value: release.encode() },
            ]
        }).collect();
        rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        let edits = rows.into_iter().map(Edit::Put).collect();
        rtdb_cow_tree::apply(self.pages, root.release_ledger(), edits, self.memory).await
    }

    async fn scan_retirement_candidates(&self, ledger: &RootRef, floor: u64, limit: usize) -> Result<Vec<Row>> {
        if !directory_step::retirement_limit_positive(limit) { return Ok(Vec::new()); }
        let mut candidates = Vec::new();
        rtdb_cow_tree::visit(self.pages, ledger, vec![RELEASE_RETIREMENT]..release_retirement_key(floor, &[]),
            self.memory, |row| {
                candidates.push(row);
                Ok(candidates.len() < limit)
            }).await?;
        Ok(candidates)
    }

    /// Retires a bounded prefix strictly below the durable History floor.
    /// A release still inside its retry window stops retirement at its position.
    pub async fn retire_releases_before(
        &self, head: &DbHead, floor: u64, retention: std::time::Duration, limit: usize,
    ) -> Result<Option<StagingRootEdit>> {
        let root = head.staging_root();
        let Some(ledger) = root.release_ledger() else { return Ok(None); };
        let candidates = self.scan_retirement_candidates(ledger, floor, limit).await?;
        let mut retired_keys = Vec::new();
        for row in candidates {
            let (primary, release) = self.retirement_release(ledger, &row).await?;
            let retention = rtdb_tx_contract::ledger::require_retained_staging_release(release.decided_at, retention, head.witnessed_lower());
            if !directory_step::retire_release(retention.map_err(|error| {
                (error.kind == Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired), error)
            }))? { break; }
            retired_keys.push(primary);
            retired_keys.push(row.key);
        }
        self.remove_releases(root, ledger, retired_keys).await
    }

    async fn remove_releases(
        &self, root: &StagingRoot, ledger: &RootRef, mut retired_keys: Vec<Vec<u8>>,
    ) -> Result<Option<StagingRootEdit>> {
        if retired_keys.is_empty() { return Ok(None); }
        retired_keys.sort_unstable();
        let edits = retired_keys.into_iter().map(Edit::Delete).collect();
        let ledger = rtdb_cow_tree::apply(self.pages, Some(ledger), edits, self.memory).await?;
        Ok(Some(StagingRootEdit::new(root.clone(), root.clone().with_releases(ledger))))
    }

    async fn retirement_release(&self, ledger: &RootRef, index: &Row) -> Result<(Vec<u8>, StagingRelease)> {
        let invalid_address = || invalid("A staging release retirement address does not match its release");
        if !directory_step::retirement_primary_offset_valid(index.key.len()) {
            return Err(invalid_address());
        }
        let primary = index.key.get(9..).ok_or_else(invalid_address)?;
        let mut rows = rtdb_cow_tree::scan(self.pages, ledger, exact_key_range(primary), self.memory).await?.into_iter();
        let row = rows.next().ok_or_else(invalid_address)?;
        if rows.next().is_some() { return Err(invalid_address()); }
        let release = StagingRelease::decode(&row.value)?;
        let (_, address) = primary.split_first().ok_or_else(invalid_address)?;
        let (key, _) = split_derived(address).ok_or_else(invalid_address)?;
        if !directory_step::retirement_matches(
            index.value.is_empty(), row.key == primary, primary == release_key(key, release),
            index.key == release_retirement_key(release.position, primary),
        ) {
            return Err(invalid_address());
        }
        Ok((row.key, release))
    }

    /// The edit that takes out every publication with a part whose lease is over, closes its key, and gives back the bytes.
    /// `None` where there is none. No Publish can take such a publication any more, so its other parts go with it.
    pub async fn discard_lapsed(
        &self, root: &StagingRoot, position: u64, decided_at: Timestamp, is_over: impl Fn(Option<Timestamp>) -> bool + Send + Sync,
    ) -> Result<Option<(u64, StagingRootEdit)>> {
        let Some(directory) = root.directory() else { return Ok(None); };
        let mut over = BTreeSet::new();
        rtdb_cow_tree::visit(self.pages, directory, Vec::new()..publication::directory_end(), self.memory, |row| {
            if is_over(StagingPartRef::decode(&row.value)?.lease_until) {
                over.insert(parse_entry(&row.key)?.0.to_vec());
            }
            Ok(true)
        }).await?;
        if over.is_empty() { return Ok(None); }
        self.close_publications(root, over, position, decided_at, StagingDisposition::Lapsed).await.map(Some)
    }

    /// Takes every part of the publications `closing` out and closes their keys, in one edit: no record of the log has the one
    /// without the other. A key left open would take further parts, which a Publish would then apply without the lost ones.
    async fn close_publications(
        &self, root: &StagingRoot, closing: BTreeSet<Vec<u8>>, position: u64, decided_at: Timestamp, disposition: StagingDisposition,
    ) -> Result<(u64, StagingRootEdit)> {
        let directory = root.directory().ok_or_else(|| invalid("A closed publication has no staged part"))?;
        let mut retired = Vec::with_capacity(closing.len());
        let mut keys = Vec::with_capacity(closing.len());
        let mut records = Vec::with_capacity(closing.len());
        for key in closing {
            let mut parts = BTreeMap::new();
            let mut affected = BTreeMap::new();
            rtdb_cow_tree::visit(self.pages, directory, staging_range(&key), self.memory, |row| {
                let (receipt_key, address) = parse_entry(&row.key)?;
                let address = directory_step::closing_address(receipt_key == key, address)
                    .ok_or_else(|| invalid("A staged part key is outside its publication"))?;
                let part = StagingPartRef::decode(&row.value)?;
                accumulate_release(&mut affected, receipt_key, &row.key, &address, &part)?;
                parts.insert(address.clone(), part.digest);
                retired.push((address, part));
                keys.push(row.key);
                Ok(true)
            }).await?;
            let released = affected.remove(&key).ok_or_else(|| invalid("A release removed no staged stock"))?;
            records.push((key, release_fact(manifest(&parts), released, position, decided_at, disposition)?));
        }
        let (released, mut edit) = self.remove_leaves(root, retired.iter().zip(keys)
            .map(|((address, part), key)| (key, address, part))).await?;
        edit.next = edit.next.with_releases(self.record_releases(root, records).await?);
        Ok((released, edit))
    }

    async fn remove(
        &self, root: &StagingRoot, id: &PublicationId, parts: &BTreeMap<PartKey, StagingPartRef>,
    ) -> Result<(u64, StagingRootEdit)> {
        self.remove_leaves(root, parts.iter().map(|(key, part)| (entry_key(id, key), key, part))).await
    }

    async fn remove_leaves<'p>(
        &self, root: &StagingRoot, parts: impl IntoIterator<Item = (Vec<u8>, &'p PartKey, &'p StagingPartRef)>,
    ) -> Result<(u64, StagingRootEdit)> {
        let mut charges = Vec::new();
        let mut keys = BTreeSet::new();
        let mut custody = BTreeSet::new();
        for (key, address, part) in parts {
            charges.push(stored_charge(address, &key, part)
                .ok_or_else(|| invalid("The staged part charge overflowed"))?);
            custody.extend(part.units().iter().map(|unit| custody_key(*unit, &key)));
            if !keys.insert(key) { return Err(invalid("The same staged part is being retired twice")); }
        }
        let remaining = retire(root.charged_bytes(), &charges)
            .ok_or_else(|| invalid("The staged parts exceed their staging balance"))?;
        let released = root.charged_bytes() - remaining;
        let edit = self.edit(
            root, keys.into_iter().map(Edit::Delete).collect(), custody.into_iter().map(Edit::Delete).collect(),
            remaining, root.release_ledger().cloned(),
        ).await?;
        Ok((released, edit))
    }

    /// Reads the exact authenticated cell-keyed bodies, ready to be judged as one publication.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_publish<Work, Replay>(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, tail: Option<&Part>,
        within: Option<HistoryWindow>, visibility: DecisionScope, snapshot: &Snapshot, predecessor_position: u64,
    ) -> Result<GuardedWrite<Work, Replay>> {
        let entries = self.require_manifest(root, id, expected).await?;
        let live_until = manifest_lease(&entries)?;
        let memory = self.reserve_publish_memory(&entries)?;
        let mut parts = Vec::with_capacity(entries.len());
        for part in entries.values() {
            parts.push(self.read_body(part).await?);
        }
        check_publish_rights(&visibility, &parts, tail)?;
        let units = entries.values().flat_map(|entry| entry.units().iter().map(|unit| unit.0));
        if snapshot.closes_one(units)? {
            let kind = Kind::Conflict(ConflictKind::StagedErased { position: predecessor_position, released_bytes: None });
            return Err(Anomaly::from_code(kind.code(), "The staged manifest carries a closed unit"));
        }
        let submit = publication::join(id.database, id.key.clone(), within, parts.iter().chain(tail))
            .map_err(|_| invalid("The publication parts do not form one submission"))?;
        self.finish_publish_request(root, id, expected, tail, visibility, snapshot, submit, &entries, parts, live_until, memory).await
    }

    fn reserve_publish_memory(&self, entries: &BTreeMap<PartKey, StagingPartRef>) -> Result<Arc<MemoryReservation>> {
        let bytes = entries.values().try_fold(0usize, |used, part| {
            let part_bytes = usize::try_from(part.body_bytes).ok()?;
            directory_step::publish_body_bytes_step(used, part_bytes)
        }).ok_or_else(exhausted)?;
        let reserved = directory_step::publish_memory_reserve_bytes(bytes).ok_or_else(exhausted)?;
        self.memory.reserve(reserved)
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_publish_request<Work, Replay>(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, tail: Option<&Part>,
        visibility: DecisionScope, snapshot: &Snapshot, submit: rtdb_submit::submit::Submit,
        entries: &BTreeMap<PartKey, StagingPartRef>, parts: Vec<Part>, live_until: Option<Timestamp>,
        memory: Arc<MemoryReservation>,
    ) -> Result<GuardedWrite<Work, Replay>> {
        let placements = PublicationPlacements::new(&submit);
        for (address, part) in entries.keys().zip(&parts) {
            part.validate_publish_cell(snapshot, address.cell, &placements).map_err(|_| moved(PublicationMoveCause::Placement))?;
        }
        let (_, settlement) = self.remove(root, id, entries).await?;
        let prefixes = parts.iter().zip(entries.values()).filter_map(|(part, entry)| {
            entry.unchanged_prefix.as_ref().map(|prefix| (part, prefix))
        });
        let mut request = GuardedWrite::publication_admitted(id.principal, submit, expected, tail, visibility)
            .with_publication_premises(parts.iter().chain(tail))?
            .reuse_staged_guards(prefixes)?
            .settle_publication(settlement)?
            .with_publication_lease(live_until)?;
        request.request_memory = Some(memory);
        Ok(request)
    }

    async fn require_manifest(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest,
    ) -> Result<BTreeMap<PartKey, StagingPartRef>> {
        let parts = self.entries(root, id).await?;
        if parts.is_empty() || manifest(&parts) != expected { return Err(moved(PublicationMoveCause::Manifest)); }
        Ok(parts)
    }

    /// Whether any part of `id` is staged here.
    pub async fn holds(&self, root: &StagingRoot, id: &PublicationId) -> Result<bool> {
        let mut count = 0usize;
        self.visit_entries(root, id.receipt_key().as_bytes(), |_, _| count = count.saturating_add(1)).await?;
        Ok(directory_step::directory_holds_parts(count))
    }

    async fn entries(&self, root: &StagingRoot, id: &PublicationId) -> Result<BTreeMap<PartKey, StagingPartRef>> {
        self.entries_for_key(root, id.receipt_key().as_bytes()).await
    }

    async fn entries_for_key(&self, root: &StagingRoot, key: &[u8]) -> Result<BTreeMap<PartKey, StagingPartRef>> {
        let mut parts = BTreeMap::new();
        self.visit_entries(root, key, |address, part| { parts.insert(address, part); }).await?;
        Ok(parts)
    }

    /// Validate every leaf even when the caller only needs its commitment or the fact that it exists.
    async fn visit_entries(
        &self, root: &StagingRoot, key: &[u8], mut visit: impl FnMut(PartKey, StagingPartRef) + Send,
    ) -> Result<()> {
        let Some(directory) = root.directory() else { return Ok(()); };
        let range = staging_range(key);
        let prefix = range.start.clone();
        rtdb_cow_tree::visit(self.pages, directory, range, self.memory, |row| {
            if !row.key.starts_with(&prefix) { return Err(invalid("A staged part key is outside its publication")); }
            let (receipt_key, address) = parse_entry(&row.key)?;
            if receipt_key != key { return Err(invalid("A staged part key is outside its publication")); }
            visit(address, StagingPartRef::decode(&row.value)?);
            Ok(true)
        }).await
    }

    async fn closed_custody(
        &self, root: &StagingRoot, closed: &BTreeSet<KeyId>,
    ) -> Result<BTreeMap<Vec<u8>, BTreeSet<KeyId>>> {
        let mut matches: BTreeMap<Vec<u8>, BTreeSet<KeyId>> = BTreeMap::new();
        for &unit in closed {
            for key in self.part_keys_for_unit(root, unit).await? {
                matches.entry(key).or_default().insert(unit);
            }
        }
        Ok(matches)
    }

    /// Settles K6 over the root after any selected Publish release. The emitted edit still compares the original root. The other
    /// parts of a publication that carries a closed unit go with it, since no Publish may apply them without the erased one.
    pub async fn settle_erased_units(
        &self, predecessor: &StagingRoot, root: &StagingRoot, closed: &BTreeSet<KeyId>,
        position: u64, decided_at: Timestamp,
    ) -> Result<Option<StagingRootEdit>> {
        let matches = self.closed_custody(root, closed).await?;
        if matches.is_empty() { return Ok(None); }

        let mut closing = BTreeSet::new();
        for (key, indexed) in matches {
            let (receipt_key, _) = parse_entry(&key)?;
            let part = self.leaf(root, &key).await?.ok_or_else(|| invalid("Staging custody names an absent part"))?;
            let receipt = directory_step::custody_receipt(indexed.is_subset(part.units()), receipt_key)
                .ok_or_else(|| invalid("Staging custody names a part outside its units"))?;
            closing.insert(receipt.to_vec());
        }
        let (_, edit) = self.close_publications(root, closing, position, decided_at, StagingDisposition::Erased).await?;
        Ok(Some(StagingRootEdit::new(predecessor.clone(), edit.next)))
    }

    /// Clears pending stock at the restore marker and records each released manifest under that marker.
    pub async fn settle_restore(
        &self, root: &StagingRoot, marker: u64, cap: u64, decided_at: Timestamp,
    ) -> Result<Option<StagingRootEdit>> {
        let Some(directory) = root.directory() else { return Ok(None); };
        let mut manifests = BTreeMap::<Vec<u8>, BTreeMap<PartKey, StagingPartRef>>::new();
        let mut affected = BTreeMap::new();
        rtdb_cow_tree::visit(self.pages, directory, Vec::new()..publication::directory_end(), self.memory, |row| {
            let (receipt_key, address) = parse_entry(&row.key)?;
            let part = StagingPartRef::decode(&row.value)?;
            accumulate_release(&mut affected, receipt_key, &row.key, &address, &part)?;
            manifests.entry(receipt_key.to_vec()).or_default().insert(address, part);
            Ok(true)
        }).await?;
        let mut released_total = 0u64;
        let mut records = Vec::with_capacity(affected.len());
        for (key, released) in affected {
            let parts = manifests.remove(&key).ok_or_else(|| invalid("A restore release has no manifest"))?;
            let release = release_fact(manifest(&parts), released, marker, decided_at, StagingDisposition::Restored { cap })?;
            released_total = directory_step::restore_released_step(released_total, released).ok_or_else(exhausted)?;
            records.push((key, release));
        }
        let records = directory_step::restore_records(released_total, root.charged_bytes(), records)
            .ok_or_else(|| invalid("A restore release does not account for the full staging balance"))?;
        let ledger = self.record_releases(root, records).await?;
        Ok(Some(StagingRootEdit::new(root.clone(), StagingRoot::EMPTY.with_releases(ledger))))
    }

    /// Opaque directory keys indexed under a unit digest at the held root.
    pub async fn part_keys_for_unit(&self, root: &StagingRoot, unit: KeyId) -> Result<Vec<Vec<u8>>> {
        let Some(custody) = root.unit_custody() else { return Ok(Vec::new()); };
        let mut keys = Vec::new();
        rtdb_cow_tree::visit(self.pages, custody, staging_range(&unit.0), self.memory, |row| {
            keys.push(unit_custody_address(unit, &row.key, &row.value)
                .ok_or_else(|| invalid("Invalid staging-custody entry"))?);
            Ok(true)
        }).await?;
        Ok(keys)
    }

    async fn edit(
        &self, root: &StagingRoot, edits: Vec<Edit>, custody_edits: Vec<Edit>, charge: u64, releases: Option<RootRef>,
    ) -> Result<StagingRootEdit> {
        let directory = rtdb_cow_tree::apply(self.pages, root.directory(), edits, self.memory).await?;
        let custody = rtdb_cow_tree::apply(self.pages, root.unit_custody(), custody_edits, self.memory).await?;
        let next = StagingRoot::new(directory, charge, releases, custody)?;
        Ok(StagingRootEdit::new(root.clone(), next))
    }

    async fn leaf(&self, root: &StagingRoot, key: &[u8]) -> Result<Option<StagingPartRef>> {
        let Some(directory) = root.directory() else { return Ok(None); };
        let rows = rtdb_cow_tree::scan(self.pages, directory, exact_key_range(key), self.memory).await?;
        rows.first().map(|row| StagingPartRef::decode(&row.value)).transpose()
    }

    async fn read_body(&self, part: &StagingPartRef) -> Result<Part> {
        let body = part.open_body(self.pages, self.memory).await?;
        let decoded = Part::decode(&body).map_err(|_| invalid("A staged part body does not decode"))?;
        if &decoded.units() != part.units() {
            return Err(invalid("The staged part body differs from its unit custody"));
        }
        Ok(decoded)
    }
}

/// A Stage or a closure can form the same manifest without retaining every leaf in the map.
trait ManifestPart {
    fn commitment(&self) -> &Digest;
}

impl ManifestPart for StagingPartRef {
    fn commitment(&self) -> &Digest { &self.digest }
}

impl ManifestPart for Digest {
    fn commitment(&self) -> &Digest { self }
}

fn manifest(parts: &BTreeMap<PartKey, impl ManifestPart>) -> Digest {
    publication::manifest_digest(parts.iter().map(|(key, part)| (key, part.commitment())))
}

fn check_publish_rights(visibility: &DecisionScope, parts: &[Part], tail: Option<&Part>) -> Result<()> {
    // A part was admitted with the rights of its Stage. This answer is given under those of the Publish.
    if !directory_step::publish_allowed(visibility.row_answers() == RowAnswers::Refused, parts.iter().chain(tail).any(Part::reads_rows)) {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "The publication reads stored rows, and its caller may not read this database"));
    }
    Ok(())
}

fn manifest_lease(parts: &BTreeMap<PartKey, StagingPartRef>) -> Result<Option<Timestamp>> {
    let earliest = parts.values().filter_map(|part| part.lease_until).min();
    if earliest.is_some() && parts.values().any(|part| part.lease_until.is_none()) {
        return Err(moved(PublicationMoveCause::Lease));
    }
    Ok(earliest)
}

fn custody_edits(address: &[u8], previous: &BTreeSet<KeyId>, next: &BTreeSet<KeyId>) -> Vec<Edit> {
    // The fixed-width unit digest leads every key, so merging in KeyId order gives the tree's edit order.
    let insert = |unit: &KeyId| Edit::Put(Row { key: custody_key(*unit, address), value: Vec::new() });
    let mut edits = Vec::with_capacity(previous.len().abs_diff(next.len()));
    let mut incoming = next.iter().peekable();
    for unit in previous {
        while let Some(added) = incoming.next_if(|&new| new < unit) {
            edits.push(insert(added));
        }
        if incoming.next_if_eq(&unit).is_none() {
            edits.push(Edit::Delete(custody_key(*unit, address)));
        }
    }
    edits.extend(incoming.map(insert));
    edits
}

fn admitted_lease(lease: Option<publication::StageLease>) -> Result<Timestamp> {
    use publication::StageLease;
    match lease {
        Some(StageLease::Admitted { until, witnessed_upper }) => directory_step::admitted_until(witnessed_upper.0, until.0),
        Some(StageLease::Requested { .. }) | None => None,
    }.map(Timestamp).ok_or_else(|| invalid("The part's lease was not admitted"))
}

fn check_part_name(address: &PartKey) -> Result<()> {
    if !directory_step::part_name_len_valid(address.name.len(), rtdb_schema::model::MAX_KEY_BYTES) {
        return Err(invalid("A stage part name is outside its bounds"));
    }
    Ok(())
}

fn checked_release(row: &Row, key: &[u8], position: u64) -> Result<StagingRelease> {
    let invalid = || rtdb_tx_contract::ledger::retry_unverifiable(position);
    let release = StagingRelease::decode(&row.value).map_err(|_| invalid())?;
    if row.key != release_key(key, release) { return Err(invalid()); }
    Ok(release)
}

fn release_slot_params(slot: ReleaseSlot) -> (bool, usize) {
    let by_caller = matches!(slot, ReleaseSlot::Abandon);
    (by_caller, directory_step::release_slot_named_bytes(by_caller, size_of::<Digest>()))
}

fn release_scan_end(prefix: &[u8], named: usize) -> Result<Vec<u8>> {
    let target_len = directory_step::release_scan_end_len(prefix.len(), named).ok_or_else(exhausted)?;
    let mut end = Vec::with_capacity(target_len);
    end.extend_from_slice(prefix);
    end.resize(target_len, u8::MAX);
    Ok(end)
}

fn exact_key_range(key: &[u8]) -> std::ops::Range<Vec<u8>> {
    let mut end = Vec::with_capacity(key.len().saturating_add(1));
    end.extend_from_slice(key);
    end.push(0);
    key.to_vec()..end
}

fn release_position_suffix(row_key: &[u8], receipt: &[u8], by_caller: bool, named: usize) -> Result<[u8; 8]> {
    row_key.strip_prefix(&[directory_step::release_slot_prefix_tag(by_caller)])
        .and_then(|bytes| bytes.strip_prefix(receipt))
        .and_then(|bytes| bytes.get(named..))
        .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
        .ok_or_else(|| invalid("A staging release has an invalid ledger address"))
}

fn release_fact(
    manifest: Digest, released_bytes: u64, position: u64, decided_at: Timestamp, disposition: StagingDisposition,
) -> Result<StagingRelease> {
    if !directory_step::release_fact_nonzero(released_bytes) {
        return Err(invalid("A release removed no staged stock"));
    }
    let released_bytes = NonZeroU64::new(released_bytes).ok_or_else(|| invalid("A release removed no staged stock"))?;
    Ok(StagingRelease { manifest, released_bytes, position, decided_at, disposition })
}

fn stored_charge(address: &PartKey, key: &[u8], part: &StagingPartRef) -> Option<u64> {
    part_charge(address, key, part.body_bytes, part.units().len(), part.extension_bytes()?)
}

fn accumulate_release(
    affected: &mut BTreeMap<Vec<u8>, u64>, receipt_key: &[u8], key: &[u8], address: &PartKey, part: &StagingPartRef,
) -> Result<()> {
    let charge = stored_charge(address, key, part).ok_or_else(exhausted)?;
    let total = affected.entry(receipt_key.to_vec()).or_default();
    *total = total.checked_add(charge).ok_or_else(exhausted)?;
    Ok(())
}

fn release_prefix(key: &[u8], slot: ReleaseSlot) -> Vec<u8> {
    let (by_caller, named) = release_slot_params(slot);
    let mut address = Vec::with_capacity(key.len().saturating_add(1 + named + size_of::<u64>()));
    address.push(directory_step::release_slot_prefix_tag(by_caller));
    address.extend_from_slice(key);
    address
}

fn release_key(key: &[u8], release: StagingRelease) -> Vec<u8> {
    let mut key = if directory_step::release_disposition_is_abandon(matches!(release.disposition, StagingDisposition::Abandoned)) {
        release_prefix(key, ReleaseSlot::Abandon)
    } else {
        let mut key = release_prefix(key, ReleaseSlot::Discard);
        key.extend_from_slice(&release.manifest);
        key
    };
    key.extend_from_slice(&(!release.position).to_be_bytes());
    key
}

const RELEASE_RETIREMENT: u8 = 2;

fn release_retirement_key(position: u64, primary: &[u8]) -> Vec<u8> {
    let cap = directory_step::release_retirement_key_len(primary.len()).unwrap_or(9);
    let mut key = Vec::with_capacity(cap);
    key.push(RELEASE_RETIREMENT);
    key.extend_from_slice(&position.to_be_bytes());
    key.extend_from_slice(primary);
    key
}

fn entry_key(id: &PublicationId, address: &PartKey) -> Vec<u8> {
    address.encode_entry(id.receipt_key())
}

fn parse_entry(key: &[u8]) -> Result<(&[u8], PartKey)> {
    publication::parse_entry(key, rtdb_schema::model::MAX_KEY_BYTES)
        .ok_or_else(|| invalid("A staged part key is malformed"))
}

fn exhausted() -> Anomaly {
    Anomaly::from_code(crate::errors::STAGING_EXHAUSTED, "The staging stock has insufficient bytes")
}

fn stock_refusal(refusal: Refusal) -> Anomaly {
    match refusal {
        Refusal::Overdrawn => invalid("The part exceeds its staging balance"),
        Refusal::Exhausted => exhausted(),
    }
}

fn moved(cause: PublicationMoveCause) -> Anomaly {
    let message = match cause {
        PublicationMoveCause::Manifest => "The published manifest or staged part moved",
        PublicationMoveCause::Placement => "A staged part no longer matches its placement",
        PublicationMoveCause::Lease => "A staged lease has lapsed or the legs have inconsistent leases",
        PublicationMoveCause::Root => "The staged-publication directory moved",
    };
    Anomaly::publication_moved(cause, message)
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_cow_tree::PackedPageStore;
    use rtdb_storage_encoding::{coord::{DatabaseId, LogId}};
    use rtdb_tx_derive::publication::PartCell;
    use rtdb_domain::cell::Cell;
    use rtdb_domain::retry_identity::RetryIdentity;

    fn with_staging(root: &StagingRoot) -> DbHead {
        let edit = StagingRootEdit::new(StagingRoot::EMPTY, root.clone());
        let section = rtdb_storage_encoding::schema::Framed::encode(&edit).unwrap();
        DbHead::genesis([1; 16]).fold_control(&section, 8).unwrap()
    }

    /// What the lease of a part adds to its charge.
    const LEASE_BYTES: u64 = 9;

    #[test]
    fn custody_edits_are_the_ordered_difference_even_when_the_sets_interleave() {
        let address = [0xff, 0, 0x80];
        let units = [0, 1, 0x80, 0xff].map(|byte| KeyId([byte; 32]));
        let set = |mask: u8| units.iter().enumerate()
            .filter_map(|(i, unit)| (mask & (1 << i) != 0).then_some(*unit))
            .collect::<BTreeSet<_>>();
        for before in 0..16 {
            for after in 0..16 {
                let (old, new) = (set(before), set(after));
                let actual = custody_edits(&address, &old, &new).into_iter().map(|edit| match edit {
                    Edit::Delete(key) => (key, false),
                    Edit::Put(row) => {
                        assert!(row.value.is_empty());
                        (row.key, true)
                    }
                }).collect::<Vec<_>>();
                let expected = old.symmetric_difference(&new)
                    .map(|unit| (custody_key(*unit, &address), new.contains(unit))).collect::<Vec<_>>();
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn a_custody_interval_selects_one_unit_and_keeps_the_whole_address() {
        let held = KeyId([0xff; 32]);
        let other = KeyId([0xfe; 32]);
        let part = [0xff, 0, 0x80];
        let row = custody_key(held, &part);
        assert!(staging_range(&held.0).contains(&row));
        assert!(!staging_range(&other.0).contains(&row));
        assert_eq!(unit_custody_address(held, &row, &[]), Some(part.to_vec()));
        assert_eq!(unit_custody_address(other, &row, &[]), None);
        assert_eq!(unit_custody_address(held, &row, &[1]), None);
        assert_eq!(unit_custody_address(held, &custody_key(held, &[]), &[]), None);
    }

    #[test]
    fn directory_addresses_require_a_nonzero_derived_digest_and_an_exact_separator() {
        let address = PartKey { cell: PartCell::at(Cell::At(7)), name: vec![0, 0xff] };
        for key in [RetryIdentity::perpetual_digest([0xff; 32]).unwrap(),
                    RetryIdentity::bounded(Timestamp::MAX, [0xff; 32]).unwrap()] {
            let len = key.as_bytes().len();
            let mut raw = address.encode_entry(key.clone());
            assert!(raw < publication::directory_end());
            assert_eq!(parse_entry(&raw).unwrap(), (key.as_bytes(), address.clone()));
            raw[len] = 1;
            assert!(parse_entry(&raw).is_err());
            raw[len] = 0;
            raw[len - 32..len].fill(0);
            assert!(parse_entry(&raw).is_err());
        }
    }

    #[test]
    fn release_ranges_keep_the_slot_receipt_and_complete_position() {
        for identity in [RetryIdentity::perpetual_digest([0xff; 32]).unwrap(), RetryIdentity::bounded(Timestamp::MAX, [0xff; 32]).unwrap()] {
            let receipt = identity.as_bytes();
            for (slot, disposition) in [(ReleaseSlot::Abandon, StagingDisposition::Abandoned), (ReleaseSlot::Discard, StagingDisposition::Erased)] {
                let (by_caller, named) = release_slot_params(slot);
                let prefix = release_prefix(receipt, slot);
                let end = release_scan_end(&prefix, named).unwrap();
                for position in [0, 1, u64::MAX] {
                    let release = release_fact([0xff; 32], 1, position, Timestamp(20), disposition).unwrap();
                    let mut key = release_key(receipt, release);
                    assert!(key.starts_with(&prefix) && key < end);
                    assert!(prefix.capacity() >= key.len());
                    let exact = exact_key_range(&key);
                    assert!(exact.contains(&key));
                    assert_eq!(release_position_suffix(&key, receipt, by_caller, named).unwrap(), (!position).to_be_bytes());
                    assert!(release_position_suffix(&key, receipt, !by_caller, named).is_err());
                    assert!(release_position_suffix(&key, &receipt[1..], by_caller, named).is_err());
                    key.push(0);
                    assert!(!exact.contains(&key));
                    assert!(release_position_suffix(&key, receipt, by_caller, named).is_err());
                }
            }
        }
    }

    #[tokio::test]
    async fn staging_release_retirement_is_bounded_and_stops_before_the_history_floor() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let releases = [1u8, 2, 3, 4].map(|position| {
            let id = PublicationId { database: LogId::of(DatabaseId([1; 16])), principal: [1; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([position; 16]).unwrap() };
            let key = id.receipt_key().into_bytes();
            let release = release_fact([position; 32], 10, u64::from(position),
                Timestamp(i64::from(position) * 10), StagingDisposition::Abandoned).unwrap();
            (key, release)
        });
        let root = StagingRoot::EMPTY.with_releases(directory.record_releases(&StagingRoot::EMPTY, releases.clone()).await.unwrap());
        let retention = std::time::Duration::from_micros(10);

        let lookup = |position: usize| {
            let (key, release) = &releases[position - 1];
            let primary = release_key(key, *release);
            (primary.clone(), release_retirement_key(release.position, &primary))
        };
        let check = |root: StagingRoot, remaining: Vec<usize>| {
            let pages = &pages;
            let memory = &memory;
            async move {
                let ledger = root.release_ledger().unwrap();
                let rows = rtdb_cow_tree::scan(pages, ledger, vec![0]..vec![RELEASE_RETIREMENT + 1], memory).await.unwrap();
                let actual = rows.into_iter().map(|row| row.key).collect::<BTreeSet<_>>();
                let expected: BTreeSet<_> = remaining.into_iter().flat_map(|position| {
                    let (primary, index) = lookup(position);
                    [primary, index]
                }).collect();
                assert_eq!(actual, expected);
            }
        };

        let head = with_staging(&root).witnessed(Timestamp(35));
        let first = directory.retire_releases_before(&head, 4, retention, 1).await.unwrap().unwrap();
        let first = first.apply(&root).unwrap();
        check(first.clone(), vec![2, 3, 4]).await;
        let head = with_staging(&first).witnessed(Timestamp(35));
        let second = directory.retire_releases_before(&head, 4, retention, 8).await.unwrap().unwrap();
        let second = second.apply(&first).unwrap();
        check(second.clone(), vec![3, 4]).await;

        let head = with_staging(&second).witnessed(Timestamp(100));
        let last = directory.retire_releases_before(&head, 4, retention, 8).await.unwrap().unwrap();
        let last = last.apply(&second).unwrap();
        check(last.clone(), vec![4]).await;
        let head = with_staging(&last).witnessed(Timestamp(100));
        assert!(directory.retire_releases_before(&head, 4, retention, 8).await.unwrap().is_none());

        let head = with_staging(&root).witnessed(Timestamp(100));
        let batch = directory.retire_releases_before(&head, 4, retention, 8).await.unwrap().unwrap();
        check(batch.apply(&root).unwrap(), vec![4]).await;
    }

    #[tokio::test]
    async fn retirement_reads_back_every_release_key_as_it_is_written() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        for identity in [RetryIdentity::perpetual([3; 16]).unwrap(), RetryIdentity::bounded(Timestamp(500), [3; 16]).unwrap()] {
            for disposition in [StagingDisposition::Abandoned, StagingDisposition::Erased, StagingDisposition::Restored { cap: 1 },
                StagingDisposition::Lapsed] {
                let key = rtdb_submit::submit::receipt_key(&[1; 32], &identity);
                let release = release_fact([7; 32], 10, 2, Timestamp(20), disposition).unwrap();
                let ledger = directory.record_releases(&StagingRoot::EMPTY, [(key.into_bytes(), release)]).await.unwrap();
                let root = StagingRoot::EMPTY.with_releases(ledger);
                let head = with_staging(&root).witnessed(Timestamp(100));
                let edit = directory.retire_releases_before(&head, 3, std::time::Duration::from_micros(10), 8).await
                    .unwrap_or_else(|error| panic!("{identity:?} {disposition:?}: {error:?}")).unwrap();
                let rows = match edit.apply(&root).unwrap().release_ledger() {
                    Some(ledger) => rtdb_cow_tree::scan(&pages, ledger, vec![0]..vec![u8::MAX], &memory).await.unwrap().len(),
                    None => 0,
                };
                assert_eq!(rows, 0, "{identity:?} {disposition:?}");
            }
        }
    }

    #[tokio::test]
    async fn lease_cutoff_uses_the_earlier_held_and_proposed_deadline() {
        use rtdb_tx_derive::publication::StageLease;

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let key = PartKey { cell: PartCell::HOME, name: vec![4] };
        let body = |until| Part::new(Vec::new(), Vec::new()).unwrap()
            .with_stage_lease(Some(StageLease::Admitted { until: Timestamp(until), witnessed_upper: Timestamp(10) }));
        let (_, edit) = directory.stage(&StagingRoot::EMPTY, &id, key.clone(), None, body(40), 4096).await.unwrap();
        let held = edit.unwrap().next;
        assert_eq!(directory.stage_lease_cutoff(&StagingRoot::EMPTY, &id, &key, Timestamp(60)).await.unwrap(), Timestamp(60));
        assert_eq!(directory.stage_lease_cutoff(&held, &id, &key, Timestamp(60)).await.unwrap(), Timestamp(40));
        assert_eq!(directory.stage_lease_cutoff(&held, &id, &key, Timestamp(20)).await.unwrap(), Timestamp(20));
        let unleased = PreparedStagePart::new(StoredPartBody::seal(Part::new(Vec::new(), Vec::new()).unwrap()).unwrap(), [6; 32]);
        assert!(directory.stage(&held, &id, key, None, unleased, 4096).await.is_err(), "no part is held without an end");
    }

    fn staged_body(units: std::collections::BTreeSet<Vec<u8>>) -> Part {
        use rtdb_schema::model::TableName;
        use rtdb_submit::submit::{Mutation, PutRow};
        Part::new(Vec::new(), vec![Mutation::Put {
            table: TableName::new("app", "counts").unwrap(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: vec![5], suffix: vec![6] }, units, valid_from: None, valid_to: None,
                expires: None, columns: Default::default(),
            },
        }]).unwrap()
    }

    #[tokio::test]
    async fn renewing_one_leaf_keeps_the_held_commitment_and_checks_its_siblings() {
        use rtdb_tx_derive::publication::StageLease;

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: RetryIdentity::perpetual([3; 16]).unwrap() };
        let address = |name| PartKey { cell: PartCell::HOME, name: vec![name] };
        let body = |name, until| staged_body([vec![name; 8]].into())
            .with_stage_lease(Some(StageLease::Admitted { until: Timestamp(until), witnessed_upper: Timestamp(10) }));
        let mut root = StagingRoot::EMPTY;
        assert!(!directory.holds(&root, &id).await.unwrap());
        for name in [3, 1, 2] {
            let (staged, edit) = directory.stage(&root, &id, address(name), None, body(name, 40), 8192).await.unwrap();
            root = edit.unwrap().next;
            assert_eq!(staged.manifest, manifest(&directory.entries(&root, &id).await.unwrap()));
        }
        assert!(directory.holds(&root, &id).await.unwrap());
        let mut expected = directory.entries(&root, &id).await.unwrap();
        let digest = expected[&address(2)].digest;
        let renewal = PreparedStagePart::held(body(2, 60), [0xff; 32]);
        let (staged, edit) = directory.stage(&root, &id, address(2), Some(digest), renewal, 0).await.unwrap();
        let renewed = edit.unwrap().apply(&root).unwrap();
        assert_eq!(staged, StagedPart { part: digest, manifest: manifest(&expected) });
        assert_eq!(directory.entries(&root, &id).await.unwrap(), expected);
        expected.get_mut(&address(2)).unwrap().lease_until = Some(Timestamp(60));
        assert_eq!(directory.entries(&renewed, &id).await.unwrap(), expected);
        assert_eq!(renewed.charged_bytes(), root.charged_bytes());
        assert_eq!(renewed.unit_custody(), root.unit_custody());

        let bad = Edit::Put(Row { key: entry_key(&id, &address(3)), value: vec![0] });
        let corrupt = directory.edit(&renewed, vec![bad], Vec::new(), renewed.charged_bytes(), None).await.unwrap().next;
        let error = directory.holds(&corrupt, &id).await.unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::INVALID_SECTION);
        let error = directory.stage(&corrupt, &id, address(2), None, body(2, 60), 8192).await.unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::INVALID_SECTION);
    }

    #[tokio::test]
    async fn staged_unit_custody_follows_acknowledged_replacement_and_release() {

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let key = PartKey { cell: PartCell::HOME, name: vec![4] };
        let body = |unit: &[u8]| staged_body([unit.to_vec()].into());
        for retry in [RetryIdentity::perpetual([3; 16]).unwrap(), RetryIdentity::bounded(Timestamp(500), [3; 16]).unwrap()] {
            let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: retry };
            let before = StagingRoot::EMPTY;
            let old = KeyId::of(b"old-unit");
            let new = KeyId::of(b"new-unit");
            let entry = entry_key(&id, &key);
            let body_bytes = body(b"old-unit").encode().len() as u64;
            let address = key.cell.encode().len() + key.name.len();
            let charge = body_bytes + (address + old.0.len() + custody_key(old, &entry).len()) as u64
                + 75 * body_bytes.div_ceil(65536) + LEASE_BYTES;
            let short = directory.stage(&before, &id, key.clone(), None, body(b"old-unit"), charge - 1).await.unwrap_err();
            assert_eq!(short.code, crate::errors::STAGING_EXHAUSTED);
            let (first, stage) = directory.stage(&before, &id, key.clone(), None, body(b"old-unit"), charge).await.unwrap();
            let stage = stage.unwrap();
            assert_eq!(stage.next.charged_bytes(), charge);
            assert!(directory.part_keys_for_unit(&before, old).await.unwrap().is_empty());
            assert_eq!(directory.part_keys_for_unit(&stage.next, old).await.unwrap(), [entry.clone()]);
            let (second, replacement) = directory.stage(
                &stage.next, &id, key.clone(), Some(first.part), body(b"new-unit"), charge
            ).await.unwrap();
            let held = replacement.unwrap().next;
            assert!(directory.part_keys_for_unit(&held, old).await.unwrap().is_empty());
            assert_eq!(directory.part_keys_for_unit(&held, new).await.unwrap(), [entry]);
            let custody = ObjectKey::new(held.unit_custody().unwrap().object_key()).unwrap();
            assert!(held.reachable_objects(&pages).await.unwrap().contains(&custody));
            let restored = directory.settle_restore(&held, 5, 1, Timestamp(1)).await.unwrap().unwrap();
            assert_eq!(restored.next.charged_bytes(), 0);
            let erased = directory.settle_erased_units(&held, &held, &[new].into(), 5, Timestamp(1)).await.unwrap().unwrap();
            assert_eq!(erased.next.charged_bytes(), 0);
            let (released, abandoned) = directory.abandon(&held, &id, second.manifest, 5, Timestamp(1)).await.unwrap();
            assert_eq!(released, charge);
            let settled = abandoned.next;
            assert!(settled.unit_custody().is_none());
            assert!(!settled.reachable_objects(&pages).await.unwrap().contains(&custody));
        }
    }

    /// SHARD-v2 R53, R37: a staging hold intersects the erase's units. An unrelated staged part holds no receipt; a part
    /// carrying the erase's unit does, until it is replaced or released. (Unrun; fixtures follow the test above.)
    #[tokio::test]
    async fn only_a_staged_part_carrying_the_erases_unit_holds_its_receipt() {

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let key = PartKey { cell: PartCell::HOME, name: vec![4] };
        let body = |unit: &[u8]| staged_body([unit.to_vec()].into());
        let (_, stage) = directory.stage(&StagingRoot::EMPTY, &id, key, None, body(b"carried"), 1024).await.unwrap();
        let held = stage.unwrap().next;
        let carried = BTreeSet::from([KeyId::of(b"carried")]);
        let unrelated = BTreeSet::from([KeyId::of(b"unrelated")]);
        assert!(held.carries_units(&pages, &memory, &carried).await.unwrap(), "a part carrying the erase's unit holds its receipt");
        assert!(!held.carries_units(&pages, &memory, &unrelated).await.unwrap(), "an unrelated staged part holds nothing");
        assert!(!StagingRoot::EMPTY.carries_units(&pages, &memory, &carried).await.unwrap());
    }

    #[tokio::test]
    async fn scoped_erase_retires_each_staged_part_once_without_opening_its_payload() {

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let target = PartKey { cell: PartCell::HOME, name: vec![4] };
        let unrelated = PartKey { cell: PartCell::HOME, name: vec![5] };
        let body = staged_body;
        let (_, edit) = directory.stage(&StagingRoot::EMPTY, &id, unrelated.clone(), None, body([b"kept".to_vec()].into()), 4096).await.unwrap();
        let kept = edit.unwrap().next;
        let (staged, edit) = directory.stage(&kept, &id, target.clone(), None, body(
            [b"first".to_vec(), b"second".to_vec(), b"also-indexed".to_vec()].into(),
        ), 4096).await.unwrap();
        let root = edit.unwrap().next;
        let target = directory.entries(&root, &id).await.unwrap().remove(&target).unwrap();
        let inventory = target.reachable_pages(&pages).await.unwrap();
        assert_eq!(target.digest, staged.part);
        assert!(!inventory.is_empty());
        drop(directory);
        let mut bytes = pages.into_bytes();
        for page in &inventory {
            let start = page.address.sequence as usize;
            bytes[start..start + page.length as usize].fill(0);
        }
        let pages = PackedPageStore::from_bytes(bytes);
        let directory = Directory::new(&pages, &memory);
        assert!(target.open_body(&pages, &memory).await.is_err());

        let closed = [KeyId::of(b"first"), KeyId::of(b"second")].into();
        let removal = directory.settle_erased_units(&root, &root, &closed, 6, Timestamp(10)).await.unwrap().unwrap();
        assert_eq!(removal.predecessor, root);
        let next = removal.next;
        let head = with_staging(&next);
        let release = directory.release_for(&head, &id, ReleaseSlot::Discard, std::time::Duration::from_secs(1))
            .await.unwrap().unwrap();
        assert_eq!(release.disposition, StagingDisposition::Erased);
        assert_eq!(release.position, 6);
        // The release row holds the acknowledged manifest and not the salt a guess of the erased body needs.
        assert_eq!(release.manifest, staged.manifest);
        assert!(!release.encode().windows(32).any(|bytes| bytes == target.salt));
        assert_eq!(release.released_bytes.get(), root.charged_bytes());
        assert_eq!(next.charged_bytes(), 0);
        assert!(directory.entries(&next, &id).await.unwrap().is_empty(), "no Publish may apply {unrelated:?} without the erased part");
        assert!(directory.part_keys_for_unit(&next, KeyId::of(b"also-indexed")).await.unwrap().is_empty());
        assert!(directory.settle_erased_units(&next, &next, &closed, 7, Timestamp(11)).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn lapsing_several_manifests_releases_every_part_under_its_own_receipt() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let mut root = StagingRoot::EMPTY;
        let mut expected = Vec::new();
        for (width, key) in [
            (2, RetryIdentity::bounded(Timestamp(500), [9; 16]).unwrap()),
            (8, RetryIdentity::perpetual([7; 16]).unwrap()),
        ] {
            let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key };
            let before = root.charged_bytes();
            let mut last = None;
            for (cell, name) in [(PartCell::at(Cell::At(7)), 1), (PartCell::HOME, 2), (PartCell::HOME, 1)] {
                let address = PartKey { cell, name: vec![name, 0, 0xff] };
                let body = staged_body([vec![name], vec![3; width]].into());
                let (staged, edit) = directory.stage(&root, &id, address, None, body, 1 << 20).await.unwrap();
                root = edit.unwrap().next;
                last = Some(staged.manifest);
            }
            expected.push((id, last.unwrap(), root.charged_bytes() - before));
        }
        let (released, edit) = directory.discard_lapsed(&root, 6, Timestamp(40_000_000), |_| true).await.unwrap().unwrap();
        assert_eq!(released, root.charged_bytes());
        let next = edit.apply(&root).unwrap();
        assert!(next.directory().is_none() && next.unit_custody().is_none());
        let head = with_staging(&next);
        for (id, manifest, charge) in expected {
            let release = directory.release_for(&head, &id, ReleaseSlot::Discard, std::time::Duration::from_secs(60)).await.unwrap().unwrap();
            assert_eq!(release.disposition, StagingDisposition::Lapsed);
            assert_eq!((release.manifest, release.released_bytes.get()), (manifest, charge));
        }
    }

    #[tokio::test]
    async fn scoped_erase_rejects_a_custody_entry_that_names_an_unrelated_part() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let address = PartKey { cell: PartCell::HOME, name: vec![4] };
        let part = Part::new(Vec::new(), Vec::new()).unwrap();
        let (_, edit) = directory.stage(&StagingRoot::EMPTY, &id, address.clone(), None, part, 4096).await.unwrap();
        let root = edit.unwrap().next;
        let unit = KeyId::of(b"unrelated");
        let forged = directory.edit(&root, Vec::new(), vec![Edit::Put(Row {
            key: custody_key(unit, &entry_key(&id, &address)), value: Vec::new(),
        })], root.charged_bytes(), None).await.unwrap().next;
        let error = directory.settle_erased_units(&forged, &forged, &[unit].into(), 6, Timestamp(10)).await.unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::INVALID_SECTION);
    }

    #[tokio::test]
    async fn staged_replacement_and_abandon_replay_at_their_exact_roots() {
        use rtdb_submit::submit::Mutation;
        use rtdb_storage_encoding::schema::Framed;

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let key = PartKey { cell: PartCell::HOME, name: vec![5] };
        let body = |tag| Part::new(Vec::new(), vec![Mutation::SetGlobal { key: vec![tag], value_digest: [tag; 32] }]).unwrap();
        let limit = (body(5).encode().len() + key.cell.encode().len() + key.name.len()) as u64 + LEASE_BYTES;
        let (first, edit) = directory.stage(&StagingRoot::EMPTY, &id, key.clone(), None, body(5), limit).await.unwrap();
        let edit = Framed::encode(&edit.unwrap()).unwrap().decode::<StagingRootEdit>().unwrap();
        let held = edit.apply(&StagingRoot::EMPTY).unwrap();
        assert_eq!(held.charged_bytes(), limit);
        assert_eq!(directory.stage(&held, &id, key.clone(), None, body(5), 0).await.unwrap(), (first, None));
        // A retry draws its own salt and still finds the held part. The same body staged anew commits to other digests.
        let redrawn = PreparedStagePart::held(body(5), [7; 32]);
        assert_eq!(directory.stage(&held, &id, key.clone(), None, redrawn, 0).await.unwrap(), (first, None));
        let anew = PreparedStagePart::held(body(5), [7; 32]);
        let (anew, _) = directory.stage(&StagingRoot::EMPTY, &id, key.clone(), None, anew, limit).await.unwrap();
        assert!(anew.part != first.part && anew.manifest != first.manifest);
        let stale = directory.stage(&held, &id, key.clone(), None, body(6), limit).await.unwrap_err();
        assert_eq!(stale.code, moved(PublicationMoveCause::Manifest).code);
        let other = PublicationId { key: rtdb_domain::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap(), ..id.clone() };
        let full = directory.stage(&held, &other, key.clone(), None, body(6), limit).await.unwrap_err();
        assert_eq!(full.code, crate::errors::STAGING_EXHAUSTED);

        // A lower limit still permits replacing the exact held contribution.
        let (second, edit) = directory.stage(&held, &id, key, Some(first.part), body(6), 0).await.unwrap();
        let edit = Framed::encode(&edit.unwrap()).unwrap().decode::<StagingRootEdit>().unwrap();
        assert!(edit.clone().apply(&StagingRoot::EMPTY).is_err());
        let replaced = edit.apply(&held).unwrap();
        assert_eq!(replaced.charged_bytes(), limit);
        assert_ne!(second.manifest, first.manifest);
        let stale = directory.abandon(&replaced, &id, first.manifest, 5, Timestamp(1)).await.unwrap_err();
        assert_eq!(stale.code, moved(PublicationMoveCause::Manifest).code);

        let (released, edit) = directory.abandon(&replaced, &id, second.manifest, 5, Timestamp(1)).await.unwrap();
        assert_eq!(released, limit);
        let edit = Framed::encode(&edit).unwrap().decode::<StagingRootEdit>().unwrap();
        let abandoned = edit.clone().apply(&replaced).unwrap();
        assert!(edit.apply(&abandoned).is_err());
        assert_eq!(abandoned.charged_bytes(), 0);
        let head = with_staging(&abandoned);
        let release = directory.release_for(&head, &id, ReleaseSlot::Abandon, std::time::Duration::from_secs(1)).await.unwrap().unwrap();
        assert_eq!(release.released_bytes.get(), limit);
        assert_eq!(release.manifest, second.manifest);
        assert_eq!(release.position, 5);
    }

    #[tokio::test]
    async fn rooted_publication_assembles_parts_in_manifest_order_before_the_tail() {
        use rtdb_submit::submit::Guard;

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let observe = |tag| Guard::Witnessed { sealed: vec![tag; 32] };
        let mut root = StagingRoot::EMPTY;
        let mut last_manifest = [0; 32];
        for (cell, name, tag) in [(PartCell::at(Cell::At(1)), 1, 3), (PartCell::HOME, 2, 2), (PartCell::HOME, 1, 1)] {
            let key = PartKey { cell, name: vec![name] };
            let body = Part::new(vec![observe(tag)], Vec::new()).unwrap();
            let (staged, edit) = directory.stage(&root, &id, key, None, body, 8192).await.unwrap();
            root = edit.unwrap().apply(&root).unwrap();
            last_manifest = staged.manifest;
        }
        let store = rtdb_unit_store::memory::writer();
        let head = rtdb_tx::transact::HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let tail = Part::new(vec![observe(4)], Vec::new()).unwrap();
        let write = directory.prepare_publish::<(), ()>(&root, &id, last_manifest, Some(&tail), None,
            DecisionScope::unrestricted(), head.snapshot(), 1).await.unwrap();
        let (principal, submit) = write.adapter_submit().unwrap();
        assert_eq!(*principal, id.principal);
        assert_eq!(submit.guards, [observe(1), observe(2), observe(3), observe(4)]);
    }

    #[tokio::test]
    async fn a_publish_needs_read_for_the_parts_that_were_staged_with_it() {
        use rtdb_submit::submit::Guard;

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let store = rtdb_unit_store::memory::writer();
        let head = rtdb_tx::transact::HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let write_only = || DecisionScope::unrestricted().with_row_answers(RowAnswers::Refused);
        let observe = Guard::Witnessed { sealed: vec![4; 32] };
        for (guards, reads) in [(Vec::new(), false), (vec![observe], true)] {
            let part = Part::new(guards, Vec::new()).unwrap();
            let key = PartKey { cell: PartCell::HOME, name: vec![1] };
            let (staged, edit) = directory.stage(&StagingRoot::EMPTY, &id, key, None, part, 8192).await.unwrap();
            let root = edit.unwrap().next;
            let refused = directory.prepare_publish::<(), ()>(&root, &id, staged.manifest, None, None, write_only(), head.snapshot(), 1).await.err();
            assert_eq!(refused.is_some_and(|error| error.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied))), reads);
            assert!(directory.prepare_publish::<(), ()>(&root, &id, staged.manifest, None, None,
                DecisionScope::unrestricted(), head.snapshot(), 1).await.is_ok());
        }
    }

    #[tokio::test]
    async fn publication_directory_recovers_the_manifest_and_releases_only_its_parts() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap() };
        let directory = Directory::new(&pages, &memory);
        let body = Part::new(Vec::new(), Vec::new()).unwrap();
        let (first, edit) = directory.stage(&StagingRoot::EMPTY, &id, PartKey { cell: PartCell::at(Cell::At(7)), name: vec![2] }, None, body.clone(), 50).await.unwrap();
        let root = edit.unwrap().next;
        assert_eq!(root.charged_bytes(), 27);
        assert_eq!(directory.stage(&root, &id, PartKey { cell: PartCell::at(Cell::At(8)), name: vec![2] }, None, body.clone(), 50).await.unwrap_err().code,
            crate::errors::STAGING_EXHAUSTED);
        let (second, edit) = directory.stage(&root, &id, PartKey { cell: PartCell::HOME, name: vec![2] }, None, body.clone(), 50).await.unwrap();
        let root = edit.unwrap().next;
        let other = PublicationId { key: rtdb_domain::retry_identity::RetryIdentity::perpetual([5; 16]).unwrap(), ..id.clone() };
        let address = PartKey { cell: PartCell::HOME, name: vec![2] };
        let (unrelated, edit) = directory.stage(&root, &other, address.clone(), None, body.clone(), 50).await.unwrap();
        let root = edit.unwrap().next;
        drop(directory);
        let pages = PackedPageStore::from_bytes(pages.into_bytes());
        let recovered = Directory::new(&pages, &memory);
        let store = rtdb_unit_store::memory::writer();
        let head = rtdb_tx::transact::HeadState::empty(
            rtdb_storage_encoding::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        async fn body_keys(pages: &PackedPageStore, parts: BTreeMap<PartKey, StagingPartRef>) -> BTreeSet<ObjectKey> {
            let mut keys = BTreeSet::new();
            for part in parts.into_values() {
                keys.extend(part.reachable_pages(pages).await.unwrap().into_iter()
                    .map(|page| ObjectKey::new(page.object_key()).unwrap()));
            }
            keys
        }
        let entries = recovered.entries(&root, &id).await.unwrap();
        assert_eq!(entries.keys().map(|key| key.cell).collect::<Vec<_>>(), [PartCell::HOME, PartCell::at(Cell::At(7))]);
        let abandoned_bodies = body_keys(&pages, recovered.entries(&root, &id).await.unwrap()).await;
        let retained_bodies = body_keys(&pages, recovered.entries(&root, &other).await.unwrap()).await;
        let reachable = root.reachable_objects(&pages).await.unwrap();
        assert!(abandoned_bodies.is_subset(&reachable));
        assert!(retained_bodies.is_subset(&reachable));
        assert!(recovered.abandon(&root, &id, first.manifest, 5, Timestamp(1)).await.is_err());
        let write = recovered.prepare_publish::<(), ()>(&root, &id, second.manifest, None, None, DecisionScope::unrestricted(), head.snapshot(), 1).await.unwrap();
        assert_eq!(write.key, id.receipt_key());
        let (released, abandon) = recovered.abandon(&root, &id, second.manifest, 5, Timestamp(1)).await.unwrap();
        let reachable = abandon.next.reachable_objects(&pages).await.unwrap();
        let receipt_root = ObjectKey::new(abandon.next.release_ledger().unwrap().object_key()).unwrap();
        assert!(reachable.contains(&receipt_root));
        assert!(abandoned_bodies.is_disjoint(&reachable));
        assert!(retained_bodies.is_subset(&reachable));
        assert_eq!(released, 38);
        assert_eq!(abandon.next.charged_bytes(), 11);
        assert!(recovered.prepare_publish::<(), ()>(&abandon.next, &other, unrelated.manifest, None, None, DecisionScope::unrestricted(), head.snapshot(), 1).await.is_ok());
        let retention = std::time::Duration::from_micros(4);
        let head = with_staging(&abandon.next);
        let retained = recovered.release_for(&head.witnessed(Timestamp(4)), &id, ReleaseSlot::Abandon, retention)
            .await.unwrap().unwrap();
        assert_eq!(retained.manifest, second.manifest);
        assert_eq!(retained.released_bytes.get(), 38);
        let expired = recovered.release_for(&head.witnessed(Timestamp(5)), &id, ReleaseSlot::Abandon, retention)
            .await.unwrap_err();
        assert_eq!(expired.kind, Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired));
    }
}
