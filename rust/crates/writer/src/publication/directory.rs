//! The passive directory of immutable part references rooted by the ordered writer.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, ops::Range, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::{
    cow_tree::{self, AllocatedPageStore, Edit, NoSummary},
    history::{ShardPlacement, StagedFoldSet, StagedUnchangedPrefix, StagingAbandonReceipt, StagingPartRef, StagingRoot, StagingRootEdit, unit_custody_key as custody_key},
    snapshot::Snapshot,
};
use rtdb_format::cow_page::{RootRef, Row};
use rtdb_tx::{publication::{self, Part, PartCell, PartKey, PublicationId, PublicationPlacements}, transact::GuardedWrite};
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, labels::DecisionVisibility, timestamp::Timestamp, unit_digest::UnitDigest};

mod across;
mod handoff;
mod lease;
pub use across::{Holding, manifest_across};
pub use handoff::Reach;

const ABANDON_PRUNE_PAGE: usize = 64;

pub struct Directory<'a> {
    pages: &'a dyn AllocatedPageStore,
    memory: &'a Arc<MemoryBudget>,
}

/// A durable Stage answers the commitment to the part and the exact new manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagedPart {
    pub part: Digest,
    pub manifest: Digest,
}

/// A part with the guard checks obtained by the writer before allocation.
pub struct PreparedStagePart {
    pub(crate) body: Part,
    pub(crate) unchanged_prefix: Option<StagedUnchangedPrefix>,
    decision_fold_set: Option<StagedFoldSet>,
}

impl From<Part> for PreparedStagePart {
    fn from(body: Part) -> Self { Self { body, unchanged_prefix: None, decision_fold_set: None } }
}

impl PreparedStagePart {
    /// Use the owner's held predecessor of the attach grant, including its folded closure copies.
    pub fn at_attach_grant(
        body: Part, placement: &ShardPlacement, database_mark: Option<u64>, lineage: LedgerMark,
    ) -> Result<Self> {
        let decision_fold_set = StagedFoldSet::capture(placement, database_mark, lineage)?;
        Ok(Self { body, unchanged_prefix: None, decision_fold_set: Some(decision_fold_set) })
    }
}

/// A participant's staging-root transition and the payload references it passes to erasure custody.
#[derive(Debug)]
pub struct StagedUnitRemoval {
    pub edit: StagingRootEdit,
    pub retired_parts: Vec<StagingPartRef>,
}

impl<'a> Directory<'a> {
    pub fn new(pages: &'a dyn AllocatedPageStore, memory: &'a Arc<MemoryBudget>) -> Self {
        Self { pages, memory }
    }

    /// Stages one part of `id` in `root` (`expected` the digest it replaces), charged against `limit`; answers the part and
    /// the manifest of what `root` holds of the publication, with the edit that installs it. A database of shards stages each
    /// part at the owner of its cells' first cell, in that owner's root (SHARD-v2 R37, R57 §7).
    #[allow(clippy::too_many_arguments)]
    pub async fn stage(
        &self, root: &StagingRoot, id: &PublicationId, address: PartKey, expected: Option<Digest>,
        part: impl Into<PreparedStagePart> + Send, limit: u64, witnessed_lo: Option<Timestamp>,
    ) -> Result<(StagedPart, Option<StagingRootEdit>)> {
        let PreparedStagePart { body, unchanged_prefix, decision_fold_set } = part.into();
        if address.name.is_empty() || address.name.len() > rtdb_typed::model::MAX_KEY_BYTES {
            return Err(invalid("A stage part name is outside its bounds"));
        }
        let receipt_key = publication::receipt_key(&id.principal, &id.key);
        if self.abandoned(root, &receipt_key).await?.is_some_and(|receipt| retained(receipt, witnessed_lo)) {
            return Err(moved());
        }
        let mut parts = self.entries(root, id).await?;
        let encoded = body.encode();
        let digest = StagingPartRef::digest_body(&encoded);
        let previous = parts.get(&address);
        use rtdb_tx::publication::StageLease;
        let lease = match body.stage_lease() {
            Some(StageLease::Admitted { until, witnessed_upper }) if witnessed_upper < until => Some((until, witnessed_upper)),
            Some(_) => return Err(invalid("The part's lease was not admitted")),
            None => None,
        };
        if let Some(previous_until) = previous.and_then(|part| part.lease_until)
            && lease.is_none_or(|(_, observed)| observed >= previous_until)
        {
            return Err(moved());
        }
        if let Some(previous) = previous.filter(|part| part.digest == digest) {
            let staged = StagedPart { part: digest, manifest: manifest(&parts) };
            let Some((until, _)) = lease.filter(|(until, _)| previous.lease_until.is_none_or(|held| *until > held)) else {
                return Ok((staged, None));
            };
            if expected != Some(digest) { return Err(moved()); }
            let mut part = previous.clone();
            part.lease_until = Some(until);
            let growth = part.extension_bytes() - previous.extension_bytes();
            let next_charge = root.charged_bytes().checked_add(growth).filter(|used| growth == 0 || *used <= limit)
                .ok_or_else(exhausted)?;
            let put = Edit::Put(Row { key: entry_key(id, &address), value: part.encode() });
            let edit = self.edit(root, vec![put], Vec::new(), next_charge, root.abandoned().cloned()).await?;
            return Ok((staged, Some(edit)));
        }
        if previous.map(|part| part.digest) != expected {
            return Err(moved());
        }
        let units = body.units();
        let old_charge = match previous {
            Some(part) => part_charge(&address, part.body_bytes, part.units.len(), part.extension_bytes()).ok_or_else(exhausted)?,
            None => 0,
        };
        let remaining = root.charged_bytes().checked_sub(old_charge).ok_or_else(|| invalid("The part exceeds its staging balance"))?;
        let body_bytes = encoded.len() as u64;
        let references = if units.is_empty() { 0 } else { StagingPartRef::charge_protected_references(body_bytes) };
        let extensions = references + unchanged_prefix.as_ref().map_or(0, StagedUnchangedPrefix::charged_bytes)
            + decision_fold_set.as_ref().map_or(0, StagedFoldSet::charged_bytes)
            + lease.map_or(0, |_| StagingPartRef::LEASE_BYTES);
        let next_charge = part_charge(&address, body_bytes, units.len(), extensions)
            .and_then(|bytes| remaining.checked_add(bytes)).ok_or_else(exhausted)?;
        if next_charge.saturating_sub(root.charged_bytes()) > limit.saturating_sub(root.charged_bytes()) {
            return Err(exhausted());
        }
        let mut part = StagingPartRef::store_body(self.pages, self.memory, &encoded, digest, units).await?;
        part.unchanged_prefix = unchanged_prefix;
        part.decision_fold_set = decision_fold_set;
        part.lease_until = lease.map(|(until, _)| until);
        let key = entry_key(id, &address);
        let empty = BTreeSet::new();
        let previous_units = previous.map_or(&empty, |part| &part.units);
        let custody = custody_edits(&key, previous_units, &part.units);
        let expired = self.expired_abandons(root, witnessed_lo).await?;
        let abandoned = self.edit_abandons(root, expired.into_values().collect()).await?;
        let edit = self.edit(root, vec![Edit::Put(Row { key, value: part.encode() })], custody, next_charge, abandoned).await?;
        parts.insert(address, part);
        Ok((StagedPart { part: digest, manifest: manifest(&parts) }, Some(edit)))
    }

    pub(crate) async fn abandon(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, witnessed_lo: Timestamp, expires_at: Timestamp,
    ) -> Result<(u64, Option<StagingRootEdit>)> {
        let key = publication::receipt_key(&id.principal, &id.key);
        let prior = self.abandoned(root, &key).await?;
        if let Some(prior) = prior.filter(|receipt| retained(*receipt, Some(witnessed_lo))) {
            if prior.manifest != expected { return Err(moved()); }
            return Ok((prior.released_bytes.get(), None));
        }
        let parts = self.require_manifest(root, id, expected).await?;
        let (released, mut edit) = self.remove(root, id, &parts).await?;
        let receipt = StagingAbandonReceipt {
            manifest: expected, released_bytes: NonZeroU64::new(released).ok_or_else(|| invalid("An abandonment released no bytes"))?,
            expires_at,
        };
        let mut edits = self.expired_abandons(root, Some(witnessed_lo)).await?;
        if let Some(prior) = prior {
            let expiry = expiry_key(prior.expires_at, &key);
            edits.insert(expiry.clone(), Edit::Delete(expiry));
        }
        let primary = abandon_key(&key);
        edits.insert(primary.clone(), Edit::Put(Row { key: primary, value: receipt.encode() }));
        let expiry = expiry_key(expires_at, &key);
        edits.insert(expiry.clone(), Edit::Put(Row { key: expiry, value: Vec::new() }));
        let abandoned = self.edit_abandons(root, edits.into_values().collect()).await?;
        edit.next = edit.next.with_abandoned(abandoned);
        Ok((released, Some(edit)))
    }

    async fn remove(
        &self, root: &StagingRoot, id: &PublicationId, parts: &BTreeMap<PartKey, StagingPartRef>,
    ) -> Result<(u64, StagingRootEdit)> {
        self.remove_leaves(root, parts.iter().map(|(key, part)| (entry_key(id, key), key, part))).await
    }

    async fn remove_leaves<'p>(
        &self, root: &StagingRoot, parts: impl IntoIterator<Item = (Vec<u8>, &'p PartKey, &'p StagingPartRef)>,
    ) -> Result<(u64, StagingRootEdit)> {
        let mut remaining = root.charged_bytes();
        let mut keys = BTreeSet::new();
        let mut custody = BTreeSet::new();
        for (key, address, part) in parts {
            let charge = part_charge(address, part.body_bytes, part.units.len(), part.extension_bytes())
                .ok_or_else(|| invalid("The staged part charge overflowed"))?;
            remaining = remaining.checked_sub(charge).ok_or_else(|| invalid("The staged parts exceed their staging balance"))?;
            custody.extend(part.units.iter().map(|unit| custody_key(*unit, &key)));
            if !keys.insert(key) { return Err(invalid("The same staged part is being retired twice")); }
        }
        let released = root.charged_bytes() - remaining;
        let edit = self.edit(
            root, keys.into_iter().map(Edit::Delete).collect(), custody.into_iter().map(Edit::Delete).collect(),
            remaining, root.abandoned().cloned(),
        ).await?;
        Ok((released, edit))
    }

    /// Reads the exact authenticated cell-keyed bodies, ready to be judged as one publication.
    pub async fn prepare_publish(
        &self, root: &StagingRoot, id: &PublicationId, expected: Digest, tail: Option<&Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, snapshot: &Snapshot,
    ) -> Result<GuardedWrite> {
        let entries = self.require_manifest(root, id, expected).await?;
        let live_until = manifest_lease(&entries)?;
        let bytes = entries.values().try_fold(0usize, |used, part| {
            used.checked_add(usize::try_from(part.body_bytes).ok()?)
        }).ok_or_else(exhausted)?;
        let memory = self.memory.reserve(bytes.checked_mul(4).ok_or_else(exhausted)?)?;
        let mut parts = Vec::with_capacity(entries.len());
        for part in entries.values() {
            parts.push(self.read_body(part).await?);
        }
        let submit = publication::join(id.database, id.key.clone(), within, parts.iter().chain(tail))
            .map_err(|_| invalid("The publication parts do not form one submission"))?;
        let placements = PublicationPlacements::new(&submit);
        for (address, part) in entries.keys().zip(&parts) {
            part.validate_publish_cell(snapshot, address.cell, &placements).map_err(|_| moved())?;
        }
        let (_, settlement) = self.remove(root, id, &entries).await?;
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
        if parts.is_empty() || manifest(&parts) != expected { return Err(moved()); }
        Ok(parts)
    }

    async fn entries(&self, root: &StagingRoot, id: &PublicationId) -> Result<BTreeMap<PartKey, StagingPartRef>> {
        if !(16..=64).contains(&id.key.len()) { return Err(invalid("A publication key is outside its bounds")); }
        let Some(directory) = root.directory() else { return Ok(BTreeMap::new()); };
        let range = entry_range(id);
        let prefix = range.start.clone();
        let entries = cow_tree::scan(self.pages, directory, range, self.memory).await?;
        entries.into_iter().map(|row| {
            if !row.key.starts_with(&prefix) { return Err(invalid("A staged part key is outside its publication")); }
            let address = parse_entry(&row.key)?;
            let part = StagingPartRef::decode(&row.value).map_err(|_| invalid("A staged part reference is malformed"))?;
            Ok((address, part))
        }).collect()
    }

    /// Prepares the local K6 removal against the root held at the scoped erase's grant.
    /// The caller orders this edit with the closure and retains the returned inventory until purge settles.
    pub async fn discard_closed_units(
        &self, root: &StagingRoot, closed: &BTreeSet<UnitDigest>,
    ) -> Result<Option<StagedUnitRemoval>> {
        let mut matches: BTreeMap<Vec<u8>, BTreeSet<UnitDigest>> = BTreeMap::new();
        for &unit in closed {
            for key in self.part_keys_for_unit(root, unit).await? {
                matches.entry(key).or_default().insert(unit);
            }
        }
        if matches.is_empty() { return Ok(None); }

        let mut retired = Vec::with_capacity(matches.len());
        for (key, indexed) in matches {
            let address = parse_entry(&key)?;
            let part = self.leaf(root, &key).await?.ok_or_else(|| invalid("Staging custody names an absent part"))?;
            if !indexed.is_subset(&part.units) {
                return Err(invalid("Staging custody names a part outside its units"));
            }
            retired.push((key, address, part));
        }
        let (_, edit) = self.remove_leaves(root, retired.iter().map(|(key, address, part)| (key.clone(), address, part))).await?;
        Ok(Some(StagedUnitRemoval { edit, retired_parts: retired.into_iter().map(|(_, _, part)| part).collect() }))
    }

    /// The open staged parts under `root` after the directory key `after` (from the first for `None`), at most `limit` of them,
    /// each by its directory key with every (unit, cell) its rows attach, as `snapshot`'s tables place them (SHARD-v2 §5.1 §6
    /// step 2, R56): what the first split's registration scan registers for the parts staged before the database registered units. A part
    /// that carries no unit attaches nothing. An unreadable protected body is covered only by durable retirement of its
    /// keys (R87 §8(b).1). The root is left as it is.
    pub async fn staged_registrations(
        &self, root: &StagingRoot, snapshot: &Snapshot, after: Option<&[u8]>, limit: usize, custody: &dyn super::StagingPages,
    ) -> Result<Vec<(Vec<u8>, Vec<(rtdb_value::unit_digest::UnitAnchorKey, rtdb_value::cell::Cell)>)>> {
        let Some(directory) = root.directory() else { return Ok(Vec::new()); };
        let start = after.map_or_else(Vec::new, |key| {
            let mut next = key.to_vec();
            next.push(0);
            next
        });
        // Every directory key is a 32-byte receipt key, a zero separator, a cell and a name: none reaches this bound.
        let mut end = vec![0xff; 32];
        end.push(1);
        let mut rows = Vec::new();
        let limit = limit.max(1);
        cow_tree::visit(self.pages, directory, start..end, &|_| true, self.memory, |row| {
            rows.push(row);
            Ok(rows.len() < limit)
        }).await?;
        let mut parts = Vec::with_capacity(rows.len());
        for row in rows {
            let address = parse_entry(&row.key)?;
            let part = StagingPartRef::decode(&row.value).map_err(|_| invalid("A staged part reference is malformed"))?;
            let body = match self.read_body(&part).await {
                Ok(body) => body,
                Err(error) => {
                    if self.retired_for_scan(&part, custody).await.unwrap_or(false) {
                        parts.push((row.key, Vec::new()));
                        continue;
                    }
                    return Err(Anomaly::from_code(crate::errors::INCOMPLETE,
                        "A staged part in the split snapshot is unreadable without proof of durable retirement")
                        .with_context("read-code", error.code.name.to_owned().into()));
                }
            };
            let units = body.validate_stage(snapshot, address.cell)
                .map_err(|_| invalid("A staged part's writes lie outside its part's cell range"))?;
            parts.push((row.key, units.anchored_registrations().collect()));
        }
        Ok(parts)
    }

    async fn retired_for_scan(&self, part: &StagingPartRef, custody: &dyn super::StagingPages) -> Result<bool> {
        let Some(pages) = part.protected_payload_pages() else { return Ok(false); };
        for page in pages {
            if !custody.staged_payload_retired(page).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Opaque directory keys indexed under a unit digest at the held root.
    pub async fn part_keys_for_unit(&self, root: &StagingRoot, unit: UnitDigest) -> Result<Vec<Vec<u8>>> {
        let Some(custody) = root.unit_custody() else { return Ok(Vec::new()); };
        let prefix = custody_key(unit, &[]);
        let mut end = unit.0.to_vec();
        end.push(1);
        let rows = cow_tree::scan(self.pages, custody, prefix.clone()..end, self.memory).await?;
        rows.into_iter().map(|row| {
            let address = row.key.strip_prefix(prefix.as_slice())
                .filter(|address| !address.is_empty() && row.value.is_empty())
                .ok_or_else(|| invalid("Invalid staging-custody entry"))?;
            Ok(address.to_vec())
        }).collect()
    }

    async fn edit(
        &self, root: &StagingRoot, edits: Vec<Edit>, custody_edits: Vec<Edit>, charge: u64, abandoned: Option<RootRef>,
    ) -> Result<StagingRootEdit> {
        let directory = cow_tree::apply(self.pages, root.directory(), edits, &NoSummary, self.memory).await?;
        let custody = cow_tree::apply(self.pages, root.unit_custody(), custody_edits, &NoSummary, self.memory).await?;
        let next = StagingRoot::new(directory, charge, abandoned, custody)?;
        Ok(StagingRootEdit { predecessor: root.clone(), next })
    }

    async fn leaf(&self, root: &StagingRoot, key: &[u8]) -> Result<Option<StagingPartRef>> {
        let Some(directory) = root.directory() else { return Ok(None); };
        let mut end = key.to_vec();
        end.push(0);
        let rows = cow_tree::scan(self.pages, directory, key.to_vec()..end, self.memory).await?;
        rows.first().map(|row| StagingPartRef::decode(&row.value)).transpose()
    }

    async fn abandoned(&self, root: &StagingRoot, key: &[u8]) -> Result<Option<StagingAbandonReceipt>> {
        let Some(root) = root.abandoned() else { return Ok(None); };
        let start = abandon_key(key);
        let mut end = start.clone();
        end.push(0);
        let rows = cow_tree::scan(self.pages, root, start..end, self.memory).await?;
        rows.first().map(|row| StagingAbandonReceipt::decode(&row.value)).transpose()
    }

    async fn expired_abandons(&self, root: &StagingRoot, witnessed_lo: Option<Timestamp>) -> Result<BTreeMap<Vec<u8>, Edit>> {
        let (Some(root), Some(lo)) = (root.abandoned(), witnessed_lo) else { return Ok(BTreeMap::new()); };
        let end = lo.0.checked_add(1).map_or_else(|| vec![2], |next| expiry_key(Timestamp(next), &[]));
        let mut edits = BTreeMap::new();
        cow_tree::visit(self.pages, root, vec![1]..end, &|_| true, self.memory, |row| {
            let key = row.key.get(9..).filter(|key| key.len() == 32).ok_or_else(|| invalid("Invalid abandonment expiry entry"))?;
            let primary = abandon_key(key);
            edits.insert(primary.clone(), Edit::Delete(primary));
            edits.insert(row.key.clone(), Edit::Delete(row.key));
            Ok(edits.len() < 2 * ABANDON_PRUNE_PAGE)
        }).await?;
        Ok(edits)
    }

    async fn edit_abandons(&self, root: &StagingRoot, edits: Vec<Edit>) -> Result<Option<RootRef>> {
        if edits.is_empty() { return Ok(root.abandoned().cloned()); }
        cow_tree::apply(self.pages, root.abandoned(), edits, &NoSummary, self.memory).await
    }

    async fn read_body(&self, part: &StagingPartRef) -> Result<Part> {
        let body = part.open_body(self.pages, self.memory).await?;
        let decoded = Part::decode(&body).map_err(|_| invalid("A staged part body does not decode"))?;
        if decoded.units() != part.units {
            return Err(invalid("The staged part body differs from its unit custody"));
        }
        Ok(decoded)
    }
}

fn manifest(parts: &BTreeMap<PartKey, StagingPartRef>) -> Digest {
    publication::manifest_digest(parts.iter().map(|(key, part)| (key, &part.digest)))
}

fn manifest_lease(parts: &BTreeMap<PartKey, StagingPartRef>) -> Result<Option<Timestamp>> {
    let earliest = parts.values().filter_map(|part| part.lease_until).min();
    if earliest.is_some() && parts.values().any(|part| part.lease_until.is_none()) {
        return Err(moved());
    }
    Ok(earliest)
}

fn part_charge(key: &PartKey, body_bytes: u64, units: usize, references: u64) -> Option<u64> {
    let address_bytes = key.charged_bytes();
    // Each unit contributes its digest to the part descriptor and a unit-prefixed directory key to the reverse tree.
    let custody_bytes = (units as u64).checked_mul(98 + address_bytes)?;
    body_bytes.checked_add(address_bytes)?.checked_add(custody_bytes)?.checked_add(references)
}

fn custody_edits(address: &[u8], previous: &BTreeSet<UnitDigest>, next: &BTreeSet<UnitDigest>) -> Vec<Edit> {
    let removed = previous.difference(next).map(|unit| {
        let key = custody_key(*unit, address);
        (key.clone(), Edit::Delete(key))
    });
    let inserted = next.difference(previous).map(|unit| {
        let key = custody_key(*unit, address);
        (key.clone(), Edit::Put(Row { key, value: Vec::new() }))
    });
    removed.chain(inserted).collect::<BTreeMap<_, _>>().into_values().collect()
}

fn abandon_key(key: &[u8]) -> Vec<u8> {
    let mut address = vec![0];
    address.extend_from_slice(key);
    address
}

fn expiry_key(at: Timestamp, key: &[u8]) -> Vec<u8> {
    let mut address = vec![1];
    address.extend_from_slice(&((at.0 as u64) ^ (1 << 63)).to_be_bytes());
    address.extend_from_slice(key);
    address
}

fn retained(receipt: StagingAbandonReceipt, witnessed_lo: Option<Timestamp>) -> bool {
    witnessed_lo.is_none_or(|lo| lo < receipt.expires_at)
}

fn entry_range(id: &PublicationId) -> Range<Vec<u8>> {
    let key = publication::receipt_key(&id.principal, &id.key);
    let mut start = key.clone();
    start.push(0);
    let mut end = key;
    end.push(1);
    start..end
}

fn entry_key(id: &PublicationId, address: &PartKey) -> Vec<u8> {
    let mut key = entry_range(id).start;
    key.extend_from_slice(&address.cell.encode());
    key.extend_from_slice(&address.name);
    key
}

/// The address a directory key names: receipt key (32 bytes), separator, cell and name.
fn parse_entry(key: &[u8]) -> Result<PartKey> {
    if key.len() <= 33 || key[32] != 0 {
        return Err(invalid("A staged part key is malformed"));
    }
    let (cell, name) = PartCell::decode_prefix(&key[33..]).map_err(|_| invalid("A staged part key lacks its cell range"))?;
    if name.is_empty() || name.len() > rtdb_typed::model::MAX_KEY_BYTES {
        return Err(invalid("A staged part name is outside its bounds"));
    }
    Ok(PartKey { cell, name: name.to_vec() })
}

fn exhausted() -> Anomaly {
    Anomaly::from_code(crate::errors::STAGING_EXHAUSTED, "The staging stock has insufficient bytes")
}

fn moved() -> Anomaly {
    Anomaly::from_code(crate::errors::STAGING_ROOT_MOVED, "The published manifest or staged part moved")
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_blob::key::ObjectKey;
    use rtdb_fold_persisted::cow_tree::PackedPageStore;
    use rtdb_value::{cell::Cell, coord::LogId};

    #[tokio::test]
    async fn staged_unit_custody_follows_acknowledged_replacement_and_release() {
        use rtdb_index::total::Overflow;
        use rtdb_typed::{model::TableName, submit::{Alternative, BoundedAdd, BoundedAddGroup, Condition}};

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let key = PartKey { cell: PartCell::HOME, name: vec![4] };
        let body = |unit: &[u8]| Part::new(Vec::new(), Vec::new(), Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![BoundedAdd {
                bound_debits: Default::default(),
                table: TableName::new("app", "counts").unwrap(), place: vec![5], id: vec![6], column: "count".into(),
                delta: 1, min: 0, max: 10, overflow: Overflow::Refuse, expires: None,
                units_on_create: [unit.to_vec()].into(),
            }]).unwrap()),
            on_false: Vec::new(),
        })).unwrap();
        let before = StagingRoot::EMPTY;
        let (first, stage) = directory.stage(&before, &id, key.clone(), None, body(b"old"), 1024, None).await.unwrap();
        let stage = stage.unwrap();
        let old = UnitDigest::of(b"old");
        let new = UnitDigest::of(b"new");
        let entry = entry_key(&id, &key);
        assert!(directory.part_keys_for_unit(&before, old).await.unwrap().is_empty());
        assert_eq!(directory.part_keys_for_unit(&stage.next, old).await.unwrap(), [entry.clone()]);
        let charge = stage.next.charged_bytes();
        let body_bytes = body(b"old").encode().len() as u64;
        assert_eq!(charge, body_bytes + 98 + 2 * key.charged_bytes() + StagingPartRef::charge_protected_references(body_bytes));
        let (second, replacement) = directory.stage(
            &stage.next, &id, key.clone(), Some(first.part), body(b"new"), charge, None,
        ).await.unwrap();
        let held = replacement.unwrap().next;
        assert!(directory.part_keys_for_unit(&held, old).await.unwrap().is_empty());
        assert_eq!(directory.part_keys_for_unit(&held, new).await.unwrap(), [entry]);
        let custody = ObjectKey::new(held.unit_custody().unwrap().object_key()).unwrap();
        assert!(held.reachable_objects(&pages).await.unwrap().contains(&custody));
        let (released, abandoned) = directory.abandon(&held, &id, second.manifest, Timestamp(1), Timestamp(5)).await.unwrap();
        assert_eq!(released, charge);
        let settled = abandoned.unwrap().next;
        assert!(settled.unit_custody().is_none());
        assert!(!settled.reachable_objects(&pages).await.unwrap().contains(&custody));
    }

    /// SHARD-v2 R53, R37: a staging hold intersects the erase's units. An unrelated staged part holds no receipt; a part
    /// carrying the erase's unit does, until it is replaced or released. (Unrun; fixtures follow the test above.)
    #[tokio::test]
    async fn only_a_staged_part_carrying_the_erases_unit_holds_its_receipt() {
        use rtdb_index::total::Overflow;
        use rtdb_typed::{model::TableName, submit::{Alternative, BoundedAdd, BoundedAddGroup, Condition}};

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let key = PartKey { cell: PartCell::HOME, name: vec![4] };
        let body = |unit: &[u8]| Part::new(Vec::new(), Vec::new(), Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![BoundedAdd {
                bound_debits: Default::default(),
                table: TableName::new("app", "counts").unwrap(), place: vec![5], id: vec![6], column: "count".into(),
                delta: 1, min: 0, max: 10, overflow: Overflow::Refuse, expires: None,
                units_on_create: [unit.to_vec()].into(),
            }]).unwrap()),
            on_false: Vec::new(),
        })).unwrap();
        let (_, stage) = directory.stage(&StagingRoot::EMPTY, &id, key, None, body(b"carried"), 1024, None).await.unwrap();
        let held = stage.unwrap().next;
        let carried = BTreeSet::from([UnitDigest::of(b"carried")]);
        let unrelated = BTreeSet::from([UnitDigest::of(b"unrelated")]);
        assert!(held.carries_units(&pages, &memory, &carried).await.unwrap(), "a part carrying the erase's unit holds its receipt");
        assert!(!held.carries_units(&pages, &memory, &unrelated).await.unwrap(), "an unrelated staged part holds nothing");
        assert!(!StagingRoot::EMPTY.carries_units(&pages, &memory, &carried).await.unwrap());
    }

    #[tokio::test]
    async fn scoped_erase_retires_each_staged_part_once_without_opening_its_payload() {
        use rtdb_index::total::Overflow;
        use rtdb_typed::{model::TableName, submit::{BoundedAdd, Mutation}};

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let target = PartKey { cell: PartCell::HOME, name: vec![4] };
        let unrelated = PartKey { cell: PartCell::HOME, name: vec![5] };
        let body = |units_on_create| Part::new(Vec::new(), vec![Mutation::Add(BoundedAdd {
            bound_debits: Default::default(),
            table: TableName::new("app", "counts").unwrap(), place: vec![6], id: vec![7], column: "count".into(),
            delta: 1, min: 0, max: 10, overflow: Overflow::Refuse, expires: None, units_on_create,
        })], None).unwrap();
        let (_, edit) = directory.stage(&StagingRoot::EMPTY, &id, unrelated.clone(), None, body([b"kept".to_vec()].into()), 4096, None).await.unwrap();
        let kept = edit.unwrap().next;
        let (staged, edit) = directory.stage(&kept, &id, target.clone(), None, body(
            [b"first".to_vec(), b"second".to_vec(), b"also-indexed".to_vec()].into(),
        ), 4096, None).await.unwrap();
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

        let closed = [UnitDigest::of(b"first"), UnitDigest::of(b"second")].into();
        let removal = directory.discard_closed_units(&root, &closed).await.unwrap().unwrap();
        assert_eq!(removal.edit.predecessor, root);
        assert_eq!(removal.retired_parts, [target]);
        assert_eq!(removal.retired_parts[0].reachable_pages(&pages).await.unwrap(), inventory);
        let next = removal.edit.next;
        assert_eq!(next.charged_bytes(), kept.charged_bytes());
        assert_eq!(directory.entries(&next, &id).await.unwrap().into_keys().collect::<Vec<_>>(), [unrelated]);
        assert!(directory.part_keys_for_unit(&next, UnitDigest::of(b"also-indexed")).await.unwrap().is_empty());
        assert!(directory.discard_closed_units(&next, &closed).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn scoped_erase_rejects_a_custody_entry_that_names_an_unrelated_part() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let address = PartKey { cell: PartCell::HOME, name: vec![4] };
        let part = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let (_, edit) = directory.stage(&StagingRoot::EMPTY, &id, address.clone(), None, part, 4096, None).await.unwrap();
        let root = edit.unwrap().next;
        let unit = UnitDigest::of(b"unrelated");
        let forged = directory.edit(&root, Vec::new(), vec![Edit::Put(Row {
            key: custody_key(unit, &entry_key(&id, &address)), value: Vec::new(),
        })], root.charged_bytes(), None).await.unwrap().next;
        let error = directory.discard_closed_units(&forged, &[unit].into()).await.unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::INVALID_SECTION);
    }

    #[tokio::test]
    async fn staged_replacement_and_abandon_replay_at_their_exact_roots() {
        use rtdb_typed::submit::Mutation;
        use rtdb_value::schema::Framed;

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let key = PartKey { cell: PartCell::HOME, name: vec![5] };
        let body = |tag| Part::new(Vec::new(), vec![Mutation::SetGlobal { key: vec![tag], value_digest: [tag; 32] }], None).unwrap();
        let limit = body(5).encode().len() as u64 + key.charged_bytes();
        let (first, edit) = directory.stage(&StagingRoot::EMPTY, &id, key.clone(), None, body(5), limit, None).await.unwrap();
        let edit = Framed::encode(&edit.unwrap()).unwrap().into_untyped().decode::<StagingRootEdit>().unwrap();
        let held = edit.apply(&StagingRoot::EMPTY).unwrap();
        assert_eq!(held.charged_bytes(), limit);
        assert_eq!(directory.stage(&held, &id, key.clone(), None, body(5), 0, None).await.unwrap(), (first, None));
        let stale = directory.stage(&held, &id, key.clone(), None, body(6), limit, None).await.unwrap_err();
        assert_eq!(stale.code, crate::errors::STAGING_ROOT_MOVED);
        let other = PublicationId { key: vec![4; 16], ..id.clone() };
        let full = directory.stage(&held, &other, key.clone(), None, body(6), limit, None).await.unwrap_err();
        assert_eq!(full.code, crate::errors::STAGING_EXHAUSTED);

        let (second, edit) = directory.stage(&held, &id, key, Some(first.part), body(6), limit, None).await.unwrap();
        let edit = Framed::encode(&edit.unwrap()).unwrap().into_untyped().decode::<StagingRootEdit>().unwrap();
        assert!(edit.clone().apply(&StagingRoot::EMPTY).is_err());
        let replaced = edit.apply(&held).unwrap();
        assert_eq!(replaced.charged_bytes(), limit);
        assert_ne!(second.manifest, first.manifest);
        let stale = directory.abandon(&replaced, &id, first.manifest, Timestamp(1), Timestamp(5)).await.unwrap_err();
        assert_eq!(stale.code, crate::errors::STAGING_ROOT_MOVED);

        let (released, edit) = directory.abandon(&replaced, &id, second.manifest, Timestamp(1), Timestamp(5)).await.unwrap();
        assert_eq!(released, limit);
        let edit = Framed::encode(&edit.unwrap()).unwrap().into_untyped().decode::<StagingRootEdit>().unwrap();
        let abandoned = edit.clone().apply(&replaced).unwrap();
        assert!(edit.apply(&abandoned).is_err());
        assert_eq!(abandoned.charged_bytes(), 0);
        assert_eq!(directory.abandon(&abandoned, &id, second.manifest, Timestamp(1), Timestamp(5)).await.unwrap(), (limit, None));
    }

    #[tokio::test]
    async fn rooted_publication_assembles_parts_in_manifest_order_before_the_tail() {
        use rtdb_typed::submit::{Guard, Mutation};

        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let directory = Directory::new(&pages, &memory);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let observe = |tag| Mutation::Observe(Guard::Witnessed { sealed: vec![tag; 32] });
        let mut root = StagingRoot::EMPTY;
        let mut last_manifest = [0; 32];
        for (cell, name, tag) in [(PartCell::at(Cell::At(1)), 1, 3), (PartCell::HOME, 2, 2), (PartCell::HOME, 1, 1)] {
            let key = PartKey { cell, name: vec![name] };
            let body = Part::new(Vec::new(), vec![observe(tag)], None).unwrap();
            let (staged, edit) = directory.stage(&root, &id, key, None, body, 8192, None).await.unwrap();
            root = edit.unwrap().apply(&root).unwrap();
            last_manifest = staged.manifest;
        }
        let store = rtdb_unit_store::memory::writer();
        let head = rtdb_tx::transact::HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let tail = Part::new(Vec::new(), vec![observe(4)], None).unwrap();
        let write = directory.prepare_publish(&root, &id, last_manifest, Some(&tail), None,
            DecisionVisibility::unrestricted(), head.snapshot()).await.unwrap();
        let (principal, submit) = write.adapter_submit().unwrap();
        assert_eq!(*principal, id.principal);
        assert_eq!(submit.ops, [observe(1), observe(2), observe(3), observe(4)]);
    }

    #[tokio::test]
    async fn publication_directory_recovers_the_manifest_and_releases_only_its_parts() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let id = PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] };
        let directory = Directory::new(&pages, &memory);
        let body = Part::new(Vec::new(), Vec::new(), None).unwrap();
        let (first, edit) = directory.stage(&StagingRoot::EMPTY, &id, PartKey { cell: PartCell::at(Cell::At(7)), name: vec![2] }, None, body.clone(), 32, None).await.unwrap();
        let root = edit.unwrap().next;
        assert_eq!(root.charged_bytes(), 18);
        assert_eq!(directory.stage(&root, &id, PartKey { cell: PartCell::at(Cell::At(8)), name: vec![2] }, None, body.clone(), 32, None).await.unwrap_err().code,
            crate::errors::STAGING_EXHAUSTED);
        let (second, edit) = directory.stage(&root, &id, PartKey { cell: PartCell::HOME, name: vec![2] }, None, body.clone(), 32, None).await.unwrap();
        let root = edit.unwrap().next;
        let other = PublicationId { key: vec![5; 16], ..id.clone() };
        let address = PartKey { cell: PartCell::HOME, name: vec![2] };
        let (unrelated, edit) = directory.stage(&root, &other, address.clone(), None, body.clone(), 32, None).await.unwrap();
        let root = edit.unwrap().next;
        drop(directory);
        let pages = PackedPageStore::from_bytes(pages.into_bytes());
        let recovered = Directory::new(&pages, &memory);
        let store = rtdb_unit_store::memory::writer();
        let head = rtdb_tx::transact::HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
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
        assert!(recovered.abandon(&root, &id, first.manifest, Timestamp(1), Timestamp(5)).await.is_err());
        let write = recovered.prepare_publish(&root, &id, second.manifest, None, None, DecisionVisibility::unrestricted(), head.snapshot()).await.unwrap();
        assert_eq!(write.key, publication::receipt_key(&id.principal, &id.key));
        let (released, abandon) = recovered.abandon(&root, &id, second.manifest, Timestamp(1), Timestamp(5)).await.unwrap();
        let abandon = abandon.unwrap();
        let reachable = abandon.next.reachable_objects(&pages).await.unwrap();
        let receipt_root = ObjectKey::new(abandon.next.abandoned().unwrap().object_key()).unwrap();
        assert!(reachable.contains(&receipt_root));
        assert!(abandoned_bodies.is_disjoint(&reachable));
        assert!(retained_bodies.is_subset(&reachable));
        assert_eq!(released, 20);
        assert_eq!(abandon.next.charged_bytes(), 2);
        assert!(recovered.prepare_publish(&abandon.next, &other, unrelated.manifest, None, None, DecisionVisibility::unrestricted(), head.snapshot()).await.is_ok());
        assert_eq!(recovered.abandon(&abandon.next, &id, second.manifest, Timestamp(4), Timestamp(8)).await.unwrap(), (20, None));
        assert!(recovered.abandon(&abandon.next, &id, first.manifest, Timestamp(4), Timestamp(8)).await.is_err());
        assert!(recovered.stage(&abandon.next, &id, address.clone(), None, body.clone(), 32, Some(Timestamp(4))).await.is_err());
        let (_, edit) = recovered.stage(&abandon.next, &id, address, None, body, 32, Some(Timestamp(5))).await.unwrap();
        let next = edit.unwrap().next;
        assert!(next.abandoned().is_none());
        assert_eq!(next.charged_bytes(), 4);
    }
}
