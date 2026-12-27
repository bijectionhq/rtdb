//! An offline image of a quiescent directory. Authenticate every live member
//! before parsing the directory. All mutable histories and erase ledgers are
//! constructed off to the side and returned together only after validation.

#[path = "image_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image_step;
#[path = "image_w32_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image_w32_step;

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, Mutex},
};

use rtdb_crypto::row_iid::RowIidKey;
use rtdb_index::read_token::TokenPayload;
use rtdb_read_token::TokenSealer;
use rtdb_value::{coord::{DatabaseId, Version}, error::Anomaly};
use sha2::{Digest as _, Sha256};

use super::{
    Authority, Birth, FamilySet, FamilyWriters, Id, Member, MemoryDatabase, Origin, family_w30_step,
    transition::{FamilyCut, SplitTarget, Terminal, TerminalRoute},
};
use super::super::{purge::{Family, MemberHistory}, snapshot::{invalid, other_format}};

const MAGIC: &[u8; 8] = b"RTDBFAMS";
const FORMAT: u16 = 18;

struct FamilyDigest;
impl TokenPayload for FamilyDigest {
    const PURPOSE: &'static str = "rtdb.typed-memory/family-snapshot/v1";
    const MAX_BYTES: usize = 32;
    fn invalid() -> Anomaly { invalid() }
}

/// A parent and the cut of it that a birth copies.
type Edge = (DatabaseId, Version);
type Parents = BTreeMap<Id, Option<Edge>>;
type Members = BTreeMap<Id, MemoryDatabase>;

fn edge(cut: FamilyCut) -> Edge { (DatabaseId(cut.database), Version(cut.position)) }

/// Mutable leases never cross an image boundary. Only live direct parents
/// own a hold and each hold points to the independently reopened child.
pub(super) fn link_births(ledger: &Family, live: &mut Members) -> Result<(), Anomaly> {
    for (id, parent, active) in ledger.snapshot_parents() {
        let Some((parent, cut)) = parent else { continue };
        if !image_step::needs_lease(active, live.contains_key(&parent.0)) { continue; }
        let mut child = live.remove(&id.0).ok_or_else(invalid)?;
        let source = live.get(&parent.0).ok_or_else(invalid)?;
        check_birth(&child, source, cut.0)?;
        source.retention.link_birth(cut.0, &mut child.retention);
        live.insert(id.0, child);
    }
    Ok(())
}

/// Refuses a child that its live parent cannot have borne at `cut`.
fn check_birth(child: &MemoryDatabase, source: &MemoryDatabase, cut: u64) -> Result<(), Anomaly> {
    let root = child.birth.root;
    let inherited = image_w32_step::inherits(
        child.inherited_restores.as_ref().map(|kept| **kept == source.inherited_through(root)),
        child.birth.reported == source.reported_through(cut, root),
    );
    if !image_step::cut_retained(source.retained_floor().0, source.head, cut)
        || !image_w32_step::root_follows(root, source.head, source.birth.excludes(root))
        || !image_step::birth_matches(cut, child.birth.cut, inherited)
    { return Err(invalid()); }
    Ok(())
}

impl<A: FamilyWriters> FamilySet<A> {
    /// Capture all live databases, including sealed members. The owner must
    /// quiesce the directory and protect the plaintext image as database data.
    /// Keep each live token key separately. No retired token key is required.
    pub fn export_full_snapshot_bytes<'a>(
        &self, members: impl IntoIterator<Item = &'a MemoryDatabase>,
    ) -> Result<Vec<u8>, Anomaly> {
        let mut live = BTreeMap::new();
        for db in members {
            if live.insert(db.id, db).is_some() { return Err(invalid()); }
        }
        if !image_step::full_roster(live.len(), self.members.keys().eq(live.keys())) { return Err(invalid()); }
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&FORMAT.to_le_bytes());
        let out = &mut bytes;
        snapshot_write!(out, self.snapshot()?);
        self.write_families(&live, out, None)?;
        let digest = Sha256::digest(&bytes);
        for (&id, db) in &live {
            let tag = TokenSealer::new(id).seal::<FamilyDigest>(FORMAT.into(), &db.key, &digest)?;
            bytes.extend_from_slice(&tag.into_bytes());
        }
        Ok(bytes)
    }

    fn write_families(
        &self, live: &BTreeMap<Id, &MemoryDatabase>, out: &mut Vec<u8>,
        mut controls: Option<&mut BTreeMap<Id, Vec<u8>>>,
    ) -> Result<(), Anomaly> {
        for (&root, roster) in &self.roots {
            let first = *roster.values().next().ok_or_else(invalid)?;
            let anchor = live.get(&first).ok_or_else(invalid)?;
            let ledger = anchor.erasures.lock().expect("memory erase ledger");
            self.validate_family(root, &ledger, |id| live.get(&id).copied())?;
            let lineage = anchor.row_iids.seal_snapshot(&anchor.key, &root).map_err(|_| invalid())?;
            snapshot_write!(out, (root, lineage));
            ledger.encode_full_snapshot(DatabaseId(first), out)?;
            for id in roster.values() {
                let db = live.get(id).ok_or_else(invalid)?;
                if !image_step::same_lineage(Arc::ptr_eq(&db.erasures, &anchor.erasures), db.row_iids.same_key(&anchor.row_iids)) {
                    return Err(invalid());
                }
                let mut record = Vec::new();
                if let Some(parts) = controls.as_deref_mut() {
                    db.encode_member_controls(&ledger, &mut record, false)?;
                    if parts.insert(*id, record).is_some() { return Err(invalid()); }
                } else {
                    db.encode_member(&ledger, &mut record, false)?;
                    snapshot_write!(out, (id, record));
                }
            }
        }
        Ok(())
    }

    /// Reopen the exact live roster, each member with its own token key and
    /// one shared row identity and erasure ledger per lineage. Distinct calls
    /// share no mutable state, including history leases for pending purges.
    pub fn from_full_snapshot_bytes(
        keys: &BTreeMap<Id, [u8; 32]>, bytes: &[u8],
    ) -> Result<(Self, BTreeMap<Id, MemoryDatabase>), Anomaly> {
        let mut rest = authenticate(keys, bytes)?;
        let input = &mut rest;
        let directory: Vec<u8> = snapshot_read!(input);
        let mut index = Self::reopen(&directory)?;
        if !image_step::full_roster(keys.len(), index.members.keys().eq(keys.keys())) { return Err(invalid()); }
        let mut live = Members::new();
        index.read_families(keys, input, &mut live, None)?;
        if !image_step::image_consumed(input.len(), 0) { return Err(invalid()); }
        Ok((index, live))
    }

    fn read_families(
        &mut self, keys: &BTreeMap<Id, [u8; 32]>, input: &mut &[u8], live: &mut Members, mut records: Option<&mut BTreeMap<Id, Vec<u8>>>,
    ) -> Result<(), Anomaly> {
        for (&root, roster) in &self.roots {
            let first = *roster.values().next().ok_or_else(invalid)?;
            let lineage = read_lineage(keys, input, root, first)?;
            let mut heads = BTreeMap::new();
            let mut histories = BTreeMap::new();
            for &id in roster.values() {
                heads.insert(DatabaseId(id), self.head_at(id, self.epoch).ok_or_else(invalid)?);
                histories.insert(DatabaseId(id), Arc::new(MemberHistory::default()));
            }
            let ledger = Arc::new(Mutex::new(Family::decode_cohort(&heads, &histories, input)?));
            for &id in roster.values() {
                let record = read_member_record(id, input, records.as_deref_mut())?;
                let history = histories.remove(&DatabaseId(id)).ok_or_else(invalid)?;
                let db = MemoryDatabase::decode_member(
                    id, *keys.get(&id).ok_or_else(invalid)?, &mut record.as_slice(),
                    Arc::clone(&lineage), Arc::clone(&ledger), history,
                )?;
                self.members.get_mut(&id).ok_or_else(invalid)?.authority = Authority::bind(&db, A::MODE)?;
                if live.insert(id, db).is_some() { return Err(invalid()); }
            }
            let ledger = ledger.lock().expect("new memory erase ledger");
            self.validate_family(root, &ledger, |id| live.get(&id))?;
            link_births(&ledger, live)?;
        }
        Ok(())
    }

    fn validate_family<'a>(
        &self, root: Id, ledger: &Family, live: impl Fn(Id) -> Option<&'a MemoryDatabase>,
    ) -> Result<(), Anomaly> {
        let parents = self.read_edges(root, ledger)?;
        for &id in parents.keys() {
            if let Some(seal) = ledger.seal_record(DatabaseId(id)) { self.check_route(root, id, seal, &parents)?; }
        }
        self.validate_members(&parents, live)?;
        self.check_roster(root, &parents)
    }

    /// The parent of every identity of the ledger, which has to stand where the directory has it.
    fn read_edges(&self, root: Id, ledger: &Family) -> Result<Parents, Anomaly> {
        let mut parents = BTreeMap::new();
        for (id, parent, active) in ledger.snapshot_parents() {
            let placed = image_step::image_origin(
                active, self.root(id.0) == Some(root), self.retired_root(id.0) == Some(root),
                parent.is_some(), id.0 == root,
            );
            let retired = self.retired_birth(id.0).and_then(Birth::parent_cut).map(edge);
            if !placed || !image_w32_step::edge_holds(active, retired == parent) { return Err(invalid()); }
            parents.insert(id.0, parent);
        }
        Ok(parents)
    }

    /// A terminal decision outlives the route of every successor. Its physical birth edge remains even when the child has
    /// been dropped.
    fn check_route(&self, root: Id, id: Id, seal: &Terminal, parents: &Parents) -> Result<(), Anomaly> {
        let closing = seal.cut.basis.position();
        match &seal.route {
            TerminalRoute::Frozen => Ok(()),
            TerminalRoute::Successor { child, .. } => {
                self.check_successor(root, *child, (DatabaseId(id), Version(closing)), parents)
            }
            TerminalRoute::Split { source, children, .. } => {
                let source = source.unwrap_or(FamilyCut {
                    database: id, position: closing, time: Some(seal.cut.system_time),
                });
                children.iter().try_for_each(|target| self.check_target(root, target, source, parents))
            }
        }
    }

    /// Expiry and explicit discard can only retire a hidden preparation.
    fn was_published(&self, root: Id, id: Id) -> bool {
        let retired = self.retired.get(&id);
        family_w30_step::known_ancestor(
            self.published(id), retired.and_then(|entry| entry.root()) == Some(root),
            retired.and_then(|entry| entry.closure()).is_some(),
        )
    }

    fn check_successor(&self, root: Id, child: Id, cut: Edge, parents: &Parents) -> Result<(), Anomaly> {
        let birth = self.live_birth(child).or_else(|| self.retired_birth(child));
        if !image_w32_step::successor_stands(
            matches!(birth, Some(Birth::Fork { .. })), self.was_published(root, child), self.filter_digest(child).is_some(),
            parents.get(&child) == Some(&Some(cut)),
        ) {
            return Err(invalid());
        }
        Ok(())
    }

    fn check_target(&self, root: Id, target: &SplitTarget, source: FamilyCut, parents: &Parents) -> Result<(), Anomaly> {
        let child = target.child;
        if !image_w32_step::target_stands(
            self.was_published(root, child), parents.get(&child) == Some(&Some(edge(source))), self.members.contains_key(&child),
            self.fork_source(child) == Some(source), self.filter_digest(child) == Some(target.filter),
        ) {
            return Err(invalid());
        }
        Ok(())
    }

    fn check_roster(&self, root: Id, parents: &Parents) -> Result<(), Anomaly> {
        let roster = self.roots.get(&root).ok_or_else(invalid)?;
        let missing_live = roster.values().any(|id| !parents.contains_key(id));
        let missing_retired = self.retired.iter().any(|(id, origin)| origin.root() == Some(root) && !parents.contains_key(id));
        if !image_step::roster_complete(missing_live, missing_retired) { return Err(invalid()); }
        Ok(())
    }

    fn validate_members<'a>(
        &self, parents: &Parents,
        live: impl Fn(Id) -> Option<&'a MemoryDatabase>,
    ) -> Result<(), Anomaly> {
        for (&id, parent) in parents {
            let ancestors = ancestor_set(parents, parent)?;
            let Some(entry) = self.members.get(&id) else { continue };
            let db = live(id).ok_or_else(invalid)?;
            if !entry.authority.holds(db) { return Err(invalid()); }
            if let Some(source) = entry.origin.parent_cut() {
                let filtered = self.filter_digest(id).is_some();
                check_copy(entry, db, source, *parent == Some(edge(source)), filtered, live(source.database))?;
            }
            if !image_step::member_history(parent.map(|(_, cap)| cap.0), db.birth.cut, entry.ancestors == ancestors, db.member.is_some())
                || !image_step::head_matches(
                    self.head_at(id, self.epoch), db.head, entry.heads.front().map(|(_, pos)| *pos), db.retained_floor().0,
                )
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

/// Refuses a copy that is not what its order says. A retired direct parent, whose `origin` is `None`, can no longer supply its
/// history. Its edge remains in the authenticated erasure ledger.
fn check_copy(
    entry: &Member, db: &MemoryDatabase, source: FamilyCut, same_edge: bool, filtered: bool, origin: Option<&MemoryDatabase>,
) -> Result<(), Anomaly> {
    let timed = |db: &MemoryDatabase| db.history.get(&source.position).map(|entry| entry.state.time == source.time);
    let kept_root = matches!(entry.origin, Origin::Kept(_)).then_some(db.birth.root);
    let own = timed(db);
    let retained = origin.map(|origin| timed(origin) == Some(true));
    if !image_w32_step::copy_stands(same_edge, filtered, db.inherited_restores.is_none(), kept_root, source.position)
        || !image_w32_step::copy_timed(own, retained)
    { return Err(invalid()); }
    Ok(())
}

fn ancestor_set(parents: &Parents, parent: &Option<(DatabaseId, Version)>) -> Result<BTreeSet<Id>, Anomaly> {
    let mut ancestors = BTreeSet::new();
    let mut next = *parent;
    while let Some((ancestor, _)) = next {
        if !ancestors.insert(ancestor.0) { return Err(invalid()); }
        next = *parents.get(&ancestor.0).ok_or_else(invalid)?;
    }
    Ok(ancestors)
}

fn read_member_record(
    id: Id, input: &mut &[u8], records: Option<&mut BTreeMap<Id, Vec<u8>>>,
) -> Result<Vec<u8>, Anomaly> {
    if let Some(parts) = records { return parts.remove(&id).ok_or_else(invalid); }
    let (given, record): (Id, Vec<u8>) = snapshot_read!(input);
    if !image_step::record_named(u128::from_be_bytes(given), u128::from_be_bytes(id)) { return Err(invalid()); }
    Ok(record)
}

fn read_lineage(
    keys: &BTreeMap<Id, [u8; 32]>, input: &mut &[u8], root: Id, first: Id,
) -> Result<Arc<RowIidKey>, Anomaly> {
    let (given, wrapped): (Id, Vec<u8>) = snapshot_read!(input);
    if !image_step::record_named(u128::from_be_bytes(given), u128::from_be_bytes(root)) { return Err(invalid()); }
    let anchor = keys.get(&first).ok_or_else(invalid)?;
    let lineage = Arc::new(RowIidKey::open_snapshot(anchor, &root, &wrapped).map_err(|_| invalid())?);
    if let Some(key) = keys.get(&root) {
        let derived = RowIidKey::derive(key).map_err(|_| invalid())?;
        if !derived.same_key(&lineage) { return Err(invalid()); }
    }
    Ok(lineage)
}

fn authenticate<'a>(keys: &BTreeMap<Id, [u8; 32]>, bytes: &'a [u8]) -> Result<&'a [u8], Anomaly> {
    if keys.is_empty() { return Err(invalid()); }
    let tags_len = FamilyDigest::MAX_SEALED_BYTES.checked_mul(keys.len()).ok_or_else(invalid)?;
    let (body, tags) = bytes.split_at(image_step::body_length(bytes.len(), tags_len).ok_or_else(invalid)?);
    let body_after_magic = body.strip_prefix(MAGIC.as_slice()).ok_or_else(invalid)?;
    let (version, rest) = body_after_magic.split_first_chunk::<2>().ok_or_else(invalid)?;
    let version = u16::from_le_bytes(*version);
    if !image_step::format_matches(version, FORMAT) {
        return Err(other_format(format_args!("family format {version}"), format_args!("family format {FORMAT}")));
    }
    let digest = Sha256::digest(body);
    for ((&id, key), tag) in keys.iter().zip(tags.chunks_exact(FamilyDigest::MAX_SEALED_BYTES)) {
        let expected = TokenSealer::new(id).open::<FamilyDigest>(FORMAT.into(), key, tag)?;
        if expected.as_slice() != &digest[..] { return Err(invalid()); }
    }
    Ok(rest)
}

impl MemoryDatabase {
    /// The durable directory seals this map and the complete roster in a single envelope.
    pub(crate) fn family_opening(&self) -> ([u8; 16], [u8; 32]) { (self.id, self.key) }
}

impl MemoryDatabase {
    /// Each record edits the preceding retained cut of this member, even across a fork's gap.
    /// Both sides come from the current history, so a purge cannot put old content into an edit.
    pub(crate) fn journal_entry(&self, at: u64) -> Result<Option<Vec<u8>>, Anomaly> {
        if !image_w32_step::is_journaled(at, self.retention.floor) { return Ok(None); }
        let entry = self.history.get(&at).ok_or_else(invalid)?;
        let prior = self.history.range(..at).next_back().map(|(_, entry)| entry.as_ref());
        let mut bytes = Vec::new();
        super::super::snapshot::encode_cut(prior, entry, &mut bytes)?;
        Ok(Some(bytes))
    }

    /// The other record that can change when `at` is rewritten or collected.
    pub(crate) fn journal_successor(&self, at: u64) -> Option<u64> {
        self.history.range((Excluded(at), Unbounded)).next().map(|(&next, _)| next)
    }

    pub(crate) fn journal_edits(&self) -> Result<Option<imbl::OrdSet<u64>>, Anomaly> {
        Ok(self.member.as_ref().ok_or_else(invalid)?.changed())
    }

    pub(crate) fn journal_baseline(&self, pending: imbl::OrdSet<u64>) {
        self.member.as_ref().expect("validated live family member").begin_publication(pending);
    }
}

impl<A: FamilyWriters> FamilySet<A> {
    /// The directory authenticates this stream together with its independently
    /// addressable records. Offline exports carry their own per-member tags.
    pub(crate) fn journal_controls(
        &self, members: &[&MemoryDatabase], controls: &mut BTreeMap<Id, Vec<u8>>,
    ) -> Result<Vec<u8>, Anomaly> {
        let live: BTreeMap<_, _> = members.iter().map(|&db| (db.id, db)).collect();
        if !image_step::journal_roster(members.len(), live.len(), self.members.keys().eq(live.keys())) {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        let out = &mut bytes;
        snapshot_write!(out, self.snapshot()?);
        self.write_families(&live, out, Some(controls))?;
        Ok(bytes)
    }

    pub(crate) fn from_journal(
        keys: &BTreeMap<Id, [u8; 32]>, mut bytes: &[u8], mut records: BTreeMap<Id, Vec<u8>>,
    ) -> Result<(Self, Members), Anomaly> {
        let input = &mut bytes;
        let directory: Vec<u8> = snapshot_read!(input);
        let mut index = Self::reopen(&directory)?;
        if !image_step::journal_roster(keys.len(), index.members.len(), index.members.keys().eq(keys.keys())) {
            return Err(invalid());
        }
        let mut members = Members::new();
        index.read_families(keys, input, &mut members, Some(&mut records))?;
        if !image_step::image_consumed(input.len(), records.len()) { return Err(invalid()); }
        Ok((index, members))
    }
}

/// Identity of immutable entries in a detached snapshot. Weak references
/// cannot keep a retired cut alive or match a reused allocation.
#[derive(Default)]
pub(crate) struct SnapshotEntries(BTreeMap<u64, std::sync::Weak<super::super::Entry>>);

impl SnapshotEntries {
    pub(crate) fn capture(db: &MemoryDatabase) -> Self {
        Self(db.history.iter().map(|(&at, entry)| (at, std::sync::Arc::downgrade(entry))).collect())
    }

    /// Recovery can shed ended rows. Remember those positions for
    /// tombstones, but never reuse the pre-recovery bytes at the same slot.
    pub(crate) fn reopened(db: &MemoryDatabase) -> Result<Self, Anomaly> {
        let pending = db.journal_edits()?.ok_or_else(invalid)?;
        let mut entries = Self::capture(db);
        for at in pending {
            let previous = entries.0.get_mut(&at).ok_or_else(invalid)?;
            *previous = std::sync::Weak::new();
        }
        Ok(entries)
    }

    pub(crate) fn edits(&self, db: &MemoryDatabase) -> impl Iterator<Item = u64> {
        let retired = self.0.keys().filter(|at| !db.history.contains_key(*at)).copied();
        let changed = db.history.iter().filter_map(|(&at, entry)| {
            let same = self.0.get(&at).map(|prior| prior.ptr_eq(&std::sync::Arc::downgrade(entry)));
            image_w32_step::is_new(same).then_some(at)
        });
        retired.chain(changed)
    }
}
