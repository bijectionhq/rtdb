//! An offline image of a quiescent directory. Authenticate every live member
//! before parsing the directory. All mutable histories and erase ledgers are
//! constructed off to the side and returned together only after validation.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use rtdb_crypto::row_iid::RowIidKey;
use rtdb_index::read_token::{TokenPayload, TokenSealer};
use rtdb_value::{coord::DatabaseId, error::Anomaly};
use sha2::{Digest as _, Sha256};

use super::{Families, Id, MemoryDatabase};
use super::super::{purge::{Family, MemberHistory}, snapshot::{invalid, other_format}};

const MAGIC: &[u8; 8] = b"RTDBFAMS";
const FORMAT: u16 = 2;

struct FamilyDigest;
impl TokenPayload for FamilyDigest {
    const PURPOSE: &'static str = "rtdb.typed-memory/family-snapshot/v1";
    const MAX_BYTES: usize = 32;
    fn invalid() -> Anomaly { invalid() }
}

type Members = BTreeMap<Id, MemoryDatabase>;

/// Mutable leases never cross an image boundary. Only live direct parents
/// own a hold and each hold points to the independently reopened child.
pub(super) fn link_births(ledger: &Family, live: &mut Members) -> Result<(), Anomaly> {
    for (id, parent, active) in ledger.snapshot_parents() {
        let Some((parent, cut)) = parent else { continue };
        if !active || !live.contains_key(&parent.0) { continue; }
        let mut child = live.remove(&id.0).ok_or_else(invalid)?;
        let source = live.get(&parent.0).ok_or_else(invalid)?;
        if cut.0 < source.retained_floor().0 || cut.0 > source.head || child.birth != cut.0
            || child.inherited_restore != source.inherited_through(cut.0)
        { return Err(invalid()); }
        source.retention.link_birth(cut.0, &mut child.retention);
        live.insert(id.0, child);
    }
    Ok(())
}

impl Families {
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
        if live.is_empty() || !self.members.keys().eq(live.keys()) { return Err(invalid()); }
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&FORMAT.to_le_bytes());
        let out = &mut bytes;
        snapshot_write!(out, self.snapshot()?);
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
                if !Arc::ptr_eq(&db.erasures, &anchor.erasures) || !db.row_iids.same_key(&anchor.row_iids) {
                    return Err(invalid());
                }
                let mut record = Vec::new();
                db.encode_member(&ledger, &mut record, false)?;
                snapshot_write!(out, (id, record));
            }
        }
        let digest = Sha256::digest(&bytes);
        for (&id, db) in &live {
            let tag = TokenSealer::new(id).seal::<FamilyDigest>(FORMAT.into(), &db.key, &digest)?;
            bytes.extend_from_slice(&tag.into_bytes());
        }
        Ok(bytes)
    }

    /// Reopen the exact live roster, each member with its own token key and
    /// one shared row identity and erasure ledger per lineage. Distinct calls
    /// share no mutable state, including history leases for pending purges.
    pub fn from_full_snapshot_bytes(
        keys: &BTreeMap<Id, [u8; 32]>, bytes: &[u8],
    ) -> Result<(Self, BTreeMap<Id, MemoryDatabase>), Anomaly> {
        if keys.is_empty() { return Err(invalid()); }
        let tags_len = FamilyDigest::MAX_SEALED_BYTES.checked_mul(keys.len()).ok_or_else(invalid)?;
        let (body, tags) = bytes.split_at(bytes.len().checked_sub(tags_len).ok_or_else(invalid)?);
        let body_after_magic = body.strip_prefix(MAGIC.as_slice()).ok_or_else(invalid)?;
        let (version, mut rest) = body_after_magic.split_first_chunk::<2>().ok_or_else(invalid)?;
        let version = u16::from_le_bytes(*version);
        if version != FORMAT {
            return Err(other_format(format_args!("family format {version}"), format_args!("family format {FORMAT}")));
        }
        let digest = Sha256::digest(body);
        for ((&id, key), tag) in keys.iter().zip(tags.chunks_exact(FamilyDigest::MAX_SEALED_BYTES)) {
            let expected = TokenSealer::new(id).open::<FamilyDigest>(FORMAT.into(), key, tag)?;
            if expected.as_slice() != &digest[..] { return Err(invalid()); }
        }
        let input = &mut rest;
        let directory: Vec<u8> = snapshot_read!(input);
        let index = Self::reopen(&directory)?;
        if !index.members.keys().eq(keys.keys()) { return Err(invalid()); }
        let mut live = Members::new();
        for (&root, roster) in &index.roots {
            let first = *roster.values().next().ok_or_else(invalid)?;
            let (given, wrapped): (Id, Vec<u8>) = snapshot_read!(input);
            if given != root { return Err(invalid()); }
            let anchor = keys.get(&first).ok_or_else(invalid)?;
            let lineage = Arc::new(RowIidKey::open_snapshot(anchor, &root, &wrapped).map_err(|_| invalid())?);
            if let Some(key) = keys.get(&root) {
                let derived = RowIidKey::derive(key).map_err(|_| invalid())?;
                if !derived.same_key(&lineage) { return Err(invalid()); }
            }
            let mut heads = BTreeMap::new();
            let mut histories = BTreeMap::new();
            for &id in roster.values() {
                heads.insert(DatabaseId(id), index.head_at(id, index.epoch).ok_or_else(invalid)?);
                histories.insert(DatabaseId(id), Arc::new(MemberHistory::default()));
            }
            let ledger = Arc::new(Mutex::new(Family::decode_cohort(&heads, &histories, input)?));
            for &id in roster.values() {
                let (given, record): (Id, Vec<u8>) = snapshot_read!(input);
                if given != id { return Err(invalid()); }
                let history = histories.remove(&DatabaseId(id)).ok_or_else(invalid)?;
                let db = MemoryDatabase::decode_member(
                    id, *keys.get(&id).ok_or_else(invalid)?, &mut record.as_slice(),
                    Arc::clone(&lineage), Arc::clone(&ledger), history,
                )?;
                if live.insert(id, db).is_some() { return Err(invalid()); }
            }
            let ledger = ledger.lock().expect("new memory erase ledger");
            index.validate_family(root, &ledger, |id| live.get(&id))?;
            link_births(&ledger, &mut live)?;
        }
        if !input.is_empty() { return Err(invalid()); }
        Ok((index, live))
    }

    fn validate_family<'a>(
        &self, root: Id, ledger: &Family, live: impl Fn(Id) -> Option<&'a MemoryDatabase>,
    ) -> Result<(), Anomaly> {
        let mut parents = BTreeMap::new();
        for (id, parent, active) in ledger.snapshot_parents() {
            if active {
                if self.root(id.0) != Some(root) { return Err(invalid()); }
            } else if self.retired.get(&id.0) != Some(&root) {
                return Err(invalid());
            }
            if parent.is_none() != (id.0 == root) { return Err(invalid()); }
            parents.insert(id.0, parent);
        }
        for (&id, parent) in &parents {
            let mut ancestors = BTreeSet::new();
            let mut next = *parent;
            while let Some((ancestor, _)) = next {
                if !ancestors.insert(ancestor.0) { return Err(invalid()); }
                next = *parents.get(&ancestor.0).ok_or_else(invalid)?;
            }
            let Some(entry) = self.members.get(&id) else { continue };
            let db = live(id).ok_or_else(invalid)?;
            if entry.ancestors != ancestors || db.member.is_none()
                || parent.map_or(0, |(_, cap)| cap.0) != db.birth
                || self.head_at(id, self.epoch) != Some(db.head)
                || entry.heads.front().is_none_or(|(_, pos)| *pos < db.retained_floor().0)
            {
                return Err(invalid());
            }
        }
        if self.roots.get(&root).ok_or_else(invalid)?.values().any(|id| !parents.contains_key(id))
            || self.retired.iter().any(|(id, origin)| *origin == root && !parents.contains_key(id))
        {
            return Err(invalid());
        }
        Ok(())
    }
}


impl MemoryDatabase {
    /// The durable directory seals this map and the complete roster in a single envelope.
    pub(crate) fn family_opening(&self) -> ([u8; 16], [u8; 32]) { (self.id, self.key) }
}
