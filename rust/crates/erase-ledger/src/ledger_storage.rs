//! Physical ledger objects, their keys and the evidence bound to a stored entry.

use std::{collections::{BTreeMap, BTreeSet}, time::Duration};

use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_fold_core::erasure::{EraseInflight, EraseMark, ErasedSubjects};
use rtdb_storage_encoding::{id::{Iid, TableRef}, ordered_hex, page_layout::FIXED};
use rtdb_unit_contract::{scoped_path::ScopedObjectPath, unit_name::{KeyFamily, UnitName}};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::finished;

// Keep UUID boundaries without one CBOR integer per octet.
mod packed_scope {
    use serde::{Deserializer, Serializer, de::{Error, Visitor}};

    pub fn serialize<S: Serializer>(scope: &[[u8; 16]], serializer: S) -> Result<S::Ok, S::Error> {
        if scope.is_empty() || scope.len() > 2 * rtdb_unit_store::lineage::MAX_CLOSURE_MEMBERS {
            return Err(serde::ser::Error::custom("Invalid custody scope length"));
        }
        serializer.serialize_bytes(scope.as_flattened())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<[u8; 16]>, D::Error> {
        struct Scope;

        impl Visitor<'_> for Scope {
            type Value = Vec<[u8; 16]>;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a nonempty byte string of complete custody identities")
            }

            fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
                let (scope, rest) = bytes.as_chunks::<16>();
                if !rest.is_empty() || scope.is_empty() || scope.len() > 2 * rtdb_unit_store::lineage::MAX_CLOSURE_MEMBERS {
                    return Err(E::invalid_length(bytes.len(), &self));
                }
                Ok(scope.to_vec())
            }
        }

        deserializer.deserialize_bytes(Scope)
    }
}

pub(super) const ENTRY: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/erase-entry/v1\0");
pub(super) const PAGE: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/erase-page/v1\0");

/// What an object of the ledger holds behind `tag`, which is checked before the object is decoded.
pub(super) fn tagged<'a>(tag: &[u8], bytes: &'a [u8]) -> Result<&'a [u8]> {
    rtdb_storage_encoding::format_tag::body(tag, bytes).ok_or_else(|| corrupt("An erase ledger object has another format version"))
}

/// One erase: the tables it removed subjects from, each with how many pages of them the entry holds, and its scope:
/// the issuer and every historical descendant reached through permanent custody edges.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// Which entry of its ledger this one is, from 1, the retired ones counted. Entries read in order show a missing one.
    pub number: u64,
    /// Typed erase operations in the applied branch, distinct from row event ordinals.
    pub erase_ordinals: BTreeSet<u32>,
    pub tables: Vec<(TableRef, u32)>,
    pub t_e: Timestamp,
    pub erase_by: Timestamp,
    #[serde(with = "packed_scope")]
    pub scope: Vec<[u8; 16]>,
    /// A later opener without the original recovery mount cannot certify this erase.
    pub recovery_bucket: Option<String>,
    /// `T_INFLIGHT` when the erase was recorded, in microseconds: the bound its receipt states and every read of work
    /// opened before it is held to, whatever the cell's bound is later.
    pub inflight_micros: u64,
    /// The units an erase by unit closed, each by its domain-separated digest (`rtdb_storage_encoding::key_id::KeyId`), so
    /// the ledger holds no plaintext unit: every database of the fork family refuses a later write of a row carrying
    /// one. Empty for an erase of whole subjects.
    pub units: Vec<[u8; 32]>,
    /// The set of names that holds the pages: the first, unless a page that says something else stood there already.
    #[serde(default, skip_serializing_if = "is_first_set")]
    pub page_set: u32,
    /// The family erases this entry resolves, each by its issuer and its position in the issuer's log: an entry of a
    /// fork family member, not of the erase's issuer, naming the versions of the member's own history that carry one of
    /// the erase's units. Empty for an erase the database issued itself, which every other member of its family owes
    /// such a resolution once it closed a unit.
    pub resolves: Vec<([u8; 16], u64)>,
    /// Whether this erase by unit closed its units and left rows to later entries of the same ledger. Those name them,
    /// and the last of those resolves this erase.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rows_owed: bool,
    /// The erase by unit whose rows this entry names in part, by its issuer and position. The entry that resolves the erase
    /// follows in the same ledger. To its own ledger a part is an erase of exact versions like any other.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub part_of: Option<([u8; 16], u64)>,
    /// Identities of payload-free carries applied with this erase by its owner.
    #[serde(deserialize_with = "crate::purge::decode_kept_totals")]
    pub kept_totals: BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
}

fn is_first_set(set: &u32) -> bool { *set == 0 }

impl Entry {
    /// A descendant in an originating unit erase needs its family claim or disposal.
    /// Coverage alone does not establish that the member's staging was clear.
    pub fn discharged_by(&self, issuer: [u8; 16], settlement: &crate::purge::DurableSettlement) -> bool {
        let members: Vec<finished::Member> = self.scope.iter().map(|db| finished::Member {
            issuer: *db == issuer,
            evidence: settlement.members.get(&rtdb_storage_encoding::coord::DatabaseId(*db)).map(evidence_of),
        }).collect();
        finished::is_discharged(finished::needs_claims(self.units.len(), self.resolves.len()), &members)
    }

    pub fn scope(&self) -> Vec<Uuid> {
        self.scope.iter().copied().map(Uuid::from_bytes).collect()
    }

    pub fn inflight(&self) -> Result<EraseInflight> {
        EraseInflight::recorded(Duration::from_micros(self.inflight_micros))
    }
}

/// Of which kind the evidence of a member's discharge is. A new kind of discharge has to be placed here.
pub(super) fn evidence_of(discharge: &crate::purge::MemberDischarge) -> finished::Evidence {
    use crate::purge::MemberDischarge;
    match discharge {
        MemberDischarge::CoveredThrough(_) => finished::Evidence::Covered,
        MemberDischarge::RewrittenAt(_) => finished::Evidence::Claimed,
        MemberDischarge::ClearAt(_) => finished::Evidence::Claimed,
        MemberDischarge::Disposed { .. } => finished::Evidence::Disposed,
    }
}

/// The directory of `issuer`'s entries in `domain`.
pub(super) fn entries(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/erase-ledger"), issuer)?)
}

/// The directory of the pages of `issuer`'s entries in `domain`.
pub(super) fn pages(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/erase-ledger/pages"), issuer)?)
}

pub(super) fn parse_hex_position(segment: &str, key: &ObjectKey) -> Result<u64> {
    ordered_hex::parse_u64_hex16(segment)
        .ok_or_else(|| corrupt(format!("Erase-ledger key {} has a malformed position segment", key.as_str())))
}

pub async fn put_once(sealing: &UnitStore, key: &ObjectKey) -> Result<()> {
    match put_unit(sealing, key.clone(), Bytes::new()).await {
        Ok(()) | Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Seals `bytes` through `sealing` as the unit at `key`; a retry of the same bytes is a completed write.
pub async fn put_unit(sealing: &UnitStore, key: ObjectKey, bytes: Bytes) -> rtdb_unit_contract::error::Result<()> {
    sealing.put_unit(&UnitName::new(key)?, &FIXED, bytes).await.map(drop)
}

pub(super) fn entry_key(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(entries(domain, issuer)?.object(format!("{position:016x}"))?)
}

/// Pages live outside the entry directory, so that a listing of it names only entries. All sets of an entry's position lie
/// under one prefix, so its retirement removes also the pages that no entry names.
pub fn page_key(domain: &str, issuer: Uuid, position: u64, set: u32, table: usize, page: u32) -> Result<ObjectKey> {
    let name = if is_first_set(&set) { format!("{table:08x}.{page:08x}") } else { format!("{table:08x}.{page:08x}.{set:08x}") };
    Ok(page_prefix(domain, issuer, position)?.join(&ObjectKey::new(name)?)?)
}

pub(super) fn page_prefix(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(pages(domain, issuer)?.object(format!("{position:016x}"))?)
}

pub(super) fn corrupt(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_LEDGER, error.to_string())
}

/// The physical entry objects still present, including objects whose retirement sweep may be interrupted.
pub async fn stored_positions(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Vec<u64>> {
    Ok(stored_listing(store, domain, issuer).await?.into_value())
}

/// Retain the projection of one ledger directory with the span of the whole provider walk.
/// A later listing failure takes precedence over an earlier malformed name.
pub(super) async fn fold_ledger_names<T>(
    store: &UnitStore, directory: &ScopedObjectPath, initial: T, mut take: impl FnMut(&mut T, ObjectKey) -> Result<()>,
) -> Result<rtdb_blob::Listing<T>> {
    let prefix = directory.key();
    if KeyFamily::directory_space(prefix).is_none() || KeyFamily::archive_manifest_in(prefix)?.is_some() {
        return Err(rtdb_unit_contract::error::Error::InvalidInventory { key: prefix.to_string() }.into());
    }
    let mut pages = rtdb_blob::Gathering::begin(initial);
    let mut parsed = Ok(());
    while let Some(after) = pages.asks() {
        let answer = store.list_page(prefix, after, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT).await;
        let page = pages.take(answer, Some(prefix))?;
        parsed = parsed.and_then(|()| page.entries.into_iter().try_for_each(|object| take(pages.held(), object.key)));
    }
    let whole = pages.finish(Some(prefix))?;
    parsed?;
    Ok(whole)
}

pub(super) async fn stored_listing(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<rtdb_blob::Listing<Vec<u64>>> {
    let directory = entries(domain, issuer)?;
    let listing = fold_ledger_names(store, &directory, Vec::new(), |positions, key| {
        let Some(tail) = directory.name(key.as_str()) else {
            return Err(corrupt(format!("Unexpected erase-ledger key {}", key.as_str())));
        };
        if tail.contains('/') {
            return Err(corrupt(format!("Unexpected extra segment in erase-ledger key {}", key.as_str())));
        }
        positions.push(parse_hex_position(tail, &key)?);
        Ok(())
    }).await?;
    Ok(listing.map(|mut positions| {
        positions.sort_unstable();
        positions
    }))
}

pub(super) fn decode_entry(bytes: &[u8]) -> Result<Entry> {
    rtdb_storage_encoding::cbor_record::decode(tagged(ENTRY, bytes)?).map_err(corrupt)
}

fn hash_table_name(hash: &mut sha2::Sha256, table: &TableRef) {
    use sha2::Digest;
    for name in [&table.schema, &table.table] {
        hash.update((name.len() as u64).to_be_bytes());
        hash.update(name.as_bytes());
    }
}

fn hash_table_subjects(hash: &mut sha2::Sha256, tables: &BTreeMap<TableRef, BTreeMap<Iid, u64>>) {
    use sha2::Digest;
    hash.update((tables.len() as u64).to_be_bytes());
    for (table, iids) in tables {
        hash_table_name(hash, table);
        hash.update((iids.len() as u64).to_be_bytes());
        for (iid, ordinal) in iids {
            hash.update(iid.0);
            hash.update(ordinal.to_be_bytes());
        }
    }
}

fn hash_table_versions(hash: &mut sha2::Sha256, versions: &BTreeMap<TableRef, BTreeMap<Iid, BTreeSet<EraseMark>>>) {
    use sha2::Digest;
    hash.update((versions.len() as u64).to_be_bytes());
    for (table, iids) in versions {
        hash_table_name(hash, table);
        hash.update((iids.len() as u64).to_be_bytes());
        for (iid, versions) in iids {
            hash.update(iid.0);
            hash.update((versions.len() as u64).to_be_bytes());
            for version in versions {
                hash.update(version.time.0.to_be_bytes());
                hash.update(version.version.to_be_bytes());
                hash.update(version.ordinal.to_be_bytes());
            }
        }
    }
}

/// Binds the committed closure and version selectors under the scope key attachment rule.
pub fn family_mask_digest(issuer: Uuid, units: &[[u8; 32]], subjects: &ErasedSubjects) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut hash = Sha256::new();
    hash.update(b"rtdb.family-mask.hold-attachments.v1\0");
    hash.update(issuer.as_bytes());
    hash.update(subjects.version.to_be_bytes());
    hash.update(subjects.t_e.0.to_be_bytes());
    let units: BTreeSet<_> = units.iter().collect();
    hash.update((units.len() as u64).to_be_bytes());
    for unit in units {
        hash.update(unit);
    }
    hash_table_subjects(&mut hash, &subjects.tables);
    hash_table_versions(&mut hash, &subjects.versions);
    hash.finalize().into()
}

pub(crate) fn fresh(entropy: &dyn bijection_effects::Entropy) -> Result<Uuid> {
    rtdb_effects::entropy::uuid_from(entropy).map(Uuid::from_bytes).map_err(|_| rtdb_value::errors::entropy_failed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custody_scope_is_one_byte_string_and_refuses_partial_identities() {
        use ciborium::value::Value;

        #[derive(Serialize, Deserialize)]
        struct Frozen(#[serde(with = "packed_scope")] Vec<[u8; 16]>);

        let scope = vec![[0xff; 16], [0; 16]];
        let encoded = Value::serialized(&Frozen(scope.clone())).unwrap();
        assert_eq!(encoded, Value::Bytes(scope.as_flattened().to_vec()));
        let open = |value: &Value| {
            let mut bytes = Vec::new();
            ciborium::into_writer(value, &mut bytes).unwrap();
            ciborium::from_reader::<Frozen, _>(bytes.as_slice())
        };
        assert_eq!(open(&encoded).unwrap().0, scope);
        for malformed in [Value::Bytes(vec![]), Value::Bytes(vec![0; 31]), Value::serialized(&scope).unwrap()] {
            assert!(open(&malformed).is_err());
        }
    }
}
