//! R106's immutable digest sets. The ledger references the index by content hash, and the index references each page.

use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{erase_ledger::{corrupt, page_prefix, put_unit}, retirement};

const DIGEST_BYTES: usize = 32;
const PAGE_UNITS: usize = 4096;
const PAGE_BYTES: usize = PAGE_UNITS * DIGEST_BYTES;

type Hash = [u8; DIGEST_BYTES];

/// The root and bounds of one sorted, immutable digest set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DigestSet {
    pub root: Hash,
    pub count: u64,
    pub page_bytes: u32,
}

/// One imported bulk closure. Held units remain masked while their purge is excluded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BulkClosure {
    pub id: Hash,
    pub set: DigestSet,
    pub excluded: Option<DigestSet>,
}

impl BulkClosure {
    pub(super) fn commit_to(&self, digest: &mut Sha256) {
        digest.update(self.id);
        for set in [Some(self.set), self.excluded] {
            digest.update([u8::from(set.is_some())]);
            if let Some(set) = set {
                digest.update(set.root);
                digest.update(set.count.to_be_bytes());
                digest.update(set.page_bytes.to_be_bytes());
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    count: u64,
    pages: Vec<Page>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    first: Hash,
    last: Hash,
    digest: Hash,
    filter: XorFilter,
}

/// A negative test over a single immutable page. Positive answers require checking the exact digests.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct XorFilter {
    seed: u8,
    fingerprints: Bytes,
}

impl XorFilter {
    fn build(units: &[Hash]) -> Result<Self> {
        for seed in 0..=u8::MAX {
            if let Some(filter) = Self::try_build(units, seed) {
                return Ok(filter);
            }
        }
        Err(corrupt("Could not encode the bulk closure page filter"))
    }

    fn try_build(units: &[Hash], seed: u8) -> Option<Self> {
        let width = filter_width(units.len());
        let keys: Vec<_> = units.iter().map(|unit| filter_key(seed, width, unit)).collect();
        let mut degree = vec![0_u16; 3 * width];
        let mut index = vec![0; 3 * width];
        for (at, (slots, _)) in keys.iter().enumerate() {
            for &slot in slots {
                degree[slot] += 1;
                index[slot] ^= at;
            }
        }
        let mut singletons: Vec<_> = (0..degree.len()).filter(|&slot| degree[slot] == 1).collect();
        let mut peeled = Vec::new();
        while let Some(slot) = singletons.pop() {
            if degree[slot] != 1 { continue; }
            let at = index[slot];
            peeled.push((slot, at));
            for neighbor in keys[at].0 {
                degree[neighbor] -= 1;
                index[neighbor] ^= at;
                if degree[neighbor] == 1 {
                    singletons.push(neighbor);
                }
            }
        }
        if peeled.len() != units.len() { return None; }
        let mut fingerprints = vec![0; 3 * width];
        for (slot, at) in peeled.into_iter().rev() {
            let (slots, fingerprint) = keys[at];
            let assigned = slots.into_iter().fold(fingerprint, |value, neighbor| value ^ fingerprints[neighbor]);
            fingerprints[slot] = assigned;
        }
        Some(Self { seed, fingerprints: Bytes::from(fingerprints) })
    }

    fn may_contain(&self, unit: &Hash) -> bool {
        let (slots, fingerprint) = filter_key(self.seed, self.fingerprints.len() / 3, unit);
        slots.into_iter().fold(fingerprint, |value, slot| value ^ self.fingerprints[slot]) == 0
    }
}

fn filter_width(count: usize) -> usize {
    count.div_ceil(2).max(4)
}

fn filter_key(seed: u8, width: usize, unit: &Hash) -> ([usize; 3], u8) {
    let mut hash = Sha256::new_with_prefix(b"rtdb/bulk-closure/xor-filter/v1\0");
    hash.update([seed]);
    hash.update(unit);
    let digest: Hash = hash.finalize().into();
    let (words, _) = digest.as_chunks::<4>();
    let slots = std::array::from_fn(|slot| slot * width + u32::from_be_bytes(words[slot]) as usize % width);
    (slots, digest[12])
}

/// The ledger address fixes the lifetime of these objects, including their keys after a partial publication.
#[derive(Clone, Copy)]
pub(super) struct DigestPages<'a> {
    domain: &'a str,
    issuer: Uuid,
    position: u64,
}

impl<'a> DigestPages<'a> {
    pub(super) fn new(domain: &'a str, issuer: Uuid, position: u64) -> Self {
        Self { domain, issuer, position }
    }

    fn key(&self, kind: &str, hash: Hash) -> Result<ObjectKey> {
        let hex: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
        let name = format!("bulk-{kind}-{hex}");
        Ok(page_prefix(self.domain, self.issuer, self.position)?.join(&ObjectKey::new(name)?)?)
    }

    pub(super) async fn write(&self, sealing: &UnitStore, digests: &[[u8; 32]]) -> Result<DigestSet> {
        if digests.is_empty() || !digests.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(corrupt("Bulk closure digests must be nonempty and strictly ordered"));
        }
        let count = digests.len() as u64;
        let mut pages = Vec::new();
        for chunk in digests.chunks(PAGE_UNITS) {
            let bytes = Bytes::from(chunk.as_flattened().to_vec());
            let digest = content_hash(b"page", &bytes);
            put_unit(sealing, self.key("page", digest)?, bytes).await?;
            let filter = XorFilter::build(chunk)?;
            pages.push(Page { first: chunk[0], last: chunk[chunk.len() - 1], digest, filter });
        }
        let mut bytes = Vec::new();
        ciborium::into_writer(&Index { count, pages }, &mut bytes).map_err(corrupt)?;
        let root = content_hash(b"index", &bytes);
        put_unit(sealing, self.key("index", root)?, Bytes::from(bytes)).await?;
        Ok(DigestSet { root, count, page_bytes: PAGE_BYTES as u32 })
    }

    async fn read(&self, store: &UnitStore, kind: &str, hash: Hash) -> Result<Bytes> {
        retirement::require_entry(store, self.domain, self.issuer, self.position).await?;
        let read = store.read_object(&self.key(kind, hash)?, ObjectRead::Whole).await;
        retirement::require_entry(store, self.domain, self.issuer, self.position).await?;
        Ok(read?)
    }

    async fn index(&self, store: &UnitStore, set: DigestSet) -> Result<Index> {
        if set.count == 0 || set.page_bytes != PAGE_BYTES as u32 {
            return Err(corrupt("Invalid bulk closure digest set bounds"));
        }
        let bytes = self.read(store, "index", set.root).await?;
        if content_hash(b"index", &bytes) != set.root {
            return Err(corrupt("Bulk closure index does not match its digest"));
        }
        let index: Index = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
        if index.count != set.count || index.pages.len() as u64 != set.count.div_ceil(PAGE_UNITS as u64)
            || index.pages.iter().enumerate().any(|(at, page)| {
                page.first > page.last || page.filter.fingerprints.len() != 3 * filter_width(page_count(set, at))
            })
            || !index.pages.windows(2).all(|pair| pair[0].last < pair[1].first)
        {
            return Err(corrupt("Invalid bulk closure index"));
        }
        Ok(index)
    }

    async fn read_page(&self, store: &UnitStore, range: &Page, count: usize) -> Result<Vec<Hash>> {
        let bytes = self.read(store, "page", range.digest).await?;
        if bytes.len() != count * DIGEST_BYTES || content_hash(b"page", &bytes) != range.digest {
            return Err(corrupt("Bulk closure page does not match its index"));
        }
        let (values, _) = bytes.as_chunks::<DIGEST_BYTES>();
        if values.first() != Some(&range.first) || values.last() != Some(&range.last)
            || !values.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err(corrupt("Bulk closure page is not in its indexed range"));
        }
        Ok(values.to_vec())
    }

    pub(super) async fn keys(&self, store: &UnitStore, set: DigestSet) -> Result<Vec<ObjectKey>> {
        let index = self.index(store, set).await?;
        std::iter::once(self.key("index", set.root)).chain(index.pages.iter().map(|page| self.key("page", page.digest))).collect()
    }

    pub(super) async fn page(&self, store: &UnitStore, set: DigestSet, index: usize) -> Result<Option<Vec<Hash>>> {
        let listed = self.index(store, set).await?;
        let Some(range) = listed.pages.get(index) else { return Ok(None) };
        let count = page_count(set, index);
        self.read_page(store, range, count).await.map(Some)
    }

    pub(super) async fn contains(&self, store: &UnitStore, set: DigestSet, digest: &[u8; 32]) -> Result<bool> {
        let index = self.index(store, set).await?;
        let at = index.pages.partition_point(|page| page.last < *digest);
        let Some(range) = index.pages.get(at) else { return Ok(false) };
        if *digest < range.first || !range.filter.may_contain(digest) { return Ok(false); }
        let page = self.read_page(store, range, page_count(set, at)).await?;
        Ok(page.binary_search(digest).is_ok())
    }

    /// Opens each candidate page at most once and verifies filter hits against the digests.
    pub(super) async fn intersects(&self, store: &UnitStore, set: DigestSet, units: &BTreeSet<Hash>) -> Result<bool> {
        let (Some(first), Some(last)) = (units.first(), units.last()) else { return Ok(false) };
        let index = self.index(store, set).await?;
        let start = index.pages.partition_point(|page| page.last < *first);
        let stop = index.pages.partition_point(|page| page.first <= *last);
        for (at, range) in index.pages.iter().enumerate().take(stop).skip(start) {
            let candidates = || units.range(range.first..=range.last).filter(|unit| range.filter.may_contain(unit));
            if candidates().next().is_none() {
                continue;
            }
            let page = self.read_page(store, range, page_count(set, at)).await?;
            if candidates().any(|unit| page.binary_search(unit).is_ok()) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn exclude(&self, store: &UnitStore, set: DigestSet, units: &mut Vec<Hash>) -> Result<()> {
        let (Some(first), Some(last)) = (units.first(), units.last()) else { return Ok(()) };
        let index = self.index(store, set).await?;
        let start = index.pages.partition_point(|page| page.last < *first);
        let stop = index.pages.partition_point(|page| page.first <= *last);
        let mut excluded = Vec::new();
        for (at, range) in index.pages.iter().enumerate().take(stop).skip(start) {
            let candidates = units.partition_point(|unit| *unit < range.first)..units.partition_point(|unit| *unit <= range.last);
            if units[candidates].iter().any(|unit| range.filter.may_contain(unit)) {
                excluded.extend(self.read_page(store, range, page_count(set, at)).await?);
            }
        }
        units.retain(|unit| excluded.binary_search(unit).is_err());
        Ok(())
    }

    pub(super) async fn covered_by(&self, store: &UnitStore, set: DigestSet, purged: &BTreeSet<Hash>) -> Result<bool> {
        if (purged.len() as u64) < set.count {
            return Ok(false);
        }
        let index = self.index(store, set).await?;
        for (page, range) in index.pages.iter().enumerate() {
            if self.read_page(store, range, page_count(set, page)).await?.iter().any(|unit| !purged.contains(unit)) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) async fn all(&self, store: &UnitStore, set: DigestSet, limit: u64) -> Result<Vec<Hash>> {
        let bytes = set.count.saturating_mul(DIGEST_BYTES as u64);
        if bytes > limit {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::ERASE_LEDGER_BUDGET,
                "The bulk closure exceeds the lineage erase read budget"));
        }
        let index = self.index(store, set).await?;
        let mut units = Vec::new();
        for (page, range) in index.pages.iter().enumerate() {
            units.extend(self.read_page(store, range, page_count(set, page)).await?);
        }
        Ok(units)
    }
}

fn page_count(set: DigestSet, page: usize) -> usize {
    (set.count - page as u64 * PAGE_UNITS as u64).min(PAGE_UNITS as u64) as usize
}

fn content_hash(kind: &[u8], bytes: &[u8]) -> Hash {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/bulk-closure/digest-set/v1\0");
    hash.update(kind);
    hash.update([0]);
    hash.update(bytes);
    hash.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_page_keys_keep_the_pre_r130_names() {
        let pages = DigestPages::new("test", Uuid::from_u128(1), 0x42);
        let digest = [0xab; 32];

        assert_eq!(
            pages.key("page", digest).unwrap().as_str(),
            concat!(
                "data/test/erase-ledger/pages/00000000000000000000000000000001/0000000000000042/",
                "bulk-page-abababababababababababababababababababababababababababababababab",
            ),
        );
    }

    #[tokio::test]
    async fn bulk_retirement_checks_exact_coverage_across_digest_pages() {
        let store = rtdb_unit_store::memory::writer();
        let pages = DigestPages::new("test", Uuid::from_u128(1), 0x42);
        let digests: Vec<_> = (0..=PAGE_UNITS as u64).map(|index| {
            let mut digest = [0; 32];
            digest[..8].copy_from_slice(&index.to_be_bytes());
            digest
        }).collect();
        let set = pages.write(&store, &digests).await.unwrap();
        let mut covered: BTreeSet<_> = digests.iter().copied().collect();
        assert!(pages.covered_by(&store, set, &covered).await.unwrap());
        covered.remove(&digests[PAGE_UNITS]);
        covered.insert([0xff; 32]);
        assert!(!pages.covered_by(&store, set, &covered).await.unwrap());
    }
}
