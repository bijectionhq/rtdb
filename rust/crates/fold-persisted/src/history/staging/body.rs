use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use bytes::Bytes;
use rtdb_format::cow_page::{self, PageDescriptor, RootRef, Row};
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, unit_digest::{ProtectedUnits, UnitDigest}};
use sha2::{Digest as _, Sha256};

use rtdb_cow_tree::{AllocatedPageStore, Edit, PageReader};

use super::{PartBody, StagingPartRef};

const BODY_PAGE_BYTES: usize = 64 << 10;
// RootRef's fixed encoding plus the protobuf tag and length for each direct page.
const PROTECTED_PAGE_REFERENCE_BYTES: u64 = 8 + 24 + 41 + 2;

impl StagingPartRef {
    pub fn digest_body(bytes: &[u8]) -> Digest {
        Sha256::new_with_prefix(b"rtdb.tx/staged-publication/part/v2\0").chain_update(bytes).finalize().into()
    }

    pub fn protected_reference_bytes(&self) -> u64 {
        match self.body {
            PartBody::Tree(_) => 0,
            PartBody::Protected { .. } => Self::charge_protected_references(self.body_bytes),
        }
    }

    pub fn extension_bytes(&self) -> u64 {
        self.protected_reference_bytes() + self.unchanged_prefix.as_ref().map_or(0, super::StagedUnchangedPrefix::charged_bytes)
            + self.decision_fold_set.as_ref().map_or(0, super::StagedFoldSet::charged_bytes)
            + self.lease_until.map_or(0, |_| Self::LEASE_BYTES)
    }

    pub fn charge_protected_references(body_bytes: u64) -> u64 {
        body_bytes.div_ceil(BODY_PAGE_BYTES as u64) * PROTECTED_PAGE_REFERENCE_BYTES
    }

    /// Writes one canonical body under the digest its Stage compared to the directory.
    pub async fn store_body(
        pages: &dyn AllocatedPageStore, memory: &Arc<MemoryBudget>, bytes: &[u8], digest: Digest, units: BTreeSet<UnitDigest>,
    ) -> Result<Self> {
        if let Some(protected) = ProtectedUnits::new(units) {
            let mut chunks = Vec::new();
            for chunk in bytes.chunks(BODY_PAGE_BYTES) {
                let descriptor = PageDescriptor {
                    digest: cow_page::digest(chunk), length: chunk.len() as u64, height: 0,
                };
                let address = pages.put_staged_payload(descriptor, Bytes::copy_from_slice(chunk), &protected).await?;
                chunks.push(RootRef {
                    address, digest: descriptor.digest, length: descriptor.length, height: 0, summary: Vec::new(),
                });
            }
            validate_protected_pages(bytes.len() as u64, &chunks)?;
            return Ok(Self { body: PartBody::Protected { chunks, units: protected }, digest, body_bytes: bytes.len() as u64,
                unchanged_prefix: None, decision_fold_set: None, lease_until: None });
        }
        let edits = bytes.chunks(BODY_PAGE_BYTES).chain(bytes.is_empty().then_some(&[][..])).enumerate()
            .map(|(index, chunk)| Edit::Put(Row { key: (index as u64).to_be_bytes().to_vec(), value: chunk.to_vec() }))
            .collect();
        let root = rtdb_cow_tree::apply(pages, None, edits, memory).await?
            .ok_or_else(|| invalid("A staged part has no body pages"))?;
        Ok(Self { body: PartBody::Tree(root), digest, body_bytes: bytes.len() as u64,
            unchanged_prefix: None, decision_fold_set: None, lease_until: None })
    }

    /// Reassembles the authenticated body in an already admitted buffer of up to `body_bytes`.
    /// The visitor accounts each source page under the page memory budget.
    pub async fn open_body(&self, pages: &dyn PageReader, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
        let body = match &self.body {
            PartBody::Tree(root) => self.open_tree(root, pages, memory).await?,
            PartBody::Protected { chunks, .. } => {
                let mut body = Vec::new();
                for page in chunks {
                    let _page_memory = memory.reserve(page.length as usize)?;
                    let bytes = pages.get_page(page).await?;
                    if bytes.len() as u64 != page.length || cow_page::digest(&bytes) != page.digest {
                        return Err(invalid("A protected staged page differs from its reference"));
                    }
                    body.extend_from_slice(&bytes);
                }
                body
            }
        };
        if Self::digest_body(&body) != self.digest {
            return Err(invalid("A staged part body differs from its manifest"));
        }
        Ok(body)
    }

    async fn open_tree(&self, root: &RootRef, pages: &dyn PageReader, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
        let mut remaining = usize::try_from(self.body_bytes).map_err(|_| invalid("A part body exceeds the address space"))?;
        let mut body = Vec::new();
        let mut index = 0u64;
        rtdb_cow_tree::visit_all(pages, root, memory, |row| {
            if (index != 0 && remaining == 0) || row.key.as_slice() != index.to_be_bytes().as_slice()
                || row.value.len() != remaining.min(BODY_PAGE_BYTES)
            {
                return Err(invalid("A staged part body has an invalid page sequence"));
            }
            remaining -= row.value.len();
            body.extend(row.value);
            index += 1;
            Ok(true)
        }).await?;
        if index == 0 || remaining != 0 {
            return Err(invalid("A staged part body has an invalid page sequence"));
        }
        Ok(body)
    }
}

pub(super) fn validate_protected_pages(mut remaining: u64, pages: &[RootRef]) -> Result<()> {
    let mut allocations = BTreeSet::new();
    if pages.is_empty() {
        return Err(invalid("A protected stage must name its body pages"));
    }
    for page in pages {
        if remaining == 0 || page.length != remaining.min(BODY_PAGE_BYTES as u64) || page.height != 0
            || !page.summary.is_empty() || !allocations.insert(page.address)
        {
            return Err(invalid("A protected stage has an invalid body page sequence"));
        }
        remaining -= page.length;
    }
    if remaining != 0 {
        return Err(invalid("A protected stage is missing body pages"));
    }
    Ok(())
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cow_tree::PackedPageStore;

    #[tokio::test]
    async fn staged_body_authenticates_the_complete_bounded_page_sequence() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(4 << 20);
        for bytes in [vec![], vec![0x65; 2 * BODY_PAGE_BYTES + 1]] {
            let digest = StagingPartRef::digest_body(&bytes);
            let reference = StagingPartRef::store_body(&pages, &memory, &bytes, digest, BTreeSet::new()).await.unwrap();
            assert_eq!(reference.open_body(&pages, &memory).await.unwrap(), bytes);
            let changed = StagingPartRef { digest: [0; 32], ..reference.clone() };
            assert!(changed.open_body(&pages, &memory).await.is_err());
            let changed = StagingPartRef { body_bytes: reference.body_bytes + 1, ..reference.clone() };
            assert!(changed.open_body(&pages, &memory).await.is_err());
            let PartBody::Tree(root) = &reference.body else { panic!("clear staged body") };
            let trailing = rtdb_cow_tree::apply(&pages, Some(root), vec![Edit::Put(Row {
                key: vec![255; 8], value: Vec::new(),
            })], &memory).await.unwrap().unwrap();
            let changed = StagingPartRef { body: PartBody::Tree(trailing), ..reference };
            assert!(changed.open_body(&pages, &memory).await.is_err());
        }
    }

    #[tokio::test]
    async fn protected_staged_body_binds_every_page_and_lists_allocations_without_a_key() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(4 << 20);
        let mut bytes = vec![0x65; 2 * BODY_PAGE_BYTES + 1];
        bytes[0] = 0xff;
        let digest = StagingPartRef::digest_body(&bytes);
        let units = [UnitDigest::of(b"subject")].into();
        let held = StagingPartRef::store_body(&pages, &memory, &bytes, digest, units).await.unwrap();
        let decoded = StagingPartRef::decode(&held.encode()).unwrap();
        assert_eq!(decoded.units(), &BTreeSet::from([UnitDigest::of(b"subject")]));
        assert_eq!(decoded.open_body(&pages, &memory).await.unwrap(), bytes);

        let unavailable = PackedPageStore::default();
        assert!(decoded.open_body(&unavailable, &memory).await.is_err());
        assert_eq!(decoded.reachable_pages(&unavailable).await.unwrap().len(), 3);

        let mut reordered = decoded.clone();
        let PartBody::Protected { chunks, .. } = &mut reordered.body else { panic!("protected staged body") };
        chunks.swap(0, 1);
        assert!(StagingPartRef::decode(&reordered.encode()).unwrap().open_body(&pages, &memory).await.is_err());
        let PartBody::Protected { chunks, .. } = &mut reordered.body else { unreachable!() };
        chunks.pop();
        assert!(StagingPartRef::decode(&reordered.encode()).is_err());
    }
}
