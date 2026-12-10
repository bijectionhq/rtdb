use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::cow_page::Row;
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, unit_digest::UnitDigest};
use sha2::{Digest as _, Sha256};

use crate::cow_tree::{self, AllocatedPageStore, Edit, NoSummary, PageReader};

use super::StagingPartRef;

const BODY_PAGE_BYTES: usize = 64 << 10;

impl StagingPartRef {
    pub fn digest_body(bytes: &[u8]) -> Digest {
        Sha256::new_with_prefix(b"rtdb.tx/staged-publication/part\0").chain_update(bytes).finalize().into()
    }

    /// Writes one canonical body under the digest its Stage compared to the directory.
    pub async fn store_body(
        pages: &dyn AllocatedPageStore, memory: &Arc<MemoryBudget>, bytes: &[u8], digest: Digest, units: BTreeSet<UnitDigest>,
    ) -> Result<Self> {
        let edits = bytes.chunks(BODY_PAGE_BYTES).chain(bytes.is_empty().then_some(&[][..])).enumerate()
            .map(|(index, chunk)| Edit::Put(Row { key: (index as u64).to_be_bytes().to_vec(), value: chunk.to_vec() }))
            .collect();
        let root = cow_tree::apply(pages, None, edits, &NoSummary, memory).await?
            .ok_or_else(|| invalid("A staged part has no body pages"))?;
        Ok(Self { root, digest, body_bytes: bytes.len() as u64, units })
    }

    /// Reassembles the authenticated body in an already admitted buffer of up to `body_bytes`.
    /// The visitor accounts each source page under the page memory budget.
    pub async fn open_body(&self, pages: &dyn PageReader, memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
        let mut remaining = usize::try_from(self.body_bytes).map_err(|_| invalid("A part body exceeds the address space"))?;
        let mut body = Vec::new();
        let mut index = 0u64;
        cow_tree::visit_all(pages, &self.root, memory, |row| {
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
        if index == 0 || remaining != 0 || Self::digest_body(&body) != self.digest {
            return Err(invalid("A staged part body differs from its manifest"));
        }
        Ok(body)
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cow_tree::PackedPageStore;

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
            let trailing = cow_tree::apply(&pages, Some(&reference.root), vec![Edit::Put(Row {
                key: vec![255; 8], value: Vec::new(),
            })], &NoSummary, &memory).await.unwrap().unwrap();
            let changed = StagingPartRef { root: trailing, ..reference };
            assert!(changed.open_body(&pages, &memory).await.is_err());
        }
    }
}
