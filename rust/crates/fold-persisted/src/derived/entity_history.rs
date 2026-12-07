use std::{io::Write, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::FundedBatch;
use rtdb_format::{batch::EventBatch, derived::{FormatGeneration, IndexDeclaration, KindId, ReadPattern}, entity_history::{HistoryRoot, HistoryWriter}};
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{BuiltDerived, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy};

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: KindId::literal("entity-history"),
    format: FormatGeneration::new(2).unwrap(),
    owner: OwnerPolicy::Trie,
};

#[derive(Clone, Copy, Default)]
pub struct EntityHistoryBuilder;

impl EntityHistoryBuilder {
    /// Writes one owner's event headers and returns the receipt for the resulting object.
    pub fn build<W: Write>(
        &self,
        sink: W,
        owner: [u8; 32],
        pages: impl IntoIterator<Item = Result<(u32, FundedBatch)>>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(W, HistoryRoot)> {
        let mut writer = HistoryWriter::new(sink, owner, memory)?;
        for page in pages {
            let (page, batch) = page?;
            writer.append(page, &EventBatch::new(batch.as_record_batch().clone())?)?;
        }
        writer.finish()
    }
}

#[async_trait]
impl DerivedBuilder for EntityHistoryBuilder {
    fn descriptor(&self) -> KindDescriptor { DESCRIPTOR }

    async fn build(
        &self,
        _declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &CancellationToken,
    ) -> Result<BuiltDerived> {
        let mut writer = HistoryWriter::new(Vec::new(), owner.owner_digest, &owner.memory)?;
        for (page, batch) in &owner.pages {
            if cancellation.is_cancelled() {
                return Err(rtdb_value::error::Anomaly::interrupted("rtdb.derived/cancelled", "Entity history build cancelled"));
            }
            writer.append(*page, &EventBatch::new(batch.as_record_batch().clone())?)?;
        }
        let (bytes, root) = writer.finish()?;
        let object = stager.stage_bytes(&bytes)?;
        Ok(BuiltDerived { object, read: ReadPattern::Ranged, receipt: root.encode() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_owner_has_an_empty_authenticated_history() {
        let owner = [7; 32];
        let (bytes, receipt) = EntityHistoryBuilder.build(
            Vec::new(), owner, [], &MemoryBudget::new(1 << 20),
        ).unwrap();
        let root = HistoryRoot::decode(&receipt.encode(), bytes.len() as i64).unwrap();
        assert!(rtdb_format::entity_history::ranges(&bytes, root, owner, None).unwrap().is_empty());
        assert!(rtdb_format::entity_history::ranges(&bytes, root, [8; 32], None).is_err());
    }
}
