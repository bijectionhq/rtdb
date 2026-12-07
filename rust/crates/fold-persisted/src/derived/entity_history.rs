use std::{io::Write, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::OwnedBatch;
use rtdb_format::{data::EventBatch, derived::{FormatGeneration, KindId}, entity_history::{HistoryRoot, HistoryWriter}};
use rtdb_value::error::Result;

use super::{KindDescriptor, OwnerPolicy};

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
        pages: impl IntoIterator<Item = Result<(u32, OwnedBatch)>>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(W, HistoryRoot)> {
        let mut writer = HistoryWriter::new(sink, owner, memory)?;
        for page in pages {
            let (page, batch) = page?;
            writer.append(page, &EventBatch::new(batch.batch().clone())?)?;
        }
        writer.finish()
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
