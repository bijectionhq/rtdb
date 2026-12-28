use std::{io::Write, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::FundedBatch;
use rtdb_format::{batch::EventBatch, entity_history::{HistoryRoot, HistoryWriter}};
use rtdb_format_keys::derived::{FormatGeneration, ReadPattern};
use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
use rtdb_value::error::{Anomaly, Result};

use super::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents};

#[path = "entity_history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entity_history_step;

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: KindId::literal("entity-history"),
    format: FormatGeneration::new(entity_history_step::format_generation()).unwrap(),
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
            append_page(&mut writer, page, &batch)?;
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
        cancellation: &dyn CancelCheck,
    ) -> Result<BuiltDerived> {
        let mut writer = HistoryWriter::new(Vec::new(), owner.owner_digest, &owner.memory)?;
        for (page, batch) in &owner.pages {
            if let Some(text) = entity_history_step::ended_early(cancellation.is_cancelled()) {
                return Err(Anomaly::from_code(crate::errors::CANCELLED, text));
            }
            append_page(&mut writer, *page, batch)?;
        }
        let (bytes, root) = writer.finish()?;
        let object = stager.stage_bytes(&bytes)?;
        Ok(BuiltDerived { object, read: ReadPattern::Ranged, receipt: root.encode() })
    }
}

fn append_page<W: Write>(writer: &mut HistoryWriter<W>, page: u32, batch: &FundedBatch) -> Result<()> {
    writer.append(page, &EventBatch::new(batch.as_record_batch().clone())?)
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
