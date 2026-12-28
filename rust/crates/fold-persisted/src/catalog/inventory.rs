use rtdb_value::error::Result;

use crate::history::{DbHead, OwnerCounterEdit, SetGlobals};

#[allow(clippy::expect_used, reason = "The families are a fixed list with distinct names, so none is refused as a duplicate.")]
pub fn base_inventory() -> rtdb_history::admission::SchemaInventory {
    let mut inventory = rtdb_history::admission::SchemaInventory::default();
    inventory.add_lazy::<crate::history::ReservationSnapshot>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format_keys::log_record::reservation::ReservationRecord>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format_keys::log_record::Record>().expect("unique schema family");
    inventory.add::<rtdb_history::Entry>().expect("unique schema family");
    inventory.add::<rtdb_history::admission::SchemaAdmitted>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::Birth>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkMaterialized>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::Restored>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPin>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPinReleased>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPinRequestRefused>().expect("unique schema family");
    inventory.add_lazy::<crate::sections::HistoryPinRejected>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryWindow>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryFloorRaised>().expect("unique schema family");
    inventory.add::<crate::sections::Punctured>().expect("unique schema family");
    inventory.add::<crate::history::lineage_mask::LineageMask>().expect("unique schema family");
    inventory.add::<crate::sections::TextEraseCorrections>().expect("unique schema family");
    inventory.add::<crate::sections::TextWriteUpdates>().expect("unique schema family");
    inventory.add::<crate::sections::RowAddresses>().expect("unique schema family");
    inventory.add::<crate::history::RowAddressHistory>().expect("unique schema family");
    inventory.add::<crate::history::GroupedExpiryCarries>().expect("unique schema family");
    inventory.add::<crate::sections::CensusSnapshot>().expect("unique schema family");
    inventory.add::<crate::census::CensusHostRegister>().expect("unique schema family");
    inventory.add::<crate::sections::CatalogPublish>().expect("unique schema family");
    inventory.add::<crate::sections::RootCovered>().expect("unique schema family");
    inventory.add::<crate::sections::RootPublish>().expect("unique schema family");
    inventory.add::<crate::sections::Removed>().expect("unique schema family");
    inventory.add::<crate::sections::FlushCut>().expect("unique schema family");
    inventory.add::<crate::sections::SketchesDropped>().expect("unique schema family");
    inventory.add::<crate::sections::TxBatch>().expect("unique schema family");
    inventory.add::<crate::history::TableDefinitions>().expect("unique schema family");
    inventory.add::<crate::history::ScopedHoldEdit>().expect("unique schema family");
    inventory.add::<crate::history::StagingRootEdit>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format::event::DecisionBinding>().expect("unique schema family");
    inventory.add_lazy::<crate::history::GlobalGenerations>().expect("unique schema family");
    inventory.add_lazy::<crate::history::SetGlobals>().expect("unique schema family");
    inventory.add_lazy::<crate::history::OwnerCounterEdit>().expect("unique schema family");
    inventory.add_lazy::<crate::history::OwnerCounterSnapshot>().expect("unique schema family");
    inventory.add::<crate::history::DecidedThrough>().expect("unique schema family");
    inventory.add::<crate::history::IndexRows>().expect("unique schema family");
    inventory.add_lazy::<crate::history::PrincipalRevocationCheckpoint>().expect("unique schema family");
    inventory.add_lazy::<crate::history::TableVersionHistory>().expect("unique schema family");
    inventory.add_lazy::<crate::history::ColdArchiveIndex>().expect("unique schema family");
    inventory.add_lazy::<crate::history::InstantSeriesManifest>().expect("unique schema family");
    inventory.add_lazy::<crate::history::InstantSeriesDelta>().expect("unique schema family");
    inventory.add::<crate::history::TextSamplePublished>().expect("unique schema family");
    inventory.add::<crate::history::StagingRoot>().expect("unique schema family");
    inventory.add::<crate::history::HeadCut>().expect("unique schema family");
    inventory.add::<crate::history::HeadWitness>().expect("unique schema family");
    inventory.add::<crate::history::Lineage>().expect("unique schema family");
    inventory.add::<crate::history::Definitions>().expect("unique schema family");
    inventory.add::<crate::history::Retention>().expect("unique schema family");
    inventory.add::<crate::history::Erasure>().expect("unique schema family");
    inventory.add::<crate::history::TextEpochs>().expect("unique schema family");
    inventory.add::<crate::history::CatalogHead>().expect("unique schema family");
    inventory.add::<crate::census::LiveRows>().expect("unique schema family");
    inventory
}

impl DbHead {
    pub fn with_set_globals(&self, record: &SetGlobals) -> Result<Self> {
        let mut next = self.clone();
        let version = next.head().basis.version();
        let index = next.index_mut();
        index.admitted = record.admit(&index.admitted, &base_inventory())?;
        index.global_generations.fold(record, version)?;
        Ok(next)
    }

    pub fn with_owner_counter_edit(&self, edit: &OwnerCounterEdit) -> Result<Self> {
        let mut next = self.clone();
        let cut = next.head();
        let index = next.index_mut();
        index.admitted = edit.admit(&index.admitted, &base_inventory())?;
        index
            .owner_counters
            .fold(edit, cut.system_time, cut.basis.version())?;
        Ok(next)
    }
}
