//! The committed family closure held by a read, issued only through a writer.
use std::sync::Arc;
use rtdb_domain::cut_selection;
#[cfg(feature = "writer")]
use rtdb_domain::region_answer::RegionServed;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_value::error::{Anomaly, Result};
#[cfg(feature = "writer")]
use rtdb_tx_contract::writer_ports::ReadWriter;
use crate::read_capture::{CapturedHead, UnopenedHead};

/// The current floor and durable erasure masks a captured read must use, independently of its replica's applied cut,
/// shared by writers, followers and views. Its floor check is [`cut_selection::cut_retired`].
pub struct ReadAdmission {
    floor: u64,
    masks: Arc<LineageErasures>,
}

impl ReadAdmission {
    #[cfg(feature = "writer")]
    pub async fn current(writer: &impl ReadWriter<Masks = LineageErasures>, floor: u64) -> Result<Self> {
        let masks = writer.committed_masks().await?;
        Ok(Self { floor, masks })
    }

    #[cfg(feature = "writer")]
    pub async fn speculative(
        writer: &impl ReadWriter<Masks = LineageErasures>, generation: rtdb_storage_encoding::coord::SpeculativeGeneration,
        position: u64, epoch: Option<u64>, pool: Option<&str>,
    ) -> Result<(Self, RegionServed)> {
        let (floor, masks, region) = writer.speculative_admission(generation, epoch, pool).await?;
        let admission = Self { floor, masks };
        admission.require_cut(position)?;
        Ok((admission, region))
    }


    /// An admission backed by a freshly confirmed writer head whose lineage masks were already
    /// refreshed with `AncestorMarks::Fresh` after the head was captured.
    #[cfg(feature = "writer")]
    pub fn from_confirmed(floor: u64, masks: Arc<LineageErasures>) -> Self { Self { floor, masks } }

    /// An admission of `floor` and the committed `masks`, as a test reads them.
    #[cfg(any(test, feature = "test-support"))]
    pub fn committed(floor: u64, masks: Arc<LineageErasures>) -> Self { Self { floor, masks } }

    /// The floor read from the live head register by `DatabaseHandle::admit_replica_read`.
    pub fn floor_in_force(&self) -> u64 { self.floor }

    pub fn require_cut(&self, position: u64) -> Result<()> {
        require_floor(self.floor, position)
    }

    /// The committed lineage mask this read admitted, including all ancestor ledgers in force.
    pub fn family_closure(&self) -> &Arc<LineageErasures> { &self.masks }

    /// Admits the owner's folded erases together with this read's committed family mask (SHARD-v2 R52).
    pub fn admit_owner(&self, head: &UnopenedHead) -> CapturedHead {
        head.opened_as_owner(&self.masks)
    }

    /// Opens the head for a read under the committed family closure.
    pub fn mask(&self, head: &UnopenedHead) -> CapturedHead {
        head.opened(self.family_closure())
    }

}

pub fn require_floor(floor: u64, position: u64) -> Result<()> {
    if cut_selection::cut_retired(floor, position) {
        return Err(Anomaly::from_code(rtdb_fold_contract::errors::CUT_RETIRED, "The read cut is below the floor in force")
            .with_context("position", position.into()).with_context("floor", floor.into()));
    }
    Ok(())
}

/// Bind an archive population to the same whole-row page for hosted and embedded captures.
pub fn population_page(
    population: rtdb_history::replication::observation::Population<'_, rtdb_read::filter::Keyset>,
) -> rtdb_read::query::Query {
    use rtdb_schema::model::Value;
    use rtdb_read::{
        filter::{Column, Filter, Predicate, ValidSelect},
        query::{Projection, Query, Shape},
    };

    let predicate = Predicate {
        table: population.table.clone(),
        partition_in: [population.place.to_vec()].into(),
        partition_prefixes: Default::default(),
        valid: ValidSelect::All,
        filter: population.ids.map(|ids| Filter::In {
            column: Column::Id,
            values: ids.iter().cloned().map(Value::Id).collect(),
        }),
    };
    let shape = Shape::Rows { project: Projection::All, order: vec![], limit: 256, after: population.after.cloned() };
    Query { predicate, shape, staged: Default::default(), section_after: None }
}

#[test]
fn archive_population_binds_ids_place_and_resume_across_all_valid_times() {
    use rtdb_history::replication::observation::Population;
    use rtdb_schema::model::{TableName, Value};
    use rtdb_read::{
        filter::{Column, Filter, Keyset, ValidSelect},
        query::{Projection, Shape},
    };

    let table = TableName::new("app", "events").unwrap();
    let ids = [vec![2], vec![1]].into();
    let after = Keyset(vec![Value::Id(vec![1])]);
    let query = population_page(Population { table: &table, place: b"one", ids: Some(&ids), after: Some(&after) });
    assert_eq!(query.predicate.table, table);
    assert_eq!(query.predicate.partition_in, std::collections::BTreeSet::from([b"one".to_vec()]));
    assert!(query.predicate.partition_prefixes.is_empty());
    assert_eq!(query.predicate.valid, ValidSelect::All);
    assert_eq!(query.predicate.filter, Some(Filter::In {
        column: Column::Id, values: vec![Value::Id(vec![1]), Value::Id(vec![2])],
    }));
    assert_eq!(query.shape, Shape::Rows { project: Projection::All, order: vec![], limit: 256, after: Some(after) });
    let all = population_page(Population { table: &table, place: b"one", ids: None, after: None });
    assert_eq!(all.predicate.filter, None);
}
