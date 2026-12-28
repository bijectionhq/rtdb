//! Lower a section query once the cut supplies the indexes that can answer it.
//! The ordered access payload belongs to the source and lives only as long as the captured definitions.

pub mod access;

use rtdb_typed_model::{
    filter::Predicate,
    model::TableName,
    query::{Query, Shape, other_shape},
    read::{invalid_predicate, read_step},
    seek::Posting,
};
use rtdb_value::error::Result;
use std::collections::BTreeSet;

/// All dependencies must be captured together, including membership registries of fused legs.
pub fn selected_tables(queries: &[Query]) -> BTreeSet<TableName> {
    queries.iter().flat_map(Query::predicates).flat_map(Predicate::selected_tables).collect()
}

pub enum PageOperator<'a, Ordered> {
    Describe,
    PrimaryRows,
    SpatialFilter,
    Units(&'a Posting),
    Ordered(Ordered),
    Section,
    Scalar,
}

impl<'a, Ordered> PageOperator<'a, Ordered> {
    /// A spatial residual takes precedence over an ordered range.
    /// Resolve the range lazily so an unused access never allocates a seek window.
    pub fn lower(
        query: &Query, unit: Option<&'a Posting>, spatial: bool, ordered: impl FnOnce() -> Option<Ordered>,
    ) -> Result<Self> {
        if spatial { return Ok(Self::SpatialFilter); }
        if let Some(plan) = ordered() { return Ok(Self::Ordered(plan)); }
        Ok(match query.shape {
            Shape::Describe => Self::Describe,
            Shape::Rows { .. } | Shape::PrimaryRows { .. } => Self::PrimaryRows,
            Shape::InstantSeries { .. } | Shape::Text { .. } | Shape::Vector { .. } | Shape::Total { .. }
                | Shape::Spatial { .. } => Self::Section,
            Shape::UnitRows { .. } | Shape::Count | Shape::CompleteCount | Shape::CountContributors(_)
                | Shape::Aggregate { .. } | Shape::CompleteGroups { .. } =>
                unit.map_or(Self::Scalar, Self::Units),
            Shape::StrictScan { .. } | Shape::Fuse { .. } | Shape::SpatialJoin { .. }
                | Shape::CorrelatedSpatialJoin { .. } | Shape::NearestJoin { .. } => return Err(other_shape()),
        })
    }

    /// Check only after lowering the entire batch so shape errors keep precedence over cursor errors.
    pub fn check_order(&self, query: &Query) -> Result<()> {
        let ordered = matches!(self, Self::Ordered(_));
        if matches!(query.shape, Shape::CompleteGroups { .. }) && !ordered {
            return Err(invalid_predicate("No admitted ordered index covers the complete groups"));
        }
        if !read_step::admits_ordered_operator(query.section_after.is_some(), ordered) {
            return Err(invalid_predicate("No ordered plan serves this section cursor"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::filter::ValidSelect;

    #[test]
    fn spatial_residual_precedes_order_and_a_complete_group_needs_an_index() {
        let mut query = Query {
            predicate: Predicate {
                table: TableName::new("app", "events").unwrap(),
                partition_in: Default::default(), partition_prefixes: Default::default(),
                valid: ValidSelect::All, filter: None,
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let unit = Posting(vec![1]);
        let spatial = PageOperator::<()>::lower(&query, Some(&unit), true, || panic!()).unwrap();
        assert!(matches!(spatial, PageOperator::SpatialFilter));
        let counted = PageOperator::<()>::lower(&query, Some(&unit), false, || None).unwrap();
        assert!(matches!(counted, PageOperator::Units(posting) if posting == &unit));

        query.shape = Shape::CompleteGroups { group_by: vec![], measures: vec![] };
        let scalar = PageOperator::<()>::lower(&query, None, false, || None).unwrap();
        assert!(scalar.check_order(&query).is_err());
        let ordered = PageOperator::lower(&query, None, false, || Some(())).unwrap();
        assert!(ordered.check_order(&query).is_ok());
    }
}
