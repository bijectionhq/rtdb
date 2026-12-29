//! Lower a section query once the cut supplies the indexes that can answer it.
//! The ordered access payload belongs to the source and lives only as long as the captured definitions.

use rtdb_typed_plan::section_access::{self, OrderRefusal, PageAccess, PageShape};
use rtdb_read::{filter::{Predicate, sought::Posting}, query::{Query, Shape, other_shape}, read::{invalid_predicate, read_step}};
use rtdb_domain::typed_tables::TableName;
use rtdb_value::error::Result;
use std::collections::BTreeSet;

/// All dependencies must be captured together, including membership registries of fused legs.
pub(super) fn selected_tables(queries: &[Query]) -> BTreeSet<TableName> {
    queries.iter().flat_map(Query::predicates).flat_map(Predicate::selected_tables).collect()
}

/// The operator of one page over the postings that its query borrows.
pub(super) type PageOperator<'a, Ordered> = PageAccess<&'a Posting, Ordered>;

fn page_shape(shape: &Shape) -> PageShape {
    match shape {
        Shape::Describe => PageShape::Describe,
        Shape::Rows { .. } | Shape::PrimaryRows { .. } => PageShape::Rows,
        Shape::InstantSeries { .. } | Shape::Text { .. } | Shape::Vector { .. } | Shape::Total { .. }
            | Shape::Spatial { .. } => PageShape::Section,
        Shape::UnitRows { .. } | Shape::Count | Shape::CompleteCount | Shape::CountContributors(_)
            | Shape::Aggregate { .. } | Shape::CompleteGroups { .. } => PageShape::Folded,
        Shape::StrictScan { .. } | Shape::Fuse { .. } | Shape::SpatialJoin { .. }
            | Shape::CorrelatedSpatialJoin { .. } | Shape::NearestJoin { .. } => PageShape::Joined,
    }
}

pub(super) trait LowerPage<'a, Ordered>: Sized {
    fn lower(query: &Query, unit: Option<&'a Posting>, spatial: bool, ordered: impl FnOnce() -> Option<Ordered>) -> Result<Self>;
    fn check_order(&self, query: &Query) -> Result<()>;
}

impl<'a, Ordered> LowerPage<'a, Ordered> for PageOperator<'a, Ordered> {
    /// A spatial residual takes precedence over an ordered range.
    /// Resolve the range lazily so an unused access never allocates a seek window.
    fn lower(
        query: &Query, unit: Option<&'a Posting>, spatial: bool, ordered: impl FnOnce() -> Option<Ordered>,
    ) -> Result<Self> {
        section_access::page_access(spatial, ordered, page_shape(&query.shape), unit).ok_or_else(other_shape)
    }

    /// Check only after lowering the entire batch so shape errors keep precedence over cursor errors.
    fn check_order(&self, query: &Query) -> Result<()> {
        let ordered = matches!(self, Self::Ordered(_));
        let complete_groups = matches!(query.shape, Shape::CompleteGroups { .. });
        let cursor_admitted = read_step::admits_ordered_operator(query.section_after.is_some(), ordered);
        match section_access::order_refusal(ordered, complete_groups, cursor_admitted) {
            None => Ok(()),
            Some(OrderRefusal::UncoveredGroups) => {
                Err(invalid_predicate("No admitted ordered index covers the complete groups"))
            }
            Some(OrderRefusal::UnorderedCursor) => Err(invalid_predicate("No ordered plan serves this section cursor")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_read::filter::ValidSelect;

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
