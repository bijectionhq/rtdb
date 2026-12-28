//! Which typed reads a reader of one place may ask.
//!
//! A page describes the whole database at its cut: its evidence, its epochs, its work and the witnesses of its answers cover
//! rows of every place. An unrestricted reader may have all of it. A reader whose scope names one place may have only the
//! rows of that place, so it is admitted when its request asks for nothing else. The page still names its cut, and so tells
//! how far the log of the database has advanced.

use rtdb_domain::scope::ScopeFilter;

use super::{proto, step};
use step::{PlaceAccess, PlaceOperand, PlaceShape, ReaderScope};

/// Whether this reader may ask this read. A scope of no label or of several is refused, as is every request that reaches
/// beyond the one place. The check reads the request and the scope alone, so a refusal tells nothing of what is stored.
pub fn reader_may_ask(scope: &ScopeFilter, request: &crate::v1::QueryRequest) -> bool {
    let reader = match scope {
        ScopeFilter::Unrestricted => ReaderScope::Unrestricted,
        ScopeFilter::PublicOnly => ReaderScope::PublicOnly,
        ScopeFilter::Scoped { labels } => ReaderScope::Scoped(labels.read.len(), labels.read.first().map(Vec::as_slice)),
    };
    match step::place_access(reader) {
        PlaceAccess::All => true,
        PlaceAccess::Refuse => false,
        PlaceAccess::Only(place) => stays_at(place, request),
    }
}

fn stays_at(place: &[u8], request: &crate::v1::QueryRequest) -> bool {
    if request.program() != Some(crate::v1::QueryProgram::Structured) { return false; }
    let crate::v1::QueryRequest {
        identity: _, database: _, writer_epoch: _, wait_millis: _, max_page_bytes: _, require_audit_proof: _,
        selector, queries, require_cut_evidence, report_work, expect_versions, request_query_witnesses, signed_cut, unwitnessed, join, lookup, ..
    } = request;
    step::place_read(step::PlaceRead {
        cut_evidence: *require_cut_evidence, work: *report_work, record: *request_query_witnesses,
        versions: expect_versions.is_some(), signed_cut: signed_cut.is_some(), unwitnessed: *unwitnessed,
        speculative: matches!(selector, Some(crate::v1::query_request::Selector::Speculative(_))),
        join: join.is_some(), lookup: lookup.is_some(), queries: queries.len(),
    }) && queries.iter().all(|query| query_stays_at(place, query))
}

fn query_stays_at(place: &[u8], query: &proto::Query) -> bool {
    use proto::query::Shape;
    let proto::Query { predicate, shape, staged, section_after: _ } = query;
    let shape = match shape {
        Some(Shape::Rows(_) | Shape::PrimaryRows(_) | Shape::InstantSeries(_)) => PlaceShape::Rows,
        Some(Shape::Count(_) | Shape::CompleteCount(_) | Shape::Aggregate(_) | Shape::CompleteGroups(_)) => PlaceShape::Summary,
        Some(Shape::Text(_) | Shape::Vector(_) | Shape::Spatial(_)) => PlaceShape::Ranked,
        Some(Shape::Fuse(_) | Shape::SpatialJoin(_) | Shape::NearestJoin(_)) => PlaceShape::MultipleSources,
        Some(Shape::Total(_) | Shape::Describe(_) | Shape::UnitRows(_) | Shape::StrictScan(_)) => PlaceShape::Database,
        Some(Shape::CountContributors(_)) => PlaceShape::Redemption,
        None => PlaceShape::Missing,
    };
    step::place_query(shape, staged.is_some(), predicate.as_ref()).is_some_and(|predicate| predicate_stays_at(place, predicate))
}

fn predicate_stays_at(place: &[u8], predicate: &proto::Predicate) -> bool {
    let proto::Predicate { table: _, partition_in: places, partition_prefixes: families, valid: _, filter } = predicate;
    step::place_predicate(place, places.len(), places.first().map(|label| label.as_ref()), families.len())
        && filter.as_ref().is_none_or(filter_stays)
}

fn filter_stays(filter: &proto::Filter) -> bool {
    // The decoder refuses an absent filter.
    filter.filter.as_ref().is_none_or(term_stays)
}

fn term_stays(term: &proto::filter::Filter) -> bool {
    use proto::filter::{Compare, Contains, Filter, In, Prefix};
    match term {
        Filter::Compare(Compare { column, .. }) | Filter::In(In { column, .. })
        | Filter::Prefix(Prefix { column, .. }) | Filter::Contains(Contains { column, .. }) => column_stays(column.as_ref()),
        Filter::IsNull(column) => column_stays(Some(column)),
        Filter::Spatial(area) => field_stays(&area.column),
        Filter::Keyset(bound) => order_stays(&bound.order),
        Filter::And(filters) | Filter::Or(filters) => filters.filters.iter().all(filter_stays),
        Filter::Not(filter) => filter_stays(filter),
        Filter::KeyIn(_) => step::place_operand(PlaceOperand::Registry),
    }
}

fn order_stays(order: &[proto::OrderKey]) -> bool {
    order.iter().all(|key| column_stays(key.column.as_ref()))
}

fn field_stays(name: &str) -> bool {
    step::place_operand(PlaceOperand::Field(name.as_bytes().first().copied()))
}

fn column_stays(column: Option<&proto::Column>) -> bool {
    use proto::column::Column;
    match column.and_then(|column| column.column.as_ref()) {
        Some(Column::Units(_)) => step::place_operand(PlaceOperand::Units),
        Some(Column::Field(name)) => field_stays(name),
        Some(Column::Id(_) | Column::ValidFrom(_) | Column::ValidTo(_) | Column::Expires(_)) | None => step::place_operand(PlaceOperand::Row),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use proto::{column::Column, filter, query::Shape};
    use rtdb_domain::scope::ScopeGrant;

    use super::*;

    const PLACE: &[u8] = b"tenant-a";

    fn scope(labels: &[&[u8]]) -> ScopeFilter {
        ScopeFilter::scoped(ScopeGrant { read: labels.iter().map(|label| label.to_vec()).collect(), write: BTreeSet::new() })
    }

    fn query(places: &[&[u8]]) -> proto::Query {
        proto::Query {
            predicate: Some(proto::Predicate { partition_in: places.iter().map(|place| place.to_vec().into()).collect(), ..Default::default() }),
            shape: Some(Shape::Count(proto::Empty {})),
            ..Default::default()
        }
    }

    fn read(queries: Vec<proto::Query>) -> crate::v1::QueryRequest {
        crate::v1::QueryRequest { queries, unwitnessed: true, ..Default::default() }
    }

    fn filtered(filter: filter::Filter) -> crate::v1::QueryRequest {
        let mut query = query(&[PLACE]);
        query.predicate.as_mut().unwrap().filter = Some(proto::Filter { filter: Some(filter) });
        read(vec![query])
    }

    fn is_null(column: Column) -> filter::Filter { filter::Filter::IsNull(proto::Column { column: Some(column) }) }

    #[test]
    fn a_reader_of_one_place_reads_that_place() {
        assert!(reader_may_ask(&scope(&[PLACE]), &read(vec![query(&[PLACE]), query(&[PLACE])])));
        assert!(reader_may_ask(&scope(&[PLACE]), &filtered(is_null(Column::Field("amount".into())))));
        let spatial = filter::Filter::Spatial(filter::Spatial { column: "location".into(), ..Default::default() });
        assert!(reader_may_ask(&scope(&[PLACE]), &filtered(spatial)));
    }

    #[test]
    fn a_reader_of_one_place_reads_no_other() {
        for places in [&[][..], &[b"tenant-b"], &[PLACE, b"tenant-b"]] {
            assert!(!reader_may_ask(&scope(&[PLACE]), &read(vec![query(&[PLACE]), query(places)])));
        }
        let mut family = query(&[PLACE]);
        family.predicate.as_mut().unwrap().partition_prefixes = vec![b"tenant".to_vec().into()];
        assert!(!reader_may_ask(&scope(&[PLACE]), &read(vec![family])));
    }

    #[test]
    fn a_place_predicate_must_govern_the_whole_query() {
        let reader = scope(&[PLACE]);
        let mut asked = query(&[PLACE]);
        asked.staged = Some(Default::default());
        assert!(!reader_may_ask(&reader, &read(vec![asked.clone()])));
        asked.staged = None;
        for shape in [
            None,
            Some(Shape::UnitRows(Default::default())),
            Some(Shape::SpatialJoin(Default::default())),
            Some(Shape::CountContributors(Default::default())),
        ] {
            asked.shape = shape;
            assert!(!reader_may_ask(&reader, &read(vec![asked.clone()])));
        }
        asked.shape = Some(Shape::Rows(Default::default()));
        assert!(reader_may_ask(&reader, &read(vec![asked.clone()])));
        asked.predicate = None;
        assert!(!reader_may_ask(&reader, &read(vec![asked])));
    }

    #[test]
    fn no_other_restricted_scope_is_admitted() {
        let request = read(vec![query(&[PLACE])]);
        for refused in [ScopeFilter::PublicOnly, scope(&[]), scope(&[b""]), scope(&[PLACE, b"tenant-b"])] {
            assert!(!reader_may_ask(&refused, &request));
        }
        assert!(reader_may_ask(&ScopeFilter::Unrestricted, &crate::v1::QueryRequest::default()));
    }

    #[test]
    fn a_reader_of_one_place_is_told_nothing_of_the_database() {
        let asked: [fn(&mut crate::v1::QueryRequest); 11] = [
            |read| read.require_cut_evidence = true,
            |read| read.report_work = true,
            |read| read.request_query_witnesses = true,
            |read| read.expect_versions = Some(Default::default()),
            |read| read.signed_cut = Some(Default::default()),
            |read| read.unwitnessed = false,
            |read| read.join = Some(Default::default()),
            |read| read.selector = Some(crate::v1::query_request::Selector::Speculative(proto::Empty {})),
            |read| read.lookup = Some(crate::v1::query_request::Lookup::Indexed(Default::default())),
            |read| read.lookup = Some(crate::v1::query_request::Lookup::System(Default::default())),
            |read| read.queries.clear(),
        ];
        for ask in asked {
            let mut request = read(vec![query(&[PLACE])]);
            ask(&mut request);
            assert!(!reader_may_ask(&scope(&[PLACE]), &request));
        }
    }

    #[test]
    fn a_filter_that_reaches_other_places_is_refused_at_any_depth() {
        let reaching = [
            is_null(Column::Units(proto::Empty {})),
            is_null(Column::Field("_span".into())),
            filter::Filter::KeyIn(Default::default()),
            filter::Filter::Spatial(filter::Spatial { column: "_span".into(), ..Default::default() }),
            filter::Filter::Keyset(filter::KeysetBound {
                order: vec![proto::OrderKey {
                    column: Some(proto::Column { column: Some(Column::Units(proto::Empty {})) }), ..Default::default()
                }], ..Default::default()
            }),
        ];
        for reach in reaching {
            let nested = filter::Filter::And(filter::Filters { filters: vec![proto::Filter { filter: Some(reach.clone()) }] });
            assert!(!reader_may_ask(&scope(&[PLACE]), &filtered(reach)));
            assert!(!reader_may_ask(&scope(&[PLACE]), &filtered(nested)));
        }
    }
}
