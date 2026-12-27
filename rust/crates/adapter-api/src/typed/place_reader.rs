//! Which typed reads a reader of one place may ask.
//!
//! A page describes the whole database at its cut: its evidence, its epochs, its work and the witnesses of its answers cover
//! rows of every place. An unrestricted reader may have all of it. A reader whose scope names one place may have only the
//! rows of that place, so it is admitted when its request asks for nothing else. The page still names its cut, and so tells
//! how far the log of the database has advanced.

use rtdb_domain::scope::ScopeFilter;

use super::{proto, step};
use step::PlaceOperand;

/// Whether this reader may ask this read. A scope of no label or of several is refused, as is every request that reaches
/// beyond the one place. The check reads the request and the scope alone, so a refusal tells nothing of what is stored.
pub fn reader_may_ask(scope: &ScopeFilter, request: &proto::ReadRequest) -> bool {
    match scope {
        ScopeFilter::Unrestricted => true,
        ScopeFilter::PublicOnly => false,
        ScopeFilter::Scoped { labels } => {
            let mut read = labels.read.iter();
            matches!((read.next(), read.next()), (Some(place), None) if !place.is_empty() && stays_at(place, request))
        }
    }
}

fn stays_at(place: &[u8], request: &proto::ReadRequest) -> bool {
    // Every field is named, so a new one does not reach a reader of one place unseen.
    let proto::ReadRequest {
        identity: _, database: _, writer_epoch: _, wait_millis: _, max_page_bytes: _, require_audit_proof: _,
        selector, queries, require_cut_evidence, report_work, expect_versions, record_answers, signed_cut, unwitnessed, join, lookup,
    } = request;
    step::place_read(step::PlaceRead {
        cut_evidence: *require_cut_evidence, work: *report_work, record: *record_answers,
        versions: expect_versions.is_some(), signed_cut: signed_cut.is_some(), unwitnessed: *unwitnessed,
        speculative: matches!(selector, Some(proto::read_request::Selector::Speculative(_))),
        join: join.is_some(), lookup: lookup.is_some(), queries: queries.len(),
    }) && queries.iter().all(|query| query_stays_at(place, query))
}

fn query_stays_at(place: &[u8], query: &proto::Query) -> bool {
    use proto::query::Shape;
    let proto::Query { predicate, shape, staged, section_after: _ } = query;
    let rows_of_the_selection = match shape {
        Some(
            Shape::Rows(_) | Shape::PrimaryRows(_) | Shape::Count(_) | Shape::CompleteCount(_) | Shape::Aggregate(_)
            | Shape::CompleteGroups(_) | Shape::InstantSeries(_) | Shape::Text(_) | Shape::Vector(_) | Shape::Spatial(_),
        ) => true,
        // These name another table or place, describe the database, or read by unit at every place.
        Some(
            Shape::Total(_) | Shape::Fuse(_) | Shape::Describe(_) | Shape::UnitRows(_) | Shape::CountContributors(_)
            | Shape::StrictScan(_) | Shape::SpatialJoin(_) | Shape::NearestJoin(_),
        )
        | None => false,
    };
    rows_of_the_selection && staged.is_none() && predicate.as_ref().is_some_and(|predicate| predicate_stays_at(place, predicate))
}

fn predicate_stays_at(place: &[u8], predicate: &proto::Predicate) -> bool {
    let proto::Predicate { table: _, places, families, valid: _, filter } = predicate;
    matches!(places.as_slice(), [only] if only.as_ref() == place) && families.is_empty() && filter.as_ref().is_none_or(filter_stays)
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
        Filter::PlaceSet(_) | Filter::PlaceSetUnion(_) => step::place_operand(PlaceOperand::Registry),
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
            predicate: Some(proto::Predicate { places: places.iter().map(|place| place.to_vec().into()).collect(), ..Default::default() }),
            shape: Some(Shape::Count(proto::Empty {})),
            ..Default::default()
        }
    }

    fn read(queries: Vec<proto::Query>) -> proto::ReadRequest {
        proto::ReadRequest { queries, unwitnessed: true, ..Default::default() }
    }

    fn filtered(filter: filter::Filter) -> proto::ReadRequest {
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
        family.predicate.as_mut().unwrap().families = vec![b"tenant".to_vec().into()];
        assert!(!reader_may_ask(&scope(&[PLACE]), &read(vec![family])));
    }

    #[test]
    fn no_other_restricted_scope_is_admitted() {
        let request = read(vec![query(&[PLACE])]);
        for refused in [ScopeFilter::PublicOnly, scope(&[]), scope(&[b""]), scope(&[PLACE, b"tenant-b"])] {
            assert!(!reader_may_ask(&refused, &request));
        }
        assert!(reader_may_ask(&ScopeFilter::Unrestricted, &proto::ReadRequest::default()));
    }

    #[test]
    fn a_reader_of_one_place_is_told_nothing_of_the_database() {
        let asked: [fn(&mut proto::ReadRequest); 11] = [
            |read| read.require_cut_evidence = true,
            |read| read.report_work = true,
            |read| read.record_answers = true,
            |read| read.expect_versions = Some(Default::default()),
            |read| read.signed_cut = Some(Default::default()),
            |read| read.unwitnessed = false,
            |read| read.join = Some(Default::default()),
            |read| read.selector = Some(proto::read_request::Selector::Speculative(proto::Empty {})),
            |read| read.lookup = Some(proto::read_request::Lookup::Indexed(Default::default())),
            |read| read.lookup = Some(proto::read_request::Lookup::System(Default::default())),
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
            filter::Filter::PlaceSet(Default::default()),
            filter::Filter::PlaceSetUnion(Default::default()),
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
