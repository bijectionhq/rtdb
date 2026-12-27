//! Bind a read reply to the request before a caller discards its evidence.
//! The header and slot checks borrow the wire buffers. A caller may then
//! decode Arrow in place or materialize the typed rows with the same contract.
use std::{collections::BTreeMap, sync::Arc};

use rtdb_typed::{
    filter::Predicate,
    model::{IndexKind, TableDef, TableName},
    query::{FuseRank, Query, Shape},
    recorded_answer::recordable_page,
};
use rtdb_value::coord::{Cut, DatabaseId, TimedCut};
use rtdb_wire::status::Status;

use super::{ReadAt, SealedSectionCursor, SpeculativeReadHeader, invalid, proto};
use proto::answer::{Answer as Wire, section_page::Fragment};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
mod materialized;
#[cfg(test)]
mod tests;

/// A passive value for a single response. A host that admits a certified
/// partial strict scan must verify its scan window separately.
pub struct Page<'a> {
    cut: TimedCut,
    tables: BTreeMap<&'a TableName, Arc<TableDef>>,
    record: bool,
    unwitnessed: bool,
}

/// The checked binding of one requested slot to its original reply. Decode
/// from this borrow, or consume its columns with a streaming decoder.
pub struct Slot<'a> {
    cut: Cut,
    request: &'a Query,
    def: &'a Arc<TableDef>,
    wire: &'a proto::Answer,
}

impl Slot<'_> {
    pub fn definition(&self) -> &Arc<TableDef> { self.def }

    pub fn decode(&self) -> Result<super::DecodedAnswer, Status> {
        let decoded = super::answer(self.def, self.wire)?;
        self.materialized(&decoded)?;
        Ok(decoded)
    }
}

impl<'a> Page<'a> {
    /// Match the selector and the first occurrence of every table. The
    /// definitions on the wire follow first-use order, including for joins.
    pub fn admit(
        database: DatabaseId, at: ReadAt, tables: impl ExactSizeIterator<Item = &'a TableName>,
        record: bool, unwitnessed: bool, page: &proto::ReadPage,
    ) -> Result<Self, Status> {
        let wire = page.cut.as_ref().ok_or_else(|| invalid("missing read cut"))?;
        let cut = super::table_versions::cut_from_wire(wire)?;
        let position = cut.basis.position();
        if !step::selector(database.0 == cut.basis.database_id(), at.exact(), at.at_least(), position) {
            return Err(invalid("RTDB adapter read changed its admitted cut"));
        }
        let speculative = page.speculative.as_ref().map(SpeculativeReadHeader::try_from).transpose()?;
        match (at, speculative) {
            (ReadAt::Speculative, Some(head)) if page.evidence.is_none() && head.position == position => {}
            (ReadAt::Head | ReadAt::AtLeast(_) | ReadAt::Exact(_), None) => {}
            _ => return Err(invalid("RTDB returned a read basis inconsistent with the selector, position or evidence")),
        }
        if wire.time_micros.is_some_and(|stamp| page.order_time_micros.is_none_or(|head| head < stamp)) {
            return Err(invalid("RTDB read order time does not cover its cut"));
        }
        if record && unwitnessed || tables.len() != page.answers.len() {
            return Err(invalid("RTDB adapter read changed the query shape"));
        }
        let mut definitions = page.definitions.iter();
        let mut admitted = BTreeMap::new();
        for table in tables {
            if let std::collections::btree_map::Entry::Vacant(slot) = admitted.entry(table) {
                let wire = definitions.next().ok_or_else(|| invalid("RTDB omitted a queried table's definition"))?;
                let def = super::definition(wire)?.def;
                if def.table != *table { return Err(invalid("RTDB returned a definition for another table")); }
                slot.insert(Arc::new(def));
            }
        }
        if definitions.next().is_some() { return Err(invalid("RTDB returned an unqueried table's definition")); }
        Ok(Self { cut, tables: admitted, record, unwitnessed })
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn get(&self, table: &TableName) -> Option<&TableDef> {
        self.tables.get(table).map(Arc::as_ref)
    }

    /// Check the request at this slot, including both ends of a continuation.
    /// The issuer alone can open the opaque tokens.
    pub fn answer<'s>(
        &'s self, query: &'s Query, after: Option<&SealedSectionCursor>, wire: &'s proto::Answer,
    ) -> Result<Slot<'s>, Status> {
        let def = self.tables.get(&query.predicate.table).ok_or_else(|| invalid("missing definition for answer"))?;
        if let Some(filter) = query.predicate.row_filter().filter(|filter| filter.has_spatial()) {
            filter.check(def).map_err(|_| invalid("invalid filter for the returned definition"))?;
        }
        if !wire.agrees_on_witness(self.unwitnessed) {
            return Err(invalid("RTDB answered with a witness that the read did not ask for, or without the one that it did"));
        }
        let answer = wire.answer.as_ref().ok_or_else(|| invalid("missing read answer"))?;
        let basis = self.cut.basis;
        let next = if let Wire::SectionPage(section) = answer {
            section.resume.as_ref().map(SealedSectionCursor::from_wire).transpose()?
        } else { None };
        for cursor in after.into_iter().chain(next.as_ref()) {
            if cursor.cut() != basis || cursor.time_micros != (basis.position() != 0).then_some(self.cut.system_time.0) {
                return Err(invalid("RTDB continued the section query at another cut"));
            }
        }
        if after.zip(next.as_ref()).is_some_and(|(a, b)| a.token() == b.token()) {
            return Err(invalid("repeated section continuation"));
        }
        if after.is_some() && !super::supports_section_cursor(&query.shape) {
            return Err(invalid("unexpected section continuation"));
        }
        if wire.count_contributors.is_some() != matches!(query.shape, Shape::CountContributors(_)) {
            return Err(invalid("contributor metadata must answer a contributor query"));
        }
        let aggregate = matches!(answer, Wire::SectionPage(section)
            if matches!(section.fragment, Some(Fragment::Count(_) | Fragment::Groups(_))));
        let may_stop = matches!(answer, Wire::Rows(rows) if rows.resume.is_some())
            && !query.predicate.has_membership() && match &query.shape {
                Shape::PrimaryRows { .. } => true,
                Shape::Rows { order, .. } => rtdb_typed::read::primary_order(&query.predicate, order),
                _ => false,
            };
        let resumed = after.is_some() && matches!(query.shape, Shape::Count | Shape::Aggregate { .. });
        let eligible = self.record && recordable_page(query, aggregate || resumed);
        check_record(eligible, may_stop, &wire.recorded_answer, &wire.answer_recipe)?;
        scope(wire.summary_footprint.as_ref(), &query.predicate)?;
        self.match_shape(query, def, answer)?;
        Ok(Slot { cut: basis, request: query, def, wire })
    }

    fn match_shape(&self, query: &Query, def: &TableDef, answer: &Wire) -> Result<(), Status> {
        let cut = self.cut.basis;
        let predicate = &query.predicate;
        let matches = match (&query.shape, answer) {
            (Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::InstantSeries { reduction: None, .. }
                | Shape::StrictScan { .. } | Shape::UnitRows { .. }, Wire::Rows(rows)) => {
                scope(rows.footprint.as_ref(), predicate)?;
                rows.ranked_resume.is_none() && rows.ranked_meta.is_none()
            }
            (shape, Wire::SectionPage(section)) => match (&section.fragment, shape) {
                (Some(Fragment::Rows(rows)), Shape::Rows { .. } | Shape::StrictScan { .. }) => {
                    scope(rows.footprint.as_ref(), predicate)?;
                    section.resume.is_some() && rows.resume.is_none() && rows.ranked_resume.is_none() && rows.ranked_meta.is_none()
                }
                (Some(Fragment::Count(_)), Shape::Count | Shape::CountContributors(_)) => true,
                (Some(Fragment::Groups(_)), Shape::Aggregate { .. }) => true,
                _ => false,
            },
            (Shape::Describe, Wire::Described(_)) | (Shape::FirstExpiry { .. }, Wire::FirstExpiry(_))
                | (Shape::Count | Shape::CompleteCount | Shape::CountContributors(_), Wire::Count(_))
                | (Shape::InstantSeries { reduction: Some(_), .. }, Wire::Groups(_))
                | (Shape::Aggregate { .. } | Shape::CompleteGroups { .. } | Shape::LiveMin { .. }, Wire::Groups(_)) => true,
            (Shape::EmptyRange { after, .. }, Wire::EmptyRange(range)) =>
                range.first_occupied.is_none_or(|at| after.0 < at && at <= cut.position()),
            (Shape::Total { index, .. }, Wire::Total(total)) =>
                matches!(def.index(index).map(|i| &i.kind), Some(IndexKind::Total { sums, .. }) if total.sums.len() == sums.len()),
            (Shape::Text { after, .. } | Shape::Spatial { after, .. }, Wire::Ranked(rows)) => {
                ranked(cut, after.as_ref(), rows.ranked_resume.as_ref())?;
                scope(rows.footprint.as_ref(), predicate)?;
                if let Some(meta) = &rows.ranked_meta {
                    super::ranked_page_meta_from_wire(meta, matches!(query.shape, Shape::Text { .. }))?;
                }
                rows.footprint.is_some() && rows.resume.is_none()
            }
            (Shape::Vector { after, near, within, .. }, Wire::Nearest(rows)) => {
                ranked(cut, after.as_ref(), rows.resume.as_ref())?;
                scope(rows.footprint.as_ref(), predicate)?;
                let served = super::vector_served(rows.served.as_ref())?;
                if let Some(meta) = &rows.ranked_meta {
                    let meta = super::ranked_page_meta_from_wire(meta, false)?;
                    if !served.exact || meta.index_version.router_generation.is_some() {
                        return Err(invalid("nearest metadata on an approximate page"));
                    }
                }
                rows.footprint.is_some() && served.answers(*near, *within)
            }
            (Shape::Fuse { after, components, .. }, Wire::Fused(page)) => {
                query.check_fuse().map_err(Status::invalid_argument)?;
                ranked(cut, after.as_ref(), page.resume.as_ref())?;
                scope(page.footprint.as_ref(), predicate)?;
                let split = !query.shares_fuse_selection();
                for (leg, reply) in components.iter().zip(&page.components) {
                    let footprint = super::ranked_footprint(reply.footprint.as_ref())?;
                    if footprint.derived.is_some() || footprint.scope_agreement(&leg.predicate) != (true, true, true) {
                        return Err(invalid("RTDB returned a fusion component outside its requested selection"));
                    }
                    check_record(self.record && split && !leg.predicate.every_place(), false,
                        &reply.recorded_answer, &reply.answer_recipe)?;
                    match &leg.rank {
                        FuseRank::Text { .. } | FuseRank::Spatial { .. } if reply.served.is_none() => {}
                        FuseRank::Vector { near, within, .. } if super::vector_served(reply.served.as_ref())?.answers(*near, *within) => {}
                        _ => return Err(invalid("wrong fusion report")),
                    }
                }
                page.footprint.is_some() && components.len() == page.components.len()
            }
            (Shape::NearestJoin { after, right, .. } | Shape::SpatialJoin { after, right, .. }, Wire::Joined(page)) => {
                let left = page.left.as_ref().ok_or_else(|| invalid("missing left page"))?;
                let other = page.right_definition.as_ref().ok_or_else(|| invalid("missing join definition"))?;
                if super::definition(other)?.def.table != right.predicate.table {
                    return Err(invalid("RTDB must name the requested right table and issue only join side witnesses"));
                }
                let next = page.resume.as_ref().map(super::join_cursor).transpose()?;
                for cursor in after.iter().chain(next.as_ref()) {
                    cursor.check_cut(cut).map_err(|_| invalid("RTDB returned a join continuation for another cut"))?;
                }
                scope(left.footprint.as_ref(), predicate)?;
                for side in &page.right {
                    scope(side.footprint.as_ref(), &right.predicate)?;
                    ranked(cut, None, side.ranked_resume.as_ref())?;
                }
                left.ranked_resume.is_none() && (next.is_none() || next != *after)
            }
            _ => false,
        };
        if !matches { return Err(invalid("RTDB answered a query outside its predicate, shape or cut")); }
        Ok(())
    }
}

fn check_record(eligible: bool, may_stop: bool, token: &[u8], recipe: &[u8]) -> Result<(), Status> {
    if !step::record(eligible, may_stop, !token.is_empty(), !recipe.is_empty()) {
        return Err(invalid("RTDB omitted a requested recorded answer"));
    }
    Ok(())
}

fn scope(footprint: Option<&proto::ReadFootprint>, predicate: &Predicate) -> Result<(), Status> {
    if let Some(footprint) = footprint {
        if super::footprint_from_wire(footprint)?.scope_agreement(predicate) != (true, true, true) {
            return Err(invalid("RTDB returned a read footprint for another selection"));
        }
    }
    Ok(())
}

fn ranked(cut: Cut, after: Option<&super::RankedCursor>, next: Option<&proto::RankedCursor>) -> Result<(), Status> {
    let next = next.map(super::ranked_cursor).transpose()?;
    for cursor in after.into_iter().chain(next.as_ref()) {
        cursor.check_cut(cut).map_err(|_| invalid("ranked continuation at another cut"))?;
    }
    if after.zip(next.as_ref()).is_some_and(|(a, b)| a == b) {
        return Err(invalid("repeated ranked continuation"));
    }
    Ok(())
}
