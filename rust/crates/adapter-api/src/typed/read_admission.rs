//! Bind a read reply to the request before a caller discards its evidence.
//! The header and slot checks borrow the wire buffers. A caller may then
//! decode Arrow in place or materialize the typed rows with the same contract.
use std::{collections::BTreeMap, sync::Arc};

use rtdb_typed_model::{filter::Predicate, query::{FuseComponent, FuseRank, Query, Shape}, query_witness::recordable_page};
use rtdb_schema::model::{IndexKind, TableDef, TableName};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut};
use rtdb_wire::status::Status;

use super::{ReadAt, SealedSectionCursor, SpeculativeReadHeader, invalid, proto};
use proto::answer::{Answer as Wire, section_page::Fragment};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_admission_w40_step;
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
        check_basis(at, page, position)?;
        step::witnessed_time(
            at == ReadAt::Head, tables.len(), page.complete,
            page.witnessed_lo_micros, page.witnessed_hi_micros,
        ).map_err(|fault| match fault {
            step::TimeFault::Opening => invalid("Only a complete head opening can report witnessed time"),
            step::TimeFault::Interval => invalid("Invalid witnessed time interval"),
        })?;
        if !read_admission_w40_step::answers_each(record, unwitnessed, tables.len(), page.answers.len()) {
            return Err(invalid("RTDB adapter read changed the query shape"));
        }
        Ok(Self { cut, tables: admitted_definitions(tables, page)?, record, unwitnessed })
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
        let next = if let Wire::SectionPage(section) = answer {
            section.resume.as_ref().map(SealedSectionCursor::from_wire).transpose()?
        } else { None };
        self.check_continuation(query, after, next.as_ref())?;
        if wire.count_contributors.is_some() != matches!(query.shape, Shape::CountContributors(_)) {
            return Err(invalid("contributor metadata must answer a contributor query"));
        }
        check_record(
            self.is_recordable(query, answer, after.is_some()), may_stop(query, answer), wire.witness.as_ref(),
        )?;
        scope(wire.summary_footprint.as_ref(), &query.predicate)?;
        self.match_shape(query, def, answer)?;
        Ok(Slot { cut: self.cut.basis, request: query, def, wire })
    }

    /// A section goes on at the cut of the page, by another token, and only where its query has sections.
    fn check_continuation(
        &self, query: &Query, after: Option<&SealedSectionCursor>, next: Option<&SealedSectionCursor>,
    ) -> Result<(), Status> {
        let TimedCut { basis, system_time } = self.cut;
        for cursor in after.into_iter().chain(next) {
            if !read_admission_w40_step::goes_on_at(cursor.cut() == basis, basis.position(), system_time.0, cursor.time_micros) {
                return Err(invalid("RTDB continued the section query at another cut"));
            }
        }
        if after.zip(next).is_some_and(|(a, b)| a.token() == b.token()) {
            return Err(invalid("repeated section continuation"));
        }
        if after.is_some() && !super::supports_section_cursor(&query.shape) {
            return Err(invalid("unexpected section continuation"));
        }
        Ok(())
    }

    fn is_recordable(&self, query: &Query, answer: &Wire, resumes: bool) -> bool {
        let aggregate = matches!(answer, Wire::SectionPage(section)
            if matches!(section.fragment, Some(Fragment::Count(_) | Fragment::Groups(_))));
        let resumed = resumes && matches!(query.shape, Shape::Count | Shape::Aggregate { .. });
        self.record && recordable_page(query, aggregate || resumed)
    }

    fn match_shape(&self, query: &Query, def: &TableDef, answer: &Wire) -> Result<(), Status> {
        let matches = match answer {
            Wire::Rows(rows) => plain_rows(query, rows)?,
            Wire::SectionPage(section) => section_page(query, section)?,
            Wire::Ranked(rows) => self.ranked_rows(query, rows)?,
            Wire::Nearest(rows) => self.nearest_rows(query, rows)?,
            Wire::Fused(page) => self.fused_page(query, page)?,
            Wire::Joined(page) => self.joined_page(query, page)?,
            _ => self.is_summary(query, def, answer),
        };
        if !matches { return Err(invalid("RTDB answered a query outside its predicate, shape or cut")); }
        Ok(())
    }

    /// Whether an answer without rows is one to the shape of the query.
    fn is_summary(&self, query: &Query, def: &TableDef, answer: &Wire) -> bool {
        match (&query.shape, answer) {
            (Shape::Describe, Wire::Described(_))
                | (Shape::Count | Shape::CompleteCount | Shape::CountContributors(_), Wire::Count(_))
                | (Shape::InstantSeries { reduction: Some(_), .. }, Wire::Groups(_))
                | (Shape::Aggregate { .. } | Shape::CompleteGroups { .. }, Wire::Groups(_)) => true,
            (Shape::Total { index, .. }, Wire::Total(total)) =>
                matches!(def.index(index).map(|i| &i.kind), Some(IndexKind::Total { sums, .. }) if total.sums.len() == sums.len()),
            _ => false,
        }
    }

    fn ranked_rows(&self, query: &Query, rows: &proto::answer::Rows) -> Result<bool, Status> {
        let (Shape::Text { after, .. } | Shape::Spatial { after, .. }) = &query.shape else { return Ok(false) };
        ranked(self.cut.basis, after.as_ref(), rows.ranked_resume.as_ref())?;
        scope(rows.footprint.as_ref(), &query.predicate)?;
        if let Some(meta) = &rows.ranked_meta {
            super::ranked_page_meta_from_wire(meta, matches!(query.shape, Shape::Text { .. }))?;
        }
        Ok(rows.footprint.is_some() && rows.resume.is_none())
    }

    fn nearest_rows(&self, query: &Query, rows: &proto::answer::Nearest) -> Result<bool, Status> {
        let Shape::Vector { after, near, within, .. } = &query.shape else { return Ok(false) };
        ranked(self.cut.basis, after.as_ref(), rows.resume.as_ref())?;
        scope(rows.footprint.as_ref(), &query.predicate)?;
        let served = super::vector_served(rows.served.as_ref())?;
        if let Some(meta) = &rows.ranked_meta {
            let meta = super::ranked_page_meta_from_wire(meta, false)?;
            if !served.exact || meta.index_version.router_generation.is_some() {
                return Err(invalid("nearest metadata on an approximate page"));
            }
        }
        Ok(rows.footprint.is_some() && served.answers(*near, *within))
    }

    fn fused_page(&self, query: &Query, page: &proto::answer::Fused) -> Result<bool, Status> {
        let Shape::Fuse { after, components, .. } = &query.shape else { return Ok(false) };
        query.check_fuse().map_err(Status::invalid_argument)?;
        ranked(self.cut.basis, after.as_ref(), page.resume.as_ref())?;
        scope(page.footprint.as_ref(), &query.predicate)?;
        let split = !query.shares_fuse_selection();
        for (leg, reply) in components.iter().zip(&page.components) { self.check_component(leg, reply, split)?; }
        Ok(page.footprint.is_some() && components.len() == page.components.len())
    }

    fn check_component(&self, leg: &FuseComponent, reply: &proto::answer::fused::Component, split: bool) -> Result<(), Status> {
        let footprint = super::ranked_footprint(reply.footprint.as_ref())?;
        if footprint.derived.is_some() || footprint.scope_agreement(&leg.predicate) != (true, true, true) {
            return Err(invalid("RTDB returned a fusion component outside its requested selection"));
        }
        check_record(self.record && split && !leg.predicate.every_place(), false, reply.witness.as_ref())?;
        check_served(&leg.rank, reply.served.as_ref())
    }

    fn joined_page(&self, query: &Query, page: &proto::answer::Joined) -> Result<bool, Status> {
        let (Shape::NearestJoin { after, right, .. } | Shape::SpatialJoin { after, right, .. }
            | Shape::CorrelatedSpatialJoin { after, right, .. }) = &query.shape
            else { return Ok(false) };
        let left = page.left.as_ref().ok_or_else(|| invalid("missing left page"))?;
        let other = page.right_definition.as_ref().ok_or_else(|| invalid("missing join definition"))?;
        if super::definition(other)?.def.table != right.predicate.table {
            return Err(invalid("RTDB must name the requested right table and issue only join side witnesses"));
        }
        let next = page.resume.as_ref().map(super::join_cursor).transpose()?;
        for cursor in after.iter().chain(next.as_ref()) {
            cursor.check_cut(self.cut.basis).map_err(|_| invalid("RTDB returned a join continuation for another cut"))?;
        }
        scope(left.footprint.as_ref(), &query.predicate)?;
        for side in &page.right {
            scope(side.footprint.as_ref(), &right.predicate)?;
            ranked(self.cut.basis, None, side.ranked_resume.as_ref())?;
        }
        Ok(left.ranked_resume.is_none() && (next.is_none() || next != *after))
    }
}

/// Only a speculative read is answered at a head that nobody has made durable.
fn check_basis(at: ReadAt, page: &proto::ReadPage, position: u64) -> Result<(), Status> {
    let head = page.speculative.as_ref().map(SpeculativeReadHeader::try_from).transpose()?.map(|head| head.position);
    if !read_admission_w40_step::is_based(matches!(at, ReadAt::Speculative), head, page.evidence.is_some(), position) {
        return Err(invalid("RTDB returned a read basis inconsistent with the selector, position or evidence"));
    }
    Ok(())
}

/// The definition of each table, which the wire holds in the order in which the queries first name them.
fn admitted_definitions<'a>(
    tables: impl Iterator<Item = &'a TableName>, page: &proto::ReadPage,
) -> Result<BTreeMap<&'a TableName, Arc<TableDef>>, Status> {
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
    Ok(admitted)
}

fn may_stop(query: &Query, answer: &Wire) -> bool {
    let ordered = match &query.shape {
        Shape::PrimaryRows { .. } => true,
        Shape::Rows { order, .. } => rtdb_typed_model::read::primary_order(&query.predicate, order),
        _ => false,
    };
    let resumes = matches!(answer, Wire::Rows(rows) if rows.resume.is_some());
    read_admission_w40_step::may_stop(resumes, query.predicate.has_membership(), ordered)
}

fn plain_rows(query: &Query, rows: &proto::answer::Rows) -> Result<bool, Status> {
    let (Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::InstantSeries { reduction: None, .. }
        | Shape::StrictScan { .. } | Shape::UnitRows { .. }) = &query.shape else { return Ok(false) };
    scope(rows.footprint.as_ref(), &query.predicate)?;
    Ok(read_admission_w40_step::is_unranked(rows.ranked_resume.is_some(), rows.ranked_meta.is_some()))
}

fn section_page(query: &Query, section: &proto::answer::SectionPage) -> Result<bool, Status> {
    Ok(match (&section.fragment, &query.shape) {
        (Some(Fragment::Rows(rows)), Shape::Rows { .. } | Shape::StrictScan { .. }) => {
            scope(rows.footprint.as_ref(), &query.predicate)?;
            read_admission_w40_step::is_fragment(
                section.resume.is_some(), rows.resume.is_some(), rows.ranked_resume.is_some(), rows.ranked_meta.is_some(),
            )
        }
        (Some(Fragment::Count(_)), Shape::Count | Shape::CountContributors(_))
            | (Some(Fragment::Groups(_)), Shape::Aggregate { .. }) => true,
        _ => false,
    })
}

/// Only a component over vectors says how it was served, and it was served as its query asked.
fn check_served(rank: &FuseRank, served: Option<&proto::VectorServed>) -> Result<(), Status> {
    match rank {
        FuseRank::Text { .. } | FuseRank::Spatial { .. } if served.is_none() => Ok(()),
        FuseRank::Vector { near, within, .. } if super::vector_served(served)?.answers(*near, *within) => Ok(()),
        _ => Err(invalid("wrong fusion report")),
    }
}

fn check_record(eligible: bool, may_stop: bool, witness: Option<&proto::QueryWitness>) -> Result<(), Status> {
    let complete = witness.is_some_and(|value| !value.token.is_empty() && !value.recipe.is_empty());
    if !step::record(eligible, may_stop, witness.is_some(), complete) {
        return Err(invalid("RTDB returned a missing, unexpected or incomplete query witness"));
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
