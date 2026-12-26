//! One logical charge per output answer. Physical Arrow buffers, serialized envelopes and the
//! workspace taken by an executor have separate bounds. The row image is the RTDB projection,
//! before a client hides generation units, strips witness columns or converts the result.

use arrow_array::{Array, BinaryArray, ListArray, RecordBatch};
use rtdb_value::error::Result;

use super::{AdapterRow, PageBytes, TypedAnswer};
use crate::{
    count_contributors, filter::Keyset, model::{ID, PLACE, Row, TableDef, UNITS},
    query::{self, AggregateFragment, Answer, JoinCursor, MeasureFragment, RankedCursor, RankedPage, RankedPageMeta, ReadFootprint},
    submit::columnar::{arrow_value_at, row_units}, workspace,
};

/// Accumulates one answer, including every side of a join. An excess or an unrepresentable
/// charge is sticky. A caller that requested no limit need not walk any row buffers.
pub struct AnswerCharge {
    page: Option<PageBytes>,
    exceeded: bool,
}

impl AnswerCharge {
    pub fn new(limit: Option<u64>) -> Self {
        Self { page: limit.map(PageBytes::new), exceeded: limit == Some(0) }
    }

    fn hold(&mut self, bytes: Option<u64>) {
        if let Some(page) = &mut self.page {
            self.exceeded |= !page.holds(bytes);
        }
    }

    pub fn fits(&self) -> bool { !self.exceeded }

    pub fn ordered(&mut self, resume: Option<&Keyset>) {
        if let Some(cursor) = resume { self.hold(query::checked_keyset_bytes(cursor)); }
    }

    pub fn section(&mut self) { self.hold(Some(256)); }

    pub fn ranked<D>(&mut self, footprint: &ReadFootprint<D>, resume: Option<&RankedCursor>, meta: Option<&RankedPageMeta>) {
        if self.page.is_none() { return; }
        self.hold(query::checked_footprint_bytes(footprint));
        if let Some(cursor) = resume { self.hold(query::checked_ranked_cursor_bytes(cursor)); }
        if let Some(meta) = meta { self.hold(query::checked_ranked_page_meta_bytes(meta)); }
    }

    pub fn vector_report(&mut self) { self.hold(Some(size_of::<query::VectorServed>() as u64)); }

    pub fn join(&mut self, resume: Option<&JoinCursor>) {
        let Some(cursor) = resume else { return };
        self.hold(Some(size_of::<JoinCursor>() as u64));
        for part in [&cursor.left, &cursor.right].into_iter().flatten() {
            self.hold(query::checked_ranked_cursor_bytes(part));
        }
    }

    /// The same logical images as the row decoder, without a second IPC decode or materializing
    /// a page of rows. Null columns are absent from an RTDB row. Units are a set.
    pub fn arrow_rows(&mut self, def: &TableDef, batches: &[RecordBatch]) -> std::result::Result<(), &'static str> {
        if self.page.is_none() { return Ok(()); }
        for batch in batches {
            let address = |name: &str| batch.column_by_name(name)
                .and_then(|col| col.as_any().downcast_ref::<BinaryArray>()).ok_or("missing Arrow row address");
            let ids = address(ID)?;
            let places = address(PLACE)?;
            let units = batch.column_by_name(UNITS).and_then(|col| col.as_any().downcast_ref::<ListArray>())
                .ok_or("missing Arrow row units")?;
            for index in 0..batch.num_rows() {
                if self.exceeded { return Ok(()); }
                let mut fields = 0usize;
                for column in &def.columns {
                    let Some(array) = batch.column_by_name(&column.name) else { continue };
                    if array.is_null(index) { continue; }
                    let value = arrow_value_at(&column.ty, array.as_ref(), index)?;
                    fields = fields.saturating_add(workspace::field_bytes(&column.name, &value));
                }
                let held = Row::image_bytes(ids.value(index).len(), places.value(index).len(), &row_units(units, index)?, fields);
                self.hold(query::checked_row_image_bytes(held));
            }
        }
        Ok(())
    }

    fn ranked_page<D>(&mut self, page: &RankedPage<AdapterRow, D>) {
        self.ranked(&page.footprint, page.resume.as_ref(), page.meta.as_ref());
        for ((row, _), _) in &page.rows { self.hold(query::checked_row_page_bytes(row)); }
    }

    fn aggregate(&mut self, fragment: &AggregateFragment) {
        match fragment {
            AggregateFragment::Count(_) => self.hold(Some(size_of::<u64>() as u64)),
            AggregateFragment::Groups(groups) => for group in groups {
                self.hold(Some(size_of_val(group) as u64));
                for key in &group.key { self.hold(u64::try_from(key.held_bytes()).ok()); }
                for measure in &group.measures {
                    let heap = match measure {
                        MeasureFragment::Value(value) => value.heap_bytes(),
                        MeasureFragment::IntegerSum(_) => 0,
                    };
                    self.hold(size_of_val(measure).checked_add(heap).and_then(|bytes| u64::try_from(bytes).ok()));
                }
            },
        }
    }

    /// Native pages and decoded wire answers differ only in the representations of sealed information.
    pub fn materialized<C, D>(&mut self, answer: &Answer<AdapterRow, C, D>, contributors: Option<&count_contributors::Page>) {
        if self.page.is_none() { return; }
        if let Some(page) = contributors { self.hold(Some(page.charge)); }
        match answer {
            Answer::Rows { rows, resume } => {
                self.ordered(resume.as_ref());
                for (row, _) in rows { self.hold(query::checked_row_page_bytes(row)); }
            }
            Answer::SectionRows { rows, .. } => {
                self.section();
                for (row, _) in rows { self.hold(query::checked_row_page_bytes(row)); }
            }
            Answer::Ranked(page) => self.ranked_page(page),
            Answer::Nearest { page, .. } => {
                self.ranked_page(page);
                self.vector_report();
            }
            Answer::Described(described) => self.hold(query::checked_described_bytes(described)),
            Answer::Joined { left, right, resume, .. } => {
                self.ranked_page(left);
                for side in right { self.ranked_page(side); }
                self.join(resume.as_ref());
            }
            Answer::Fused { page, footprints, served, truncated } => {
                self.ranked(&page.footprint, page.resume.as_ref(), page.meta.as_ref());
                self.hold(query::checked_fused_report_bytes(served, truncated));
                for footprint in footprints { self.hold(query::checked_footprint_bytes(footprint)); }
                for (hit, _) in &page.rows { self.hold(query::checked_row_page_bytes(&hit.row.0)); }
            }
            Answer::Count(value) => self.hold(Some(size_of_val(value) as u64)),
            Answer::Groups(groups) => for group in groups {
                self.hold(query::group_page::checked_group_bytes(group).ok());
            },
            Answer::SectionAggregate { fragment, resume } => {
                if resume.is_some() { self.section(); }
                self.aggregate(fragment);
            }
            Answer::Total { count, sums } => {
                self.hold(Some(size_of_val(count) as u64));
                self.hold(u64::try_from(size_of_val(sums.as_slice())).ok());
            }
            Answer::EmptyRange { first_occupied } => self.hold(Some(size_of_val(first_occupied) as u64)),
            Answer::FirstExpiry(expiry) => self.hold(Some(size_of_val(expiry) as u64)),
        }
    }
}

impl TypedAnswer {
    /// Apply to final output only. A fused query's internal candidate windows do not consume its output limit.
    pub fn check_page_bytes(&self, limit: Option<u64>) -> Result<()> {
        let Some(cap) = limit else { return Ok(()) };
        let mut charge = AnswerCharge::new(limit);
        charge.materialized(&self.answer, self.count_contributors.as_ref());
        if charge.fits() { Ok(()) } else { Err(crate::errors::read_page_bytes_exceeded(cap)) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{TableName, Value};

    fn footprint<D>(derived: D) -> ReadFootprint<D> {
        ReadFootprint {
            table: TableName::new("app", "places").unwrap(),
            places: [vec![1, 2]].into(), families: [vec![3]].into(),
            derived: Some(derived), text_statistics_partition_limit: false,
            text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        }
    }

    fn boundary<C, D>(answer: &Answer<AdapterRow, C, D>, exact: u64) {
        for limit in [exact - 1, exact, exact + 1] {
            let mut charge = AnswerCharge::new(Some(limit));
            charge.materialized(answer, None);
            assert_eq!(charge.fits(), limit >= exact);
        }
    }

    #[test]
    fn sealing_and_component_reports_have_one_charge_even_without_hits() {
        let footprint_bytes = query::checked_footprint_bytes(&footprint([0u8; 4096])).unwrap();
        assert_eq!(query::checked_footprint_bytes(&footprint(())), Some(footprint_bytes));
        let answer: Answer<AdapterRow, (), ()> = Answer::Fused {
            page: RankedPage { rows: vec![], resume: None, footprint: footprint(()), meta: None },
            served: vec![None, None], truncated: vec![false, false], footprints: vec![footprint(()), footprint(())],
        };
        let report = query::checked_fused_report_bytes(&[None, None], &[false, false]).unwrap();
        boundary(&answer, 3 * footprint_bytes + report);
    }

    #[test]
    fn section_and_summary_payloads_pay_even_without_a_row() {
        type A = Answer<AdapterRow, (), ()>;
        boundary(&A::SectionRows { rows: vec![], resume: () }, 256);
        boundary(&A::Count(0), 8);
        boundary(&A::Total { count: 0, sums: vec![1, 2] }, 8 + 2 * 16);
        boundary(&A::SectionAggregate { fragment: AggregateFragment::Count(0), resume: Some(()) }, 256 + 8);
        let group = query::Group { key: vec![Value::Utf8("West".into())], measures: vec![] };
        let size = query::group_page::checked_group_bytes(&group).unwrap();
        boundary(&A::Groups(vec![group]), size);
    }

    #[test]
    fn overflow_cannot_be_undone_by_an_empty_side() {
        let mut charge = AnswerCharge::new(Some(u64::MAX));
        charge.hold(Some(u64::MAX));
        assert!(charge.fits());
        charge.hold(Some(1));
        charge.hold(Some(0));
        assert!(!charge.fits());
    }
}
