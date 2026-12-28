//! One logical charge per output answer. Physical Arrow buffers, serialized envelopes and the
//! workspace taken by an executor have separate bounds. The row image is the RTDB projection,
//! before a client strips witness columns or converts the result.

#[path = "answer_charge_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_charge_step;

use answer_charge_step as step;

#[cfg(feature = "arrow")]
use arrow_array::{Array, BinaryArray, ListArray, RecordBatch};
use rtdb_value::error::Result;

use super::{AdapterRow, AnswerCharge, TypedAnswer};
use crate::{
    count_contributors, filter::Keyset,
    query::{self, AggregateFragment, Answer, JoinCursor, JoinLeft, MeasureFragment, RankedCursor, RankedPage, RankedPageMeta, ReadFootprint},
};
#[cfg(feature = "arrow")]
use rtdb_schema::model::{ID, Row, TableDef, UNITS};
#[cfg(feature = "arrow")]
use crate::{submit::columnar::{arrow_value_at, row_units}, workspace};

impl AnswerCharge {
    pub fn ordered(&mut self, resume: Option<&Keyset>) {
        if let Some(cursor) = resume { self.hold(query::checked_keyset_bytes(cursor)); }
    }

    pub fn ranked<D>(&mut self, footprint: &ReadFootprint<D>, resume: Option<&RankedCursor>, meta: Option<&RankedPageMeta>) {
        if !self.limited() { return; }
        self.hold(query::checked_footprint_bytes(footprint));
        if let Some(cursor) = resume { self.hold(query::checked_ranked_cursor_bytes(cursor)); }
        if let Some(meta) = meta { self.hold(query::checked_ranked_page_meta_bytes(meta)); }
    }

    pub fn vector_report(&mut self) { self.hold(step::held_bytes(size_of::<query::VectorServed>())); }

    pub fn join(&mut self, resume: Option<&JoinCursor>) {
        let Some(cursor) = resume else { return };
        self.hold(step::held_bytes(size_of::<JoinCursor>()));
        match &cursor.left {
            Some(JoinLeft::Rows(key)) => self.ordered(Some(key)),
            Some(JoinLeft::Ranked(rank)) => self.hold(query::checked_ranked_cursor_bytes(rank)),
            None => {}
        }
        if let Some(rank) = &cursor.right { self.hold(query::checked_ranked_cursor_bytes(rank)); }
    }

    /// The same logical images as the row decoder, without a second IPC decode or materializing
    /// a page of rows. Null columns are absent from an RTDB row. Units are a set.
    #[cfg(feature = "arrow")]
    pub fn arrow_rows(&mut self, def: &TableDef, batches: &[RecordBatch]) -> std::result::Result<(), &'static str> {
        if !self.limited() { return Ok(()); }
        for batch in batches {
            let address = |name: &str| batch.column_by_name(name)
                .and_then(|col| col.as_any().downcast_ref::<BinaryArray>()).ok_or("missing Arrow row address");
            let ids = address(ID)?;
            let units = batch.column_by_name(UNITS).and_then(|col| col.as_any().downcast_ref::<ListArray>())
                .ok_or("missing Arrow row units")?;
            for index in 0..batch.num_rows() {
                if !self.fits() { return Ok(()); }
                let fields = Self::arrow_fields(def, batch, index)?;
                let (prefix, suffix) = rtdb_storage_encoding::row_key::split_key(ids.value(index)).ok_or("invalid Arrow row key")?;
                let held = Row::image_bytes(suffix.len(), prefix.len(), &row_units(units, index)?, fields);
                self.hold(query::hit_page_bytes(held));
            }
        }
        Ok(())
    }

    #[cfg(feature = "arrow")]
    fn arrow_fields(def: &TableDef, batch: &RecordBatch, index: usize) -> std::result::Result<usize, &'static str> {
        let mut fields = 0usize;
        for column in &def.columns {
            let Some(array) = batch.column_by_name(&column.name) else { continue };
            if array.is_null(index) { continue; }
            let value = arrow_value_at(&column.ty, array.as_ref(), index)?;
            fields = step::field_total(fields, workspace::field_bytes(&column.name, &value));
        }
        Ok(fields)
    }

    pub fn ranked_page<D>(&mut self, page: &RankedPage<AdapterRow, D>) {
        if !self.limited() { return; }
        self.ranked(&page.footprint, page.resume.as_ref(), page.meta.as_ref());
        for ((row, _), _) in &page.rows { self.hold(query::checked_row_page_bytes(row)); }
    }

    fn aggregate(&mut self, fragment: &AggregateFragment) {
        match fragment {
            AggregateFragment::Count(_) => self.hold(step::count_bytes()),
            AggregateFragment::Groups(groups) => for group in groups {
                self.hold(step::held_bytes(size_of_val(group)));
                for key in &group.key { self.hold(step::held_bytes(key.held_bytes())); }
                for measure in &group.measures {
                    let heap = step::measure_heap(match measure {
                        MeasureFragment::Value(value) => Some(value.heap_bytes()),
                        MeasureFragment::IntegerSum(_) => None,
                    });
                    self.hold(step::measure_bytes(size_of_val(measure), heap));
                }
            },
        }
    }

    /// Native pages and decoded wire answers differ only in the representations of sealed information.
    pub fn materialized<C, D>(&mut self, answer: &Answer<AdapterRow, C, D>, contributors: Option<&count_contributors::Page>) {
        if !self.limited() { return; }
        if let Some(page) = contributors { self.hold(Some(page.charge)); }
        self.row_payload(answer);
        self.summary_payload(answer);
    }

    fn row_payload<C, D>(&mut self, answer: &Answer<AdapterRow, C, D>) {
        match answer {
            Answer::Rows { rows, resume } => {
                self.ordered(resume.as_ref());
                self.rows_payload(rows);
            }
            Answer::SectionRows { rows, .. } => {
                self.section();
                self.rows_payload(rows);
            }
            Answer::Ranked(page) => self.ranked_page(page),
            Answer::Nearest { page, .. } => {
                self.ranked_page(page);
                self.vector_report();
            }
            Answer::Joined { left, right, resume, .. } => self.joined_pages(left, right, resume.as_ref()),
            Answer::Fused { page, footprints, served, truncated } => self.fused_page(page, footprints, served, truncated),
            Answer::Count(_) | Answer::Groups(_) | Answer::SectionAggregate { .. } | Answer::Total { .. }
            | Answer::Described(_) => {}
        }
    }

    fn rows_payload(&mut self, rows: &[AdapterRow]) {
        for (row, _) in rows { self.hold(query::checked_row_page_bytes(row)); }
    }

    fn joined_pages<D>(&mut self, left: &RankedPage<AdapterRow, D>, right: &[RankedPage<AdapterRow, D>], resume: Option<&JoinCursor>) {
        self.ranked_page(left);
        for side in right { self.ranked_page(side); }
        self.join(resume);
    }

    fn fused_page<D>(
        &mut self, page: &RankedPage<query::FusedHit<AdapterRow>, D>, footprints: &[ReadFootprint<D>],
        served: &[Option<query::VectorServed>], truncated: &[bool],
    ) {
        self.ranked(&page.footprint, page.resume.as_ref(), page.meta.as_ref());
        self.hold(query::checked_fused_report_bytes(served, truncated));
        for footprint in footprints { self.hold(query::checked_footprint_bytes(footprint)); }
        for (hit, _) in &page.rows { self.hold(query::checked_row_page_bytes(&hit.row.0)); }
    }

    fn summary_payload<C, D>(&mut self, answer: &Answer<AdapterRow, C, D>) {
        match answer {
            Answer::Described(described) => self.hold(query::checked_described_bytes(described)),
            Answer::Count(_) => self.hold(step::count_bytes()),
            Answer::Groups(groups) => self.group_page(groups),
            Answer::SectionAggregate { fragment, resume } => self.section_fragment(fragment, resume.is_some()),
            Answer::Total { sums, .. } => {
                self.hold(step::count_bytes());
                self.hold(step::sum_bytes(sums.len()));
            }
            Answer::Rows { .. } | Answer::SectionRows { .. } | Answer::Ranked(_) | Answer::Nearest { .. }
            | Answer::Joined { .. } | Answer::Fused { .. } => {}
        }
    }

    fn group_page(&mut self, groups: &[query::Group]) {
        for group in groups { self.hold(query::group_page::checked_group_bytes(group).ok()); }
    }

    fn section_fragment(&mut self, fragment: &AggregateFragment, resume: bool) {
        if let Some(bytes) = step::section_bytes(resume) { self.hold(Some(bytes)); }
        self.aggregate(fragment);
    }
}

impl TypedAnswer {
    /// Apply to final output only. A fused query's internal candidate windows do not consume its output limit.
    pub fn check_page_bytes(&self, limit: Option<u64>) -> Result<()> {
        let Some(cap) = limit else { return Ok(()) };
        let mut charge = AnswerCharge::new(limit);
        charge.materialized(&self.answer, self.count_contributors.as_ref());
        match step::refused(cap, charge.fits()) {
            Some(limit) => Err(crate::errors::read_page_bytes_exceeded(limit)),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::{TableName, Value};

    fn footprint<D>(derived: D) -> ReadFootprint<D> {
        ReadFootprint {
            table: TableName::new("app", "places").unwrap(),
            partition_in: [vec![1, 2]].into(), partition_prefixes: [vec![3]].into(),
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
    fn section_charges_preserve_a_prior_refusal() {
        let mut charge = AnswerCharge::new(Some(512));
        charge.section();
        assert_eq!(charge.remaining(), Some(256));
        charge.hold(Some(257));
        charge.section();
        assert!(!charge.fits());
        assert_eq!(charge.remaining(), Some(0));
    }

    #[test]
    fn section_and_summary_payloads_pay_even_without_a_row() {
        type A = Answer<AdapterRow, (), ()>;
        boundary(&A::SectionRows { rows: vec![], resume: () }, 256);
        boundary(&A::Count(0), 8);
        boundary(&A::Total { count: 0, sums: vec![1, 2] }, 8 + 2 * 16);
        boundary(&A::SectionAggregate { fragment: AggregateFragment::Count(0), resume: Some(()) }, 256 + 8);
        boundary(&A::SectionAggregate { fragment: AggregateFragment::Count(0), resume: None }, 8);
        let group = query::Group { key: vec![Value::Utf8("West".into())], measures: vec![] };
        let size = query::group_page::checked_group_bytes(&group).unwrap();
        boundary(&A::Groups(vec![group]), size);
    }

    #[test]
    fn left_and_right_probes_share_one_ceiling_even_for_empty_lists() {
        let page: RankedPage<AdapterRow, ()> = RankedPage {
            rows: Vec::new(), resume: None, footprint: footprint(()), meta: None,
        };
        let bytes = query::checked_footprint_bytes(&page.footprint).unwrap();
        let mut charge = AnswerCharge::new(Some(3 * bytes));
        for remaining in [2, 1, 0] {
            charge.ranked_page(&page);
            assert!(charge.fits());
            assert_eq!(charge.remaining(), Some(remaining * bytes));
        }
        charge.ranked_page(&page);
        assert!(!charge.fits());
        assert_eq!(charge.remaining(), Some(0));
        assert_eq!(AnswerCharge::new(None).remaining(), None);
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
