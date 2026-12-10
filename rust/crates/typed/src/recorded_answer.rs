use crate::summary_witness::SummaryWitness;
use std::borrow::Cow;

use bincode::Options;
use rtdb_value::{
    coord::TimedCut, error::Result, hash::Digest, labels::{ReaderScope, RowAccess},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use rtdb_index::{
    read_token::{AnswerReadToken, TokenPayload},
    witness::{DerivedFootprint, WitnessEvidence, witness_encoding},
};
use crate::filter::WitnessSelection;
use crate::{
    filter::Keyset,
    model::{Row, TableDef},
    query::{AggregateFragment, Answer, Group, GroupFragment, Query, Shape},
    read::{TypedAnswer, admitted_staged_rows, row_answer_with_staged},
};

/// Authenticated recipe and digest of a complete logical answer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedAnswer {
    witness: WitnessEvidence<WitnessSelection, SummaryWitness>,
    query: Query,
    digest: Digest,
}

#[derive(Serialize)]
enum AnswerValue<'a> {
    Rows { rows: Vec<Row>, resume: &'a Option<Keyset> },
    Count(u64),
    Groups(Cow<'a, [Group]>),
}

impl RecordedAnswer {
    const ENCODING: &'static [u8] = b"rtdb.answer\x01";

    pub fn can_record(query: &Query) -> bool {
        query.section_after.is_none() && !query.predicate.every_place()
            && matches!(query.shape, Shape::Rows { .. } | Shape::Count | Shape::Aggregate { .. })
    }

    fn admits_dependency(query: &Query, footprint: &DerivedFootprint<SummaryWitness>) -> bool {
        Self::can_record(query) && match (query.predicate.membership(), footprint.membership()) {
            (None, None) => true,
            (Some(membership), Some(dependency)) => dependency.section.table == membership.table.table_ref()
                && dependency.place == membership.place
                && query.predicate.families.len() == 1
                && query.predicate.families.contains(&dependency.family)
                && crate::seek::ordered_prefix(&membership.place, &membership.group).as_ref() == Some(&dependency.range),
            _ => false,
        }
    }

    pub fn capture(cut: TimedCut, incarnation: u64, scope: &ReaderScope, query: &Query, answer: &TypedAnswer) -> Result<Option<Self>> {
        if !Self::can_record(query) { return Ok(None); }
        let footprint = answer.read_footprint().and_then(|footprint| footprint.derived.clone())
            .unwrap_or_else(DerivedFootprint::place_selection);
        if !Self::admits_dependency(query, &footprint) { return Ok(None); }
        let Some(digest) = digest(&answer.answer)? else { return Ok(None) };
        let witness = WitnessEvidence::new(cut, incarnation, scope, WitnessSelection::from(&query.predicate), footprint, cut.system_time);
        Ok(Some(Self { witness, query: query.clone(), digest }))
    }

    pub fn witness(&self) -> &WitnessEvidence<WitnessSelection, SummaryWitness> { &self.witness }

    pub fn query(&self) -> &Query { &self.query }

    pub fn staged_expired_at(&self, time: Timestamp, access: RowAccess<'_>, visibility: Option<&str>) -> bool {
        admitted_staged_rows(&self.query, self.witness.cut().system_time, access, visibility)
            .any(|row| self.query.predicate.matches(row) && !row.live_at(time.0))
    }

    pub fn agrees<'a>(
        &'a self, def: &TableDef, rows: impl Iterator<Item = &'a Row>, time: Timestamp,
        access: RowAccess<'a>, visibility: Option<&'a str>,
    ) -> Result<bool> {
        let rows = rows.filter(|row| row.live_at(time.0) && access.admits(visibility.and_then(|column| row.visibility_label(column))));
        let additions = admitted_staged_rows(&self.query, time, access, visibility);
        let answer = row_answer_with_staged(&self.query, def, rows.map(|row| (row, &())), additions, &());
        Ok(digest(&answer)? == Some(self.digest))
    }

    pub fn encode(&self) -> Result<Option<Vec<u8>>> {
        if let Some(bytes) = self.try_encode()? { return Ok(Some(bytes)); }
        let mut covered = self.clone();
        while covered.witness.footprint_mut().merge_neighbours() {
            if let Some(bytes) = covered.try_encode()? { return Ok(Some(bytes)); }
        }
        if covered.witness.footprint_mut().cover_places()
            && let Some(bytes) = covered.try_encode()?
        {
            return Ok(Some(bytes));
        }
        if self.query.predicate.membership().is_some() { return Ok(None); }
        *covered.witness.footprint_mut() = DerivedFootprint::place_selection();
        covered.try_encode()
    }

    fn try_encode(&self) -> Result<Option<Vec<u8>>> {
        let size = witness_encoding().serialized_size(self).map_err(|_| AnswerReadToken::invalid())?;
        if size > (AnswerReadToken::MAX_BYTES - Self::ENCODING.len()) as u64 { return Ok(None); }
        let mut bytes = Self::ENCODING.to_vec();
        witness_encoding().serialize_into(&mut bytes, self).map_err(|_| AnswerReadToken::invalid())?;
        Ok(Some(bytes))
    }

    pub fn decode(authenticated: &[u8]) -> Result<Self> {
        let body = authenticated.strip_prefix(Self::ENCODING).ok_or_else(AnswerReadToken::invalid)?;
        let answer: Self = witness_encoding().with_limit(AnswerReadToken::MAX_BYTES as u64)
            .deserialize(body).map_err(|_| AnswerReadToken::invalid())?;
        if !Self::admits_dependency(&answer.query, answer.witness.footprint()) { return Err(AnswerReadToken::invalid()); }
        Ok(answer)
    }
}

fn digest<R>(answer: &Answer<(Row, R)>) -> Result<Option<Digest>> {
    let value = match answer {
        Answer::Rows { rows, resume } => AnswerValue::Rows {
            rows: rows.iter().map(|(row, _)| {
                let mut row = row.clone();
                row.columns.retain(|_, value| !value.is_null());
                row
            }).collect(),
            resume,
        },
        Answer::Count(count) | Answer::SectionAggregate {
            fragment: AggregateFragment::Count(count), resume: None,
        } => AnswerValue::Count(*count),
        Answer::Groups(groups) => AnswerValue::Groups(Cow::Borrowed(groups)),
        Answer::SectionAggregate { fragment: AggregateFragment::Groups(groups), resume: None } =>
            AnswerValue::Groups(Cow::Owned(groups.iter().cloned().map(GroupFragment::into_group).collect())),
        _ => return Ok(None),
    };
    let bytes = witness_encoding().serialize(&value).map_err(|_| AnswerReadToken::invalid())?;
    Ok(Some(Sha256::new_with_prefix(b"rtdb.typed.answer/v1\0").chain_update(bytes).finalize().into()))
}
