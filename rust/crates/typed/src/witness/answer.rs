use bincode::Options;
use rtdb_value::{
    coord::TimedCut, error::Result, hash::Digest, labels::ReaderScope,
    read_token::{AnswerReadToken, TokenPayload}, timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{WitnessEvidence, WitnessSelection, witness_encoding};
use crate::{
    filter::Keyset,
    model::{Row, TableDef},
    query::{AggregateFragment, Answer, Query, Shape},
    read::{TypedAnswer, row_answer},
};

/// Authenticated recipe and digest of a complete logical answer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedAnswer {
    witness: WitnessEvidence,
    query: Query,
    digest: Digest,
}

#[derive(Serialize)]
enum AnswerValue<'a> {
    Rows { rows: Vec<Row>, resume: &'a Option<Keyset> },
    Count(u64),
}

impl RecordedAnswer {
    const ENCODING: &'static [u8] = b"rtdb.answer\x01";

    pub fn capture(cut: TimedCut, incarnation: u64, scope: &ReaderScope, query: &Query, answer: &TypedAnswer) -> Result<Option<Self>> {
        if !query.staged.is_empty() || query.section_after.is_some() || query.predicate.every_place()
            || !matches!(query.shape, Shape::Rows { .. } | Shape::Count)
        {
            return Ok(None);
        }
        let Some(footprint) = answer.read_footprint().and_then(|footprint| footprint.derived.clone()) else { return Ok(None) };
        let Some(digest) = digest(&answer.answer)? else { return Ok(None) };
        let witness = WitnessEvidence::new(cut, incarnation, scope, WitnessSelection::from(&query.predicate), footprint, cut.system_time);
        Ok(Some(Self { witness, query: query.clone(), digest }))
    }

    pub fn witness(&self) -> &WitnessEvidence { &self.witness }

    pub fn query(&self) -> &Query { &self.query }

    pub fn agrees<'a>(&self, def: &TableDef, rows: impl Iterator<Item = &'a Row>) -> Result<bool> {
        let answer = row_answer(&self.query, def, rows.map(|row| (row, &())));
        Ok(digest(&answer)? == Some(self.digest))
    }

    pub fn encode(&self) -> Result<Option<Vec<u8>>> {
        if let Some(bytes) = self.try_encode()? { return Ok(Some(bytes)); }
        let mut covered = self.clone();
        while covered.witness.footprint.merge_neighbours() {
            if let Some(bytes) = covered.try_encode()? { return Ok(Some(bytes)); }
        }
        if covered.witness.footprint.cover_places() { return covered.try_encode(); }
        Ok(None)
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
        witness_encoding().with_limit(AnswerReadToken::MAX_BYTES as u64)
            .deserialize(body).map_err(|_| AnswerReadToken::invalid())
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
        _ => return Ok(None),
    };
    let bytes = witness_encoding().serialize(&value).map_err(|_| AnswerReadToken::invalid())?;
    Ok(Some(Sha256::new_with_prefix(b"rtdb.typed.answer/v1\0").chain_update(bytes).finalize().into()))
}
