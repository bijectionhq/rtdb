//! The anchor's sample publication of a shared place's text statistics, as a durable record (SHARD-v2 R57 §3.1).
//!
//! The owner of `Place::anchor_cell` is the only publisher of a place several shards own: it sums every owner's exact partial
//! at one pinned complete cut and advances the place's published history with the unchanged band. That publication is a
//! control entry of its own stream, [`TextSamplePublished`]: the cut, the sum and the digest of the history it publishes. A
//! replay of the stream, a follower and a failover fold the record through the same [`PlaceEpochs::publish_sum`] and refuse
//! a fold that does not reproduce the recorded history, so every head that holds the anchor's stream holds the same
//! history, and an owner that takes the anchor cell later continues from it.

use std::collections::BTreeMap;

use bincode::Options;
use prost::Message;
use rtdb_index::{section::SectionKey, text::epochs::{PartitionDelta, PlaceEpochs, PublishedCorrection, TextLabel}};
use serde::{Deserialize, Serialize};
use rtdb_value::{
    coord::{Cut, TimedCut, Version},
    error::{Anomaly, Result},
    schema::{Ancestor, Schema, SchemaId},
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};

use crate::{proto, schemas::{TEXT_SAMPLE_PUBLISHED_ID, TEXT_SAMPLE_PUBLISHED_NAME, UNCORRECTED_TEXT_SAMPLE_PUBLISHED_ID}};

/// One owner's signed historical correction of a split place's published samples, as the anchor applies it (SHARD-v2 R57 §3.1,
/// R51): the version of the erase that made it, the owner shard that authored it, and its subtractions by label, a negative
/// count a give-back. The anchor applies one once per (decision, owner), and the sample that applied it records it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryCorrection {
    pub decision: u64,
    pub owner: u32,
    pub correction: PublishedCorrection,
}

/// One sample the anchor of a shared place published (SHARD-v2 R57 §3.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextSamplePublished {
    pub key: SectionKey,
    pub place: Vec<u8>,
    /// The pinned cut the owners' partials were summed at.
    pub sample: TimedCut,
    pub floor: Version,
    /// Every owner's exact partial at `sample`, summed by label.
    pub sum: BTreeMap<TextLabel, PartitionDelta>,
    /// The owners' signed historical corrections this publication applied to the published samples before it set the sum,
    /// ordered by (decision, owner): each once, never again by a later sample (the settle-once ledger of the history).
    pub corrections: Vec<HistoryCorrection>,
    /// The digest of the history the publication gives ([`published_digest`]).
    pub published: [u8; 32],
}

impl TextSamplePublished {
    /// `history` advanced by this sample: the owners' corrections of the samples below their decisions, then the sum set at the
    /// sample's cut. The record's digest is not consulted.
    pub(super) fn advance(&self, history: &PlaceEpochs) -> Result<PlaceEpochs> {
        let mut corrected = history.clone();
        for correction in &self.corrections {
            corrected = corrected.correct_published(Version(correction.decision), &correction.correction)?;
        }
        corrected.publish_sum(self.sample, self.floor, self.sum.clone())
    }

    /// The history of a place born split, which no head holds until its first sample (SHARD-v2 R57 §3.1): empty, at the cut just
    /// below this sample, under the table's visibility. The sample advances it as it does every later one, and a fold of the record
    /// derives the same empty history from the record alone.
    pub(super) fn born(&self, visibility: Option<&str>) -> Result<PlaceEpochs> {
        let before = self.sample.basis.position().checked_sub(1).filter(|before| *before > 0).ok_or_else(invalid)?;
        let base = TimedCut { basis: Cut::new(self.sample.basis.database_id(), before), system_time: self.sample.system_time };
        PlaceEpochs::born_history(base, visibility)
    }

    /// `history` advanced by this sample, refused unless it is the history the record published.
    pub fn publish(&self, history: &PlaceEpochs) -> Result<PlaceEpochs> {
        let next = self.advance(history)?;
        if published_digest(&next)? != self.published {
            return Err(invalid());
        }
        Ok(next)
    }
}

/// The digest of a published history: what a fold of a sample record must reproduce.
pub fn published_digest(history: &PlaceEpochs) -> Result<[u8; 32]> {
    Ok(Sha256::digest(codec().serialize(history).map_err(|_| invalid())?).into())
}

impl Schema for TextSamplePublished {
    const NAME: &'static str = TEXT_SAMPLE_PUBLISHED_NAME;
    const ID: SchemaId = TEXT_SAMPLE_PUBLISHED_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor { id: UNCORRECTED_TEXT_SAMPLE_PUBLISHED_ID, decode_and_upgrade: Self::decode_uncorrected },
    ];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TextSamplePublished {
            key: codec().serialize(&self.key).map_err(|_| invalid())?,
            place: self.place.clone(),
            database: Some(self.sample.basis.database_id().to_vec()),
            version: Some(self.sample.basis.position()),
            clock: Some(self.sample.system_time.0),
            floor: Some(self.floor.0),
            sum: codec().serialize(&self.sum).map_err(|_| invalid())?,
            published: self.published.to_vec(),
            // Empty where no erase corrected the place's samples, so such a record is the bytes it always was.
            corrections: if self.corrections.is_empty() { Vec::new() } else {
                codec().serialize(&self.corrections).map_err(|_| invalid())?
            },
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_frame(proto::TextSamplePublished::decode(bytes).map_err(|_| invalid())?)
    }
}

impl TextSamplePublished {
    /// The layout before the signed corrections: a sample applied none.
    fn decode_uncorrected(bytes: &[u8]) -> Result<Self> {
        let frame = proto::TextSamplePublished::decode(bytes).map_err(|_| invalid())?;
        if !frame.corrections.is_empty() { return Err(invalid()); }
        Self::decode_frame(frame)
    }

    fn decode_frame(frame: proto::TextSamplePublished) -> Result<Self> {
        let database: [u8; 16] = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, frame.version.ok_or_else(invalid)?);
        let sample = TimedCut { basis, system_time: Timestamp(frame.clock.ok_or_else(invalid)?) };
        let decode = |bytes: &[u8]| codec().with_limit(bytes.len() as u64);
        let key = decode(&frame.key).deserialize(&frame.key).map_err(|_| invalid())?;
        let sum = decode(&frame.sum).deserialize(&frame.sum).map_err(|_| invalid())?;
        let published = frame.published.try_into().map_err(|_| invalid())?;
        let corrections: Vec<HistoryCorrection> = if frame.corrections.is_empty() { Vec::new() } else {
            let corrections: Vec<HistoryCorrection> = decode(&frame.corrections).deserialize(&frame.corrections).map_err(|_| invalid())?;
            // Ordered and distinct, so a record has one encoding and a replay settles the same pairs in the same order.
            if !corrections.windows(2).all(|pair| (pair[0].decision, pair[0].owner) < (pair[1].decision, pair[1].owner)) {
                return Err(invalid());
            }
            corrections
        };
        Ok(Self { key, place: frame.place, sample, floor: Version(frame.floor.ok_or_else(invalid)?), sum, corrections, published })
    }
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid text sample record")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{id::TableRef, schema::Framed};

    #[test]
    fn a_pre_correction_sample_round_trips_without_accepting_corrections() {
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [2; 32], generation: 1 };
        let mut sample = TextSamplePublished {
            key, place: b"one".to_vec(),
            sample: TimedCut { basis: Cut::new([1; 16], 12), system_time: Timestamp(120) },
            floor: Version(2), sum: BTreeMap::new(), corrections: Vec::new(), published: [3; 32],
        };
        let old_bytes = proto::TextSamplePublished {
            key: codec().serialize(&sample.key).unwrap(), place: b"one".to_vec(), database: Some(vec![1; 16]),
            version: Some(12), clock: Some(120), floor: Some(2), sum: codec().serialize(&sample.sum).unwrap(),
            published: vec![3; 32], corrections: Vec::new(),
        }.encode_to_vec();
        let retained = |bytes| Framed::from_parts(TextSamplePublished::NAME.into(), UNCORRECTED_TEXT_SAMPLE_PUBLISHED_ID, bytes);
        assert_ne!(TextSamplePublished::ID, UNCORRECTED_TEXT_SAMPLE_PUBLISHED_ID);
        assert_eq!(sample.encode().unwrap(), old_bytes);
        assert_eq!(retained(old_bytes).decode::<TextSamplePublished>().unwrap(), sample);

        sample.corrections.push(HistoryCorrection { decision: 11, owner: 5, correction: BTreeMap::new() });
        assert_eq!(Framed::encode(&sample).unwrap().into_untyped().decode::<TextSamplePublished>().unwrap(), sample);
        assert!(retained(sample.encode().unwrap()).decode::<TextSamplePublished>().is_err());
    }
}
