//! The anchor's sample publication of a shared place's text statistics, as a durable record (SHARD-v2 R57 §3.1).
//!
//! The owner of `Cell::anchor` is the only publisher of a place several shards own: it sums every owner's exact partial
//! at one pinned complete cut and advances the place's published history with the unchanged band. That publication is a
//! control entry of its own stream, [`TextSamplePublished`]: the cut, the sum and the digest of the history it publishes. A
//! replay of the stream, a follower and a failover fold the record through the same [`PlaceEpochs::publish_sum`] and refuse
//! a fold that does not reproduce the recorded history, so every head that holds the anchor's stream holds the same
//! history, and an owner that takes the anchor cell later continues from it.

use std::collections::BTreeMap;

use bincode::Options;
use prost::Message;
use rtdb_index::section::SectionKey;
use rtdb_text_epochs::epochs::{PartitionDelta, PlaceEpochs, PublishedCorrection, TextLabel};
use serde::{Deserialize, Serialize};
use rtdb_storage_encoding::{coord::{Cut, TimedCut, Version}, schema::{Schema, SchemaId}};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use crate::{proto, schemas::{TEXT_SAMPLE_PUBLISHED_ID, TEXT_SAMPLE_PUBLISHED_NAME}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_sample_step;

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
        let before = text_sample_step::birth_position(self.sample.basis.position()).ok_or_else(invalid)?;
        let base = TimedCut { basis: Cut::new(self.sample.basis.database_id(), before), system_time: self.sample.system_time };
        PlaceEpochs::born_history(base, visibility)
    }

    /// `history` advanced by this sample, refused unless it is the history the record published.
    pub fn publish(&self, history: &PlaceEpochs) -> Result<PlaceEpochs> {
        let next = self.advance(history)?;
        if !text_sample_step::same_history(&published_digest(&next)?, &self.published) {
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

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TextSamplePublished {
            key: codec().serialize(&self.key).map_err(|_| invalid())?,
            place: Some(self.place.clone()),
            database: Some(self.sample.basis.database_id().to_vec()),
            version: Some(self.sample.basis.position()),
            clock: Some(self.sample.system_time.0),
            floor: Some(self.floor.0),
            sum: codec().serialize(&self.sum).map_err(|_| invalid())?,
            published: self.published.to_vec(),
            corrections: Some(encode_corrections(&self.corrections)?),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_frame(proto::TextSamplePublished::decode(bytes).map_err(|_| invalid())?)
    }
}

impl TextSamplePublished {
    fn decode_frame(frame: proto::TextSamplePublished) -> Result<Self> {
        let database = frame.database.as_deref().and_then(text_sample_step::database_id).ok_or_else(invalid)?;
        let (version, clock, floor) = text_sample_step::stated_cut(frame.version, frame.clock, frame.floor).ok_or_else(invalid)?;
        Ok(Self {
            key: decode_field(&frame.key)?,
            place: frame.place.ok_or_else(invalid)?,
            sample: TimedCut { basis: Cut::new(database, version), system_time: Timestamp(clock) },
            floor: Version(floor),
            sum: decode_field(&frame.sum)?,
            corrections: decode_corrections(&frame.corrections.ok_or_else(invalid)?)?,
            published: text_sample_step::history_digest(&frame.published).ok_or_else(invalid)?,
        })
    }
}

/// Empty bytes say that there is none.
fn encode_corrections(corrections: &[HistoryCorrection]) -> Result<Vec<u8>> {
    if !text_sample_step::has_corrections(corrections.len()) { return Ok(Vec::new()); }
    codec().serialize(corrections).map_err(|_| invalid())
}

/// Ordered and distinct, so a record has one encoding and a replay settles the same pairs in the same order.
fn decode_corrections(stated: &[u8]) -> Result<Vec<HistoryCorrection>> {
    if !text_sample_step::has_corrections(stated.len()) { return Ok(Vec::new()); }
    let corrections: Vec<HistoryCorrection> = decode_field(stated)?;
    let ordered = corrections.is_sorted_by(|left, right| {
        text_sample_step::precedes((left.decision, left.owner), (right.decision, right.owner))
    });
    if ordered { Ok(corrections) } else { Err(invalid()) }
}

fn decode_field<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    codec().with_limit(text_sample_step::field_limit(bytes.len())).deserialize(bytes).map_err(|_| invalid())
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
    use rtdb_storage_encoding::schema::Framed;
    use rtdb_storage_encoding::id::TableRef;

    #[test]
    fn a_text_sample_round_trips_with_and_without_corrections() {
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [2; 32], generation: 1 };
        let mut sample = TextSamplePublished {
            key, place: b"one".to_vec(),
            sample: TimedCut { basis: Cut::new([1; 16], 12), system_time: Timestamp(120) },
            floor: Version(2), sum: BTreeMap::new(), corrections: Vec::new(), published: [3; 32],
        };
        let frame = Framed::encode(&sample).unwrap();
        let without_corrections = proto::TextSamplePublished {
            key: codec().serialize(&sample.key).unwrap(), place: Some(b"one".to_vec()), database: Some(vec![1; 16]),
            version: Some(12), clock: Some(120), floor: Some(2), sum: codec().serialize(&sample.sum).unwrap(),
            published: vec![3; 32], corrections: Some(Vec::new()),
        };
        assert_eq!(frame.bytes(), without_corrections.encode_to_vec().as_slice());
        assert_eq!(frame.decode::<TextSamplePublished>().unwrap(), sample);

        sample.corrections.push(HistoryCorrection { decision: 11, owner: 5, correction: BTreeMap::new() });
        assert_eq!(Framed::encode(&sample).unwrap().decode::<TextSamplePublished>().unwrap(), sample);
    }
}
