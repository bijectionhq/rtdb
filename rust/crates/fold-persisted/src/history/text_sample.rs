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
use rtdb_index::{section::SectionKey, text::epochs::{PartitionDelta, PlaceEpochs, TextLabel}};
use rtdb_value::{
    coord::{Cut, TimedCut, Version},
    error::{Anomaly, Result},
    schema::{Ancestor, Schema, SchemaId},
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};

use crate::{proto, schemas::{TEXT_SAMPLE_PUBLISHED_ID, TEXT_SAMPLE_PUBLISHED_NAME}};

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
    /// The digest of the history the publication gives ([`published_digest`]).
    pub published: [u8; 32],
}

impl TextSamplePublished {
    /// `history` advanced by this sample, refused unless it is the history the record published.
    pub fn publish(&self, history: &PlaceEpochs) -> Result<PlaceEpochs> {
        let next = history.publish_sum(self.sample, self.floor, self.sum.clone())?;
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
    const ANCESTORS: &'static [Ancestor<Self>] = &[];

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
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::TextSamplePublished::decode(bytes).map_err(|_| invalid())?;
        let database: [u8; 16] = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, frame.version.ok_or_else(invalid)?);
        let sample = TimedCut { basis, system_time: Timestamp(frame.clock.ok_or_else(invalid)?) };
        let decode = |bytes: &[u8]| codec().with_limit(bytes.len() as u64);
        let key = decode(&frame.key).deserialize(&frame.key).map_err(|_| invalid())?;
        let sum = decode(&frame.sum).deserialize(&frame.sum).map_err(|_| invalid())?;
        let published = frame.published.try_into().map_err(|_| invalid())?;
        Ok(Self { key, place: frame.place, sample, floor: Version(frame.floor.ok_or_else(invalid)?), sum, published })
    }
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid text sample record")
}
