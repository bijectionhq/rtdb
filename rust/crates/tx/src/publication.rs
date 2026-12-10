//! Assemble the authenticated participant parts of one staged publication into one typed decision.

use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::submit::{Alternative, AssertionGroup, BoundedAdd, BoundedAddGroup, Condition, Guard, HistoryWindow, Mutation, Submit};
use rtdb_value::{coord::LogId, hash::Digest};
use sha2::{Digest as _, Sha256};

mod edit;
pub use edit::{Change, Edit, PublicationId};

/// One participant may contribute many named parts. A database by itself uses the home participant.
///
/// R57-L3/R37: SHARD-v2 R57 §8.1 keys staged parts by cell, so a handoff moves them with their cells and a Publish spanning
/// several owners is the many-owner Xact. A part here is named by its participant shard and carries no cell, so the participant is
/// the part's only owner; a part keyed by cell is a change of this key's persisted form and of `Directory::prepare_publish`, which the
/// wr-stage lane owns, and it is not made here.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PartKey {
    pub participant: ShardId,
    pub name: Vec<u8>,
}

/// An immutable part of one decision. Its contents carry neither a receipt key nor a time window.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Part {
    pub(crate) guards: Vec<Guard>,
    pub(crate) primary: Vec<Mutation>,
    pub(crate) alternative: Option<Alternative>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartError {
    WriterControl,
    InvalidEncoding,
    MixedConditions,
    DuplicateAddCell,
}

impl Part {
    pub fn new(guards: Vec<Guard>, primary: Vec<Mutation>, alternative: Option<Alternative>) -> Result<Self, PartError> {
        let mutations = primary.iter().chain(alternative.iter().flat_map(|arm| &arm.on_false));
        if mutations.into_iter().any(|op| matches!(op, Mutation::SweepExpired(_))) {
            return Err(PartError::WriterControl);
        }
        Ok(Self { guards, primary, alternative })
    }

    pub fn guards(&self) -> impl Iterator<Item = &Guard> {
        let condition = match self.alternative.as_ref().map(|arm| &arm.condition) {
            Some(Condition::Guards(group)) => group.guards(),
            Some(Condition::Adds(_)) | None => &[],
        };
        self.guards.iter().chain(condition)
    }

    /// The canonical typed payload for durable part storage. Its enclosing stage record binds the publication and name.
    pub fn encode(&self) -> Vec<u8> {
        use prost::Message as _;
        crate::family::typed::publication_part(self).encode_to_vec()
    }

    /// Open a durable part's exact canonical bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, PartError> {
        use prost::Message as _;
        let encoded = crate::family::proto::PublicationPart::decode(bytes).map_err(|_| PartError::InvalidEncoding)?;
        let part = crate::family::typed::publication_part_of(encoded)?;
        if part.encode() != bytes { return Err(PartError::InvalidEncoding); }
        Ok(part)
    }
}

pub fn part_digest(bytes: &[u8]) -> Digest {
    Sha256::new_with_prefix(b"rtdb.tx/staged-publication/part\0").chain_update(bytes).finalize().into()
}

/// Commitment to the exact keyed parts of a publication. The input is in ascending participant/name order.
pub fn manifest_digest<'a>(parts: impl IntoIterator<Item = (&'a PartKey, &'a Digest)>) -> Digest {
    let mut digest = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/manifest\0");
    for (key, part) in parts {
        digest.update(key.participant.0.to_be_bytes());
        digest.update((key.name.len() as u64).to_be_bytes());
        digest.update(&key.name);
        digest.update(part);
    }
    digest.finalize().into()
}

/// One key per principal and publication within the database's receipt ledger.
pub fn receipt_key(principal: &Digest, key: &[u8]) -> Vec<u8> {
    Sha256::new_with_prefix(b"rtdb.data.v1/publish\0")
        .chain_update(principal)
        .chain_update(key)
        .finalize().to_vec()
}

/// What a Publish retry can prove after the acknowledged staging release.
pub fn publish_intent(manifest: Digest, tail: Option<&Part>, within: Option<HistoryWindow>) -> Digest {
    use prost::Message as _;

    let mut digest = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/intent\0");
    digest.update(manifest);
    digest.update([u8::from(tail.is_some())]);
    if let Some(tail) = tail {
        digest.update(part_digest(&tail.encode()));
    }
    if let Some(window) = within {
        digest.update(crate::family::typed::history_window(window).encode_to_vec());
    }
    digest.finalize().into()
}

#[derive(Default)]
enum ConditionParts {
    #[default]
    None,
    Guards(Vec<Guard>),
    Adds(Vec<BoundedAdd>),
}

impl ConditionParts {
    fn append(&mut self, condition: &Condition) -> Result<(), PartError> {
        match (self, condition) {
            (slot @ Self::None, Condition::Guards(group)) => *slot = Self::Guards(group.guards().to_vec()),
            (slot @ Self::None, Condition::Adds(group)) => *slot = Self::Adds(group.adds().to_vec()),
            (Self::Guards(guards), Condition::Guards(group)) => guards.extend_from_slice(group.guards()),
            (Self::Adds(adds), Condition::Adds(group)) => adds.extend_from_slice(group.adds()),
            (Self::Guards(_), Condition::Adds(_)) | (Self::Adds(_), Condition::Guards(_)) =>
                return Err(PartError::MixedConditions),
        }
        Ok(())
    }

    fn finish(self, on_false: Vec<Mutation>) -> Result<Option<Alternative>, PartError> {
        let condition = match self {
            Self::None => return Ok(None),
            Self::Guards(guards) => Condition::Guards(AssertionGroup::new(guards).ok_or(PartError::InvalidEncoding)?),
            Self::Adds(adds) => Condition::Adds(BoundedAddGroup::new(adds).ok_or(PartError::DuplicateAddCell)?),
        };
        Ok(Some(Alternative { condition, on_false }))
    }
}

/// A regular typed decision over every part, in manifest order, followed by Publish's own small part.
/// The caller judges this one submission, so all rows share the time, overlay, unit closure and branch.
pub fn join<'a>(
    database: LogId, retry_key: Vec<u8>, within: Option<HistoryWindow>, parts: impl IntoIterator<Item = &'a Part>,
) -> Result<Submit, PartError> {
    let mut guards = Vec::new();
    let mut ops = Vec::new();
    let mut condition = ConditionParts::default();
    let mut on_false = Vec::new();
    for part in parts {
        guards.extend_from_slice(&part.guards);
        ops.extend_from_slice(&part.primary);
        if let Some(alternative) = &part.alternative {
            condition.append(&alternative.condition)?;
            on_false.extend_from_slice(&alternative.on_false);
        }
    }
    Ok(Submit {
        database_id: database.bytes(), retry_key, guards, ops, alternative: condition.finish(on_false)?, within,
    })
}
