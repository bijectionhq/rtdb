//! Wire representation of one acknowledged edit to a keyed publication.

use prost::Message as _;
use rtdb_format::{cow_page::RootRef, log_record::shard::ShardId};
use rtdb_value::{coord::LogId, hash::Digest};

use crate::family::proto::{PublicationEdit, PublicationPartRef, publication_edit};

use super::{PartKey, PartError};

/// Scope of one publication and of the receipt its successful decision will write.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PublicationId {
    pub database: LogId,
    pub principal: Digest,
    pub key: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Change {
    Stage { address: PartKey, expected: Option<Digest>, bytes: Vec<u8> },
    Abandon,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Edit {
    pub publication: PublicationId,
    pub predecessor_manifest: Digest,
    pub change: Change,
}

impl Edit {
    pub fn encode(&self) -> Vec<u8> {
        let change = match &self.change {
            Change::Stage { address, expected, bytes } => publication_edit::Change::Stage(publication_edit::Stage {
                participant: Some(address.participant.0),
                name: Some(address.name.clone()),
                expected_part: expected.map(|digest| digest.to_vec()),
                part: Some(bytes.clone()),
            }),
            Change::Abandon => publication_edit::Change::Abandon(crate::family::proto::Empty {}),
        };
        PublicationEdit {
            database: Some(self.publication.database.bytes().to_vec()),
            principal: Some(self.publication.principal.to_vec()),
            key: Some(self.publication.key.clone()),
            predecessor_manifest: Some(self.predecessor_manifest.to_vec()),
            change: Some(change),
        }.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PartError> {
        let invalid = PartError::InvalidEncoding;
        let wire = PublicationEdit::decode(bytes).map_err(|_| invalid)?;
        let edit = Self {
            publication: PublicationId {
                database: LogId::from_bytes(digest(wire.database)?),
                principal: digest(wire.principal)?,
                key: wire.key.filter(|key| (16..=64).contains(&key.len())).ok_or(invalid)?,
            },
            predecessor_manifest: digest(wire.predecessor_manifest)?,
            change: match wire.change.ok_or(invalid)? {
                publication_edit::Change::Stage(stage) => Change::Stage {
                    address: PartKey {
                        participant: ShardId(stage.participant.ok_or(invalid)?),
                        name: stage.name.filter(|name| !name.is_empty() && name.len() <= rtdb_typed::model::MAX_KEY_BYTES)
                            .ok_or(invalid)?,
                    },
                    expected: stage.expected_part.map(|value| digest(Some(value))).transpose()?,
                    bytes: stage.part.ok_or(invalid)?,
                },
                publication_edit::Change::Abandon(_) => Change::Abandon,
            },
        };
        if edit.encode() != bytes { return Err(invalid); }
        Ok(edit)
    }
}

fn digest(bytes: Option<Vec<u8>>) -> Result<Digest, PartError> {
    bytes.and_then(|bytes| bytes.try_into().ok()).ok_or(PartError::InvalidEncoding)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PartRef {
    pub root: RootRef,
    pub digest: Digest,
    pub body_bytes: u64,
}

impl PartRef {
    pub fn encode(&self) -> Vec<u8> {
        PublicationPartRef {
            root: Some(self.root.encode()),
            digest: Some(self.digest.to_vec()),
            body_bytes: Some(self.body_bytes),
        }.encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PartError> {
        let invalid = PartError::InvalidEncoding;
        let wire = PublicationPartRef::decode(bytes).map_err(|_| invalid)?;
        let part = Self {
            root: RootRef::decode(&wire.root.ok_or(invalid)?).map_err(|_| invalid)?,
            digest: digest(wire.digest)?,
            body_bytes: wire.body_bytes.ok_or(invalid)?,
        };
        if part.encode() != bytes { return Err(invalid); }
        Ok(part)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stage() -> Edit {
        Edit {
            publication: PublicationId { database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16] },
            predecessor_manifest: [4; 32],
            change: Change::Stage {
                address: PartKey { participant: ShardId::HOME, name: vec![5] },
                expected: Some([6; 32]),
                bytes: Vec::new(),
            },
        }
    }

    #[test]
    fn publication_edits_round_trip_with_an_explicit_home_and_empty_part() {
        let stage = stage();
        let abandon = Edit { change: Change::Abandon, ..stage.clone() };
        for edit in [stage, abandon] {
            assert_eq!(Edit::decode(&edit.encode()), Ok(edit));
        }
    }

    #[test]
    fn a_publication_edit_cannot_omit_or_duplicate_its_manifest() {
        let valid = stage().encode();
        let mut wire = PublicationEdit::decode(valid.as_slice()).unwrap();
        wire.predecessor_manifest = None;
        assert_eq!(Edit::decode(&wire.encode_to_vec()), Err(PartError::InvalidEncoding));
        let duplicated = [valid.as_slice(), valid.as_slice()].concat();
        assert_eq!(Edit::decode(&duplicated), Err(PartError::InvalidEncoding));
    }
}
