//! Passive state for a writer's open staged publication. Storage and ordering drive this state.

use std::collections::BTreeMap;

use rtdb_typed::submit::HistoryWindow;
use rtdb_tx::{publication::{self, Part, PartError, PartKey}, transact::GuardedWrite};
use rtdb_value::{coord::LogId, hash::Digest, labels::DecisionVisibility};
use sha2::{Digest as _, Sha256};

/// Scope of one publication and of the receipt its successful decision will write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationId {
    pub database: LogId,
    pub principal: Digest,
    pub key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationError {
    InvalidKey,
    PartMoved,
    ManifestMoved,
    Empty,
    StagingExhausted,
    InvalidPart(PartError),
}

#[derive(Debug)]
struct HeldPart {
    body: Part,
    digest: Digest,
    bytes: u64,
}

/// A compare-and-replace of one keyed part under one manifest, to be folded once durable.
#[derive(Debug)]
pub struct PartReplacement {
    publication: PublicationId,
    predecessor: Digest,
    address: PartKey,
    expected: Option<Digest>,
    part: HeldPart,
    encoded: Vec<u8>,
}

impl PartReplacement {
    pub fn publication(&self) -> &PublicationId { &self.publication }
    pub fn predecessor(&self) -> Digest { self.predecessor }
    pub fn address(&self) -> &PartKey { &self.address }
    pub fn expected(&self) -> Option<Digest> { self.expected }
    pub fn bytes(&self) -> &[u8] { &self.encoded }
    pub fn digest(&self) -> Digest { self.part.digest }
}

#[derive(Debug)]
pub enum StageDecision {
    AlreadyDurable(Digest),
    Write(PartReplacement),
}

/// The fold of durable Stage records for one still-open publication.
#[derive(Debug)]
pub struct StagedPublication {
    id: PublicationId,
    parts: BTreeMap<PartKey, HeldPart>,
    charged_bytes: u64,
}

impl StagedPublication {
    pub fn new(id: PublicationId) -> Result<Self, PublicationError> {
        if !(16..=64).contains(&id.key.len()) { return Err(PublicationError::InvalidKey); }
        Ok(Self { id, parts: BTreeMap::new(), charged_bytes: 0 })
    }

    pub fn charged_bytes(&self) -> u64 { self.charged_bytes }

    pub fn manifest(&self) -> Digest {
        publication::manifest_digest(self.parts.iter().map(|(address, part)| (address, &part.digest)))
    }

    /// The caller reserves the available bytes from its staging stock before writing the proposal.
    pub fn stage(&self, address: PartKey, expected: Option<Digest>, body: Part, available: u64)
        -> Result<StageDecision, PublicationError>
    {
        if address.name.is_empty() || address.name.len() > rtdb_typed::model::MAX_KEY_BYTES {
            return Err(PublicationError::InvalidKey);
        }
        let encoded = body.encode();
        let digest = Sha256::new_with_prefix(b"rtdb.tx/staged-publication/part\0").chain_update(&encoded).finalize().into();
        let previous = self.parts.get(&address);
        if previous.is_some_and(|part| part.digest == digest) {
            return Ok(StageDecision::AlreadyDurable(digest));
        }
        if previous.map(|part| part.digest) != expected { return Err(PublicationError::PartMoved); }
        let bytes = (encoded.len() as u64).checked_add(address.name.len() as u64)
            .ok_or(PublicationError::StagingExhausted)?;
        let prior = previous.map_or(0, |part| part.bytes);
        if bytes.saturating_sub(prior) > available
            || (self.charged_bytes - prior).checked_add(bytes).is_none()
        {
            return Err(PublicationError::StagingExhausted);
        }
        Ok(StageDecision::Write(PartReplacement {
            publication: self.id.clone(), predecessor: self.manifest(), address, expected,
            part: HeldPart { body, digest, bytes }, encoded,
        }))
    }

    /// Recover the already admitted charge from the durable payload.
    pub fn recover_stage(&self, address: PartKey, expected: Option<Digest>, bytes: &[u8])
        -> Result<StageDecision, PublicationError>
    {
        let part = Part::decode(bytes).map_err(PublicationError::InvalidPart)?;
        self.stage(address, expected, part, u64::MAX)
    }

    /// Apply the acknowledged replacement. Failed proposals leave the fold untouched.
    pub fn apply_durable(&mut self, replacement: PartReplacement) -> Result<(), PublicationError> {
        let PartReplacement { publication, predecessor, address, part, .. } = replacement;
        if publication != self.id || predecessor != self.manifest() { return Err(PublicationError::ManifestMoved); }
        let prior = self.parts.get(&address).map_or(0, |part| part.bytes);
        self.charged_bytes = (self.charged_bytes - prior).checked_add(part.bytes).ok_or(PublicationError::StagingExhausted)?;
        self.parts.insert(address, part);
        Ok(())
    }

    /// Construct the one decision that Publish orders. A refusal leaves the publication open.
    pub fn prepare_publish(
        &self, manifest: Digest, tail: Option<&Part>, within: Option<HistoryWindow>, visibility: DecisionVisibility,
    ) -> Result<GuardedWrite, PublicationError> {
        if self.parts.is_empty() { return Err(PublicationError::Empty); }
        if self.manifest() != manifest { return Err(PublicationError::ManifestMoved); }
        let parts = self.parts.values().map(|part| &part.body).chain(tail);
        let submit = publication::join(self.id.database, self.id.key.clone(), within, parts)
            .map_err(PublicationError::InvalidPart)?;
        Ok(GuardedWrite::adapter_admitted(self.id.principal, submit, visibility))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_typed::submit::Mutation;
    use rtdb_typed::model::TableName;

    use super::*;

    fn publication() -> StagedPublication {
        StagedPublication::new(PublicationId {
            database: LogId::from_bytes([1; 32]), principal: [2; 32], key: vec![3; 16],
        }).unwrap()
    }

    fn address(participant: ShardId, name: u8) -> PartKey { PartKey { participant, name: vec![name] } }

    fn body(id: u8) -> Part {
        Part::new(Vec::new(), vec![Mutation::Delete {
            table: TableName::new("app", "rows").unwrap(), place: vec![1], id: vec![id],
        }], None).unwrap()
    }

    fn replacement(decision: StageDecision) -> PartReplacement {
        let StageDecision::Write(write) = decision else { panic!("replacement") };
        write
    }

    #[test]
    fn a_staged_part_charges_after_acknowledgement_and_its_retry_does_not_spend_twice() {
        let mut staging = publication();
        let key = address(ShardId::HOME, 5);
        let write = replacement(staging.stage(key.clone(), None, body(5), 512).unwrap());
        let mut recovered = publication();
        let replay = replacement(recovered.recover_stage(key.clone(), None, write.bytes()).unwrap());
        let digest = write.digest();
        let bytes = write.bytes().len() as u64 + 1;
        assert_eq!(staging.charged_bytes(), 0);
        staging.apply_durable(write).unwrap();
        recovered.apply_durable(replay).unwrap();
        assert_eq!(staging.charged_bytes(), bytes);
        assert_eq!(staging.manifest(), recovered.manifest());
        assert!(matches!(staging.stage(key.clone(), None, body(5), 0).unwrap(),
            StageDecision::AlreadyDurable(held) if held == digest));
        assert!(matches!(staging.stage(key.clone(), None, body(6), 512), Err(PublicationError::PartMoved)));
        assert!(matches!(staging.stage(address(ShardId::HOME, 9), None, body(6), 0), Err(PublicationError::StagingExhausted)));
        let previous = staging.manifest();
        let changed = replacement(staging.stage(key, Some(digest), body(6), 0).unwrap());
        staging.apply_durable(changed).unwrap();
        assert_eq!(staging.charged_bytes(), bytes);
        assert!(matches!(staging.prepare_publish(previous, None, None, DecisionVisibility::unrestricted()),
            Err(PublicationError::ManifestMoved)));
    }

    #[test]
    fn a_publish_is_one_decision_with_every_part_in_manifest_order() {
        let mut staging = publication();
        for (participant, name, id) in [(ShardId(1), 1, 3), (ShardId::HOME, 2, 2), (ShardId::HOME, 1, 1)] {
            let write = replacement(staging.stage(address(participant, name), None, body(id), 512).unwrap());
            staging.apply_durable(write).unwrap();
        }
        let terminal = body(4);
        let write = staging.prepare_publish(staging.manifest(), Some(&terminal), None, DecisionVisibility::unrestricted()).unwrap();
        let (principal, submit) = write.adapter_submit().unwrap();
        assert_eq!(*principal, [2; 32]);
        let ids = submit.ops.iter().map(|op| match op {
            Mutation::Delete { id, .. } => id[0],
            other => panic!("unexpected mutation {other:?}"),
        }).collect::<Vec<_>>();
        assert_eq!(ids, [1, 2, 3, 4]);
    }
}
