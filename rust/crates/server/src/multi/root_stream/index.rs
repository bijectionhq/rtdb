//! Each append stores the new path to its binding. The other branch at each
//! fork points into an older record, so publishing the new root is atomic
//! with publishing the binding.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{
    Journal, Lsn, StreamId,
    text::{genesis_from_text, genesis_to_text, stream_from_text, stream_to_text},
};
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{BindingKey, Minting, StreamBinding, fault, journal_error, unavailable};

type Hash = [u8; 32];

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    at: u64,
    fork: u16,
    hash: Hash,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Fork {
    bit: u8,
    other: Cursor,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    key: BindingKey,
    stream: String,
    genesis: String,
    previous: Option<Hash>,
    forks: Vec<Fork>,
}

pub(super) struct Record {
    pub(super) at: Lsn,
    pub(super) binding: StreamBinding,
    pub(super) bytes: Bytes,
    hash: Hash,
    key_hash: Hash,
    previous: Option<Hash>,
    forks: Vec<Fork>,
}

impl Record {
    pub(super) fn decode(at: Lsn, bytes: Bytes) -> Result<Self> {
        let Wire { key, stream, genesis, previous, forks } =
            serde_json::from_slice(&bytes).map_err(|_| fault("Malformed root index record"))?;
        let (Some(stream), Some(genesis)) = (stream_from_text(&stream), genesis_from_text(&genesis)) else {
            return Err(fault("A root binding has a malformed stream or genesis"));
        };
        if genesis.stream_id() != stream {
            return Err(fault("A root binding names a stream that is not the ID of its genesis"));
        }
        if at.0 == 0
            || (at.0 == 1) != previous.is_none()
            || (at.0 == 1) != forks.is_empty()
            || !forks.windows(2).all(|pair| pair[0].bit < pair[1].bit)
            || forks.iter().any(|fork| fork.other.at == 0 || fork.other.at >= at.0)
        {
            return Err(invalid());
        }
        Ok(Self {
            at,
            hash: Sha256::digest(&bytes).into(),
            key_hash: key_hash(&key),
            binding: StreamBinding { key, stream, genesis },
            bytes,
            previous,
            forks,
        })
    }

    fn cursor(&self, fork: u16) -> Cursor {
        Cursor { at: self.at.0, fork, hash: self.hash }
    }

    async fn read(journal: &dyn Journal, root: StreamId, at: Lsn, hash: Option<Hash>) -> Result<Self> {
        let page = journal.read(root, at, 1, Duration::ZERO).await.map_err(journal_error)?;
        if page.floor != Lsn(1) {
            return Err(fault("The root stream did not retain its complete history"));
        }
        let mut records = page.records.into_iter();
        let (position, bytes) = records.next().ok_or_else(unavailable)?;
        if at != position || page.head < at || records.next().is_some() {
            return Err(invalid());
        }
        let record = Self::decode(at, bytes)?;
        if hash.is_some_and(|hash| hash != record.hash) {
            return Err(fault("A root index reference does not match its journal record"));
        }
        Ok(record)
    }
}

#[derive(Clone, Default)]
pub(super) struct Snapshot(Option<Arc<Record>>);

impl Snapshot {
    pub(super) fn head(&self) -> Lsn {
        self.0.as_ref().map_or(Lsn(0), |record| record.at)
    }

    pub(super) async fn refresh(&self, journal: &dyn Minting, root: StreamId) -> Result<Self> {
        let head = journal.head(root).await.map_err(journal_error)?;
        if head == self.head() {
            return Ok(self.clone());
        }
        if head < self.head() {
            return Err(fault("The root stream head moved backwards"));
        }
        let record = Record::read(journal, root, head, None).await?;
        journal.verify_root_record(root, head, record.hash).await.map_err(journal_error)?;
        if let Some(hash) = record.previous {
            let predecessor = Lsn(head.0 - 1);
            let previous = match &self.0 {
                Some(previous) if previous.at == predecessor => {
                    if previous.hash != hash {
                        return Err(invalid());
                    }
                    Arc::clone(previous)
                }
                _ => Arc::new(Record::read(journal, root, predecessor, Some(hash)).await?),
            };
            let path = Self(Some(previous)).search(journal, root, &record.binding.key).await?;
            if path.forks_for_insert(&record.binding.key)? != record.forks {
                return Err(invalid());
            }
        }
        Ok(Self(Some(Arc::new(record))))
    }

    pub(super) async fn search(&self, journal: &dyn Journal, root: StreamId, key: &BindingKey) -> Result<Search> {
        let Some(mut record) = self.0.clone() else { return Ok(Search::default()); };
        let hash = key_hash(key);
        let mut steps = Vec::new();
        let mut fork = 0;
        loop {
            let index = usize::from(fork);
            if index == record.forks.len() {
                return Ok(Search { steps, leaf: Some((record, fork)) });
            }
            let branch = record.forks.get(index).ok_or_else(invalid)?;
            if steps.last().is_some_and(|step: &Step| step.bit >= branch.bit) {
                return Err(invalid());
            }
            let through_record = bit(&record.key_hash, branch.bit) == bit(&hash, branch.bit);
            let (next, other) = if through_record {
                (record.cursor(fork + 1), branch.other.clone())
            } else {
                (branch.other.clone(), record.cursor(fork + 1))
            };
            steps.push(Step { at: record.cursor(fork), bit: branch.bit, other });
            if !through_record {
                let next_record = Record::read(journal, root, Lsn(next.at), Some(next.hash)).await?;
                if steps.iter().any(|step| bit(&next_record.key_hash, step.bit) != bit(&hash, step.bit)) {
                    return Err(invalid());
                }
                record = Arc::new(next_record);
            }
            fork = next.fork;
        }
    }

    pub(super) fn insert(&self, binding: StreamBinding, path: Search) -> Result<Arc<Record>> {
        let wire = Wire {
            stream: stream_to_text(binding.stream),
            genesis: genesis_to_text(&binding.genesis),
            previous: self.0.as_ref().map(|record| record.hash),
            forks: path.forks_for_insert(&binding.key)?,
            key: binding.key,
        };
        let at = self.head().0.checked_add(1).map(Lsn).ok_or_else(invalid)?;
        let bytes = serde_json::to_vec(&wire).expect("a binding is plain JSON").into();
        Ok(Arc::new(Record::decode(at, bytes)?))
    }

    pub(super) fn committed(record: Arc<Record>) -> Self {
        Self(Some(record))
    }
}

struct Step {
    at: Cursor,
    bit: u8,
    other: Cursor,
}

#[derive(Default)]
pub(super) struct Search {
    steps: Vec<Step>,
    leaf: Option<(Arc<Record>, u16)>,
}

impl Search {
    pub(super) fn found(&self, key: &BindingKey) -> Option<Arc<Record>> {
        self.leaf.as_ref().filter(|(record, _)| &record.binding.key == key).map(|(record, _)| Arc::clone(record))
    }

    fn forks_for_insert(&self, key: &BindingKey) -> Result<Vec<Fork>> {
        let Some((leaf, end)) = &self.leaf else { return Ok(Vec::new()); };
        if &leaf.binding.key == key {
            return Err(fault("A key is bound twice in the root stream"));
        }
        let differing = first_difference(&key_hash(key), &leaf.key_hash)
            .ok_or_else(|| fault("Two root binding keys have the same digest"))?;
        let (path, remaining) = self.steps.split_at(self.steps.partition_point(|step| step.bit < differing));
        let mut forks = path.iter().map(|step| Fork { bit: step.bit, other: step.other.clone() }).collect::<Vec<_>>();
        let other = remaining.first().map_or_else(|| leaf.cursor(*end), |step| step.at.clone());
        forks.push(Fork { bit: differing, other });
        Ok(forks)
    }
}

fn key_hash(key: &BindingKey) -> Hash {
    let mut hash = Sha256::new();
    match key {
        BindingKey::Control { authority, name } => {
            hash.update([0]);
            hash.update(authority.as_bytes());
            hash.update(name.as_bytes());
        }
        BindingKey::Incarnation { incarnation } => {
            hash.update([1]);
            hash.update(incarnation.as_bytes());
        }
        BindingKey::HostedRecovery { authority, source, destination } => {
            hash.update([2]);
            hash.update(authority.as_bytes());
            hash.update(source.as_bytes());
            hash.update(destination.as_bytes());
        }
        BindingKey::WriterRetirement { authority, cell } => {
            hash.update([3]);
            hash.update(authority.as_bytes());
            hash.update(cell.as_bytes());
        }
    }
    hash.finalize().into()
}

fn bit(hash: &Hash, index: u8) -> bool {
    hash[usize::from(index / 8)] & (0x80 >> (index % 8)) != 0
}

fn first_difference(left: &Hash, right: &Hash) -> Option<u8> {
    left.iter().zip(right).enumerate().find_map(|(index, (left, right))| {
        let diff = left ^ right;
        (diff != 0).then(|| (index as u8) * 8 + diff.leading_zeros() as u8)
    })
}

fn invalid() -> rtdb_types::Anomaly {
    fault("Invalid root index path")
}
