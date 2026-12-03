//! Retained roots and sharing forks (SPEC §5.7, §5.9).
//!
//! A child pins its basis by content: `fork` writes a marker naming the parent root, and the child's first record,
//! `Forked`, repeats it, so the child never needs the parent's journal to have kept `Fork`.
//! Disposal reads the markers to keep every live child's pinned root.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_format::journal::{Hold, Record};
use rtdb_lineage::{Digest, Inc};
use rtdb_storage::Error as StorageError;
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::{Entry, Epoch, JournalError, Lsn, MultiDatabase, Tenure, flush::Trigger, journal_error};
use crate::replay::ForkPin;
use rtdb_store::{ObjectKey, ObjectStore};

/// How long a retained root outlives the call that retained it, unless a `Fork` pins it first.
const RETAIN_MICROS: i64 = 15 * 60 * 1_000_000;

impl MultiDatabase {
    /// The newest announced root at or before `at` (the head, flushed, when `None`) that is still retained, and its
    /// top-page digest. A hold keeps its `Announce` from trim, and so its objects from collection, for
    /// `RETAIN_MICROS`; the fork that follows pins it for good.
    pub async fn retained_root(&mut self, at: Option<u64>) -> Result<(u64, Digest)> {
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            if at.is_none() {
                while self.flush_as(tenure, Trigger::Park).await?.is_some() {}
                if !self.state().transactions.head().live().last_writes().is_empty() {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/retained-root", "Rows remain unflushed at the head"));
                }
            }
            let (lsn, through, root) = self.newest_retained_announce(at).ok_or_else(basis_retired)?;
            let id = retention_id(through);
            if !self.state().holds.contains(id) {
                let until = Timestamp(self.lower().saturating_add(RETAIN_MICROS));
                self.append_control(tenure, Record::Hold(Hold { id, from: lsn.0, until: Some(until.0) })).await?;
            }
            Ok((through, root))
        }).await
    }

    fn newest_retained_announce(&self, at: Option<u64>) -> Option<(Lsn, u64, Digest)> {
        let state = self.state();
        let fits = |through: u64| at.is_none_or(|at| through <= at);
        let retained = state.records.iter().enumerate().filter_map(|(offset, record)| match record {
            Record::Announce(announce) => Some((Lsn(state.floor.0 + offset as u64), announce.through.0, announce.root)),
            _ => None,
        });
        let recovery = state.announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|announced| (announced.at, announced.announce.through.0, announced.announce.root));
        retained.chain(recovery)
            .filter(|(lsn, through, _)| *lsn >= state.journal_floor && fits(*through))
            .max_by_key(|(lsn, through, _)| (*through, *lsn))
    }

    /// Registers every retained root with the domain's collector, and `extra` with them: a cut registers its root
    /// before appending its `Announce`, so no collection pass sees the root's objects unregistered.
    pub(super) async fn register_roots(&self, tenure: Tenure, extra: Option<&rtdb_format::journal::Announce>) -> Result<()> {
        let state = self.state();
        let registered = |announce: &rtdb_format::journal::Announce| (announce.through.0, announce.root, announce.keys.clone());
        let retained = state.records.iter().filter_map(|record| match record {
            Record::Announce(announce) => Some(registered(announce)),
            _ => None,
        });
        let recovery = state.announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain(std::iter::once(newest)))
            .map(|announced| registered(&announced.announce));
        let extra = extra.map(registered);
        let roots: std::collections::BTreeSet<_> = retained.chain(recovery).chain(extra).collect();
        let retention = crate::domain::Retention::new(self.options.collection_grace, self.options.drift_micros);
        crate::domain::register_roots(self.store.as_ref(), self.options.database, tenure.epoch, retention, (self.clock)().0, roots).await
    }

    /// A fork child's first holder writes its basis as the log's first record; a log that already has records
    /// keeps them, and replay checks the basis it finds.
    pub(crate) async fn begin_fork(&self, marker: ForkMarker, epoch: Epoch) -> Result<()> {
        let head = self.stream.head_lin().await.map_err(journal_error)?;
        marker.require_genesis(head.fork.as_ref())?;
        if head.head != Lsn(0) {
            return Ok(());
        }
        let ForkMarker { parent, pin } = marker;
        let entry = Entry { epoch, generation: 1, record: Record::Forked { parent, at: pin.at, root: pin.root } };
        let bytes = self.stream.encode(Lsn(1), &entry).await?;
        match self.stream.append(epoch, vec![(Lsn(1), bytes)]).await {
            Ok(_) | Err(JournalError::Conflict { .. }) => Ok(()),
            Err(error) => Err(journal_error(error)),
        }
    }

    /// Pins the root at `at` for `child` and appends `Fork`; a repeat for the same child returns its first pin.
    pub async fn fork(&mut self, child: Inc, at: u64) -> Result<(u64, Digest)> {
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            if crate::domain::disposed(self.store.as_ref(), child.0).await? {
                return Err(Anomaly::incorrect("rtdb/fork-child-disposed", "The fork child has been disposed"));
            }
            if let Some(pin) = self.state().forks.get(&child.0).copied() {
                return if pin.at == at { Ok((pin.at, pin.root)) } else { Err(fork_conflict()) };
            }
            let (through, root) = match self.newest_retained_announce(Some(at)) {
                Some((_, through, root)) if through == at => (through, root),
                _ => return Err(basis_retired()),
            };
            let pin = ForkPin { at: through, root };
            ForkMarker { parent: self.options.database, pin }.write(self.store.as_ref(), child.0).await?;
            self.append_control(tenure, Record::Fork { child: child.0, at: through, root }).await?;
            Ok((through, root))
        }).await
    }
}

fn retention_id(through: u64) -> [u8; 16] {
    let digest = Sha256::new().chain_update(b"rtdb.db.retained-root.v1").chain_update(through.to_be_bytes()).finalize();
    digest[..16].try_into().expect("a SHA-256 digest is longer than 16 bytes")
}

pub(crate) fn basis_retired() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-retired", "No retained root covers the requested position")
}

fn fork_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/fork-conflict", "The child was already forked at another position")
}

/// The parent root a child was forked from, stored beside the domain's objects for the child's first holder and for
/// disposal. The child's `Forked` record is its own copy; this marker goes when the child is disposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ForkMarker {
    pub(crate) parent: Uuid,
    pub(crate) pin: ForkPin,
}

impl ForkMarker {
    /// The log's genesis commits to the fork basis; the marker only caches it, so the basis appended as `Forked` must
    /// be the one the genesis names.
    fn require_genesis(&self, genesis: Option<&rtdb_stream_journal::ForkBasis>) -> Result<()> {
        match genesis {
            Some(basis) if basis.at.0 == self.pin.at && basis.image == self.pin.root => Ok(()),
            _ => Err(Anomaly::fault("rtdb/fork-basis-mismatch", "The fork marker disagrees with the basis the child log's genesis commits to")),
        }
    }
}

const MARKER_PREFIX: &str = "forks";
const MARKER_BYTES: usize = 16 + 8 + 32;

impl ForkMarker {
    pub(crate) fn key(child: Uuid) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{MARKER_PREFIX}/{}", child.simple()))?)
    }

    fn encode(&self) -> Bytes {
        let mut bytes = Vec::with_capacity(MARKER_BYTES);
        bytes.extend_from_slice(self.parent.as_bytes());
        bytes.extend_from_slice(&self.pin.at.to_be_bytes());
        bytes.extend_from_slice(&self.pin.root);
        bytes.into()
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || Anomaly::fault("rtdb/fork-marker", "A fork marker is malformed");
        let bytes: &[u8; MARKER_BYTES] = bytes.try_into().map_err(|_| invalid())?;
        let (parent, rest) = bytes.split_at(16);
        let (at, root) = rest.split_at(8);
        Ok(Self {
            parent: Uuid::from_slice(parent).map_err(|_| invalid())?,
            pin: ForkPin { at: u64::from_be_bytes(at.try_into().map_err(|_| invalid())?), root: root.try_into().map_err(|_| invalid())? },
        })
    }

    /// Idempotent for the same pin; a different pin for the child refuses.
    async fn write(&self, store: &dyn ObjectStore, child: Uuid) -> Result<()> {
        if let Some(existing) = Self::read(store, child).await? {
            return if existing == *self { Ok(()) } else { Err(fork_conflict()) };
        }
        store.put(&Self::key(child)?, self.encode()).await.map_err(Anomaly::from)
    }

    pub(crate) async fn read(store: &dyn ObjectStore, child: Uuid) -> Result<Option<Self>> {
        match store.get_fresh(&Self::key(child)?).await {
            Ok(bytes) => Self::decode(&bytes).map(Some),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Every marker in the domain, by child.
    pub(crate) async fn all(store: &Arc<dyn ObjectStore>) -> Result<Vec<(Uuid, Self)>> {
        let mut markers = Vec::new();
        for object in store.list(Some(&ObjectKey::new(MARKER_PREFIX)?)).await? {
            let Some(child) = object.key.as_str().rsplit('/').next().and_then(|name| Uuid::try_parse(name).ok()) else { continue };
            if let Some(marker) = Self::read(store.as_ref(), child).await? {
                markers.push((child, marker));
            }
        }
        Ok(markers)
    }

    pub(crate) async fn remove(store: &dyn ObjectStore, child: Uuid) -> Result<()> {
        match store.delete(&Self::key(child)?).await {
            Ok(()) | Err(StorageError::MissingObject(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod genesis_tests {
    use rtdb_stream_journal::{ForkBasis, Lsn, StreamId};

    use super::*;

    fn marker() -> ForkMarker {
        ForkMarker { parent: Uuid::from_u128(7), pin: ForkPin { at: 5, root: [3; 32] } }
    }

    #[test]
    fn a_fork_marker_must_name_the_basis_its_child_logs_genesis_commits_to() {
        let basis = |at, image| ForkBasis { parent: StreamId(1), at: Lsn(at), image };
        assert!(marker().require_genesis(Some(&basis(5, [3; 32]))).is_ok());
        for (genesis, why) in [
            (Some(basis(6, [3; 32])), "another position"),
            (Some(basis(5, [4; 32])), "another image"),
            (None, "a log created without a fork basis"),
        ] {
            let error = marker().require_genesis(genesis.as_ref()).err().unwrap_or_else(|| panic!("{why} is refused"));
            assert_eq!(error.code, "rtdb/fork-basis-mismatch", "{why}");
        }
    }
}
