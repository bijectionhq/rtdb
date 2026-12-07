use rtdb_log::writer_seal::WriterSeal;
use {rtdb_value::{id::{EntityId, TableRef}, timestamp::Timestamp, coord::Cut as Basis}, rtdb_fold_core::erasure::ErasePredicate};

/// Which rows an erase names: entity keys, or the entities whose id a predicate holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseSelector {
    Keys(Vec<EraseKey>),
    Predicate(ErasePredicate),
}

impl EraseSelector {
    pub fn predicate_over_keys(ranges: impl IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>) -> rtdb_value::error::Result<Self> {
        Ok(Self::Predicate(ErasePredicate::over_keys(ranges)?))
    }
}

/// One key an erase names: an adapter key, naming the entity whose binary or string id it spells, or a typed id.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub enum EraseKey {
    Bytes(Vec<u8>),
    Id(EntityId),
}

/// Which databases an erase reaches: the issuer and the databases forked from it, or its whole lineage family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseReach {
    IssuerAndDescendants,
    Family,
}

/// The head cut an erase request expects the database to sit at before committing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExpectedHead {
    pub position: u64,
    pub time_micros: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseRows {
    pub table: TableRef,
    /// The transaction key the erase is recorded under, already scoped to the requesting principal.
    pub key: Vec<u8>,
    pub permit_digest: [u8; 32],
    pub selector: EraseSelector,
    pub reach: EraseReach,
    pub expected_head: Option<ExpectedHead>,
}

impl EraseRows {
    /// What this erase request selects and checks, as one digest: its table, its keys or predicate ranges in request
    /// order, and its expected head cut.
    pub fn selector_digest(&self) -> [u8; 32] {
        use sha2::{Digest as _, Sha256};
        let mut hash = Sha256::new();
        fn field(hash: &mut Sha256, bytes: &[u8]) {
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        }
        field(&mut hash, self.table.to_string().as_bytes());
        match &self.selector {
            EraseSelector::Keys(keys) => {
                field(&mut hash, b"keys");
                for key in keys {
                    match key {
                        EraseKey::Bytes(key) => field(&mut hash, key),
                        EraseKey::Id(id) => {
                            let mut encoded = Vec::new();
                            ciborium::into_writer(id, &mut encoded).expect("an entity id encodes");
                            field(&mut hash, b"id");
                            field(&mut hash, &encoded);
                        }
                    }
                }
            }
            EraseSelector::Predicate(predicate) => {
                field(&mut hash, b"predicate");
                for range in predicate.ranges() {
                    field(&mut hash, range.start());
                    match range.end() {
                        Some(end) => { field(&mut hash, b"to"); field(&mut hash, end); }
                        None => field(&mut hash, b"open"),
                    }
                }
            }
        }
        field(&mut hash, b"expected-head");
        match self.expected_head {
            None => field(&mut hash, b"none"),
            Some(cut) => {
                field(&mut hash, b"some");
                hash.update(cut.position.to_be_bytes());
                match cut.time_micros {
                    Some(time) => {
                        field(&mut hash, b"time");
                        hash.update(time.to_be_bytes());
                    }
                    None => field(&mut hash, b"untimed"),
                }
            }
        }
        hash.finalize().into()
    }
}

/// A recorded erase: its own cut, at its admission time, and its legal deadline, with the number of entities this
/// database holds under its selector and the keys under which it holds none.
/// A predicate that resolved nothing transacted no erase: its cut is the one it resolved at, and its deadline that cut's time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErasedRows {
    pub basis: Basis,
    pub system_time: Timestamp,
    pub erase_by: Timestamp,
    pub resolved: u64,
    pub unmatched: Vec<EraseKey>,
    /// The digest of the frame at the cut, as a read's evidence names it.
    /// Position zero has no digest.
    pub frame_digest: Option<[u8; 32]>,
    /// The databases the erase covers: this one and every descendant its lineage manifests named once its admission
    /// time was fixed; none where it transacted no erase.
    pub scope: Vec<uuid::Uuid>,
    /// `T_INFLIGHT` as this database answered: no work opened before the erase is served past its admission time plus
    /// this.
    pub inflight: std::time::Duration,
    pub seal: EraseSeal,
}

/// The writer's seal an erase receipt anchors to, obtained before the first answer and kept beside it, so every retry
/// answers the same one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseSeal {
    /// The erase transacted nothing: no batch holds a consequence of it.
    NothingCommitted,
    /// The seal of the batch ending at the erase's position, with its segment genesis.
    Exact(WriterSeal),
    /// A retry whose first answer predates kept seals, and whose batch the writer no longer holds.
    Unavailable,
}
