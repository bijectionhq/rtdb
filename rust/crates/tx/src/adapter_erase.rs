use rtdb_log::writer_seal::WriterSeal;
use {rtdb_value::{id::{EntityId, TableRef}, timestamp::Timestamp, position::WireBasis as Basis}, rtdb_fold_persisted::erase_predicate::ErasePredicate};

/// Which rows an erase names: entity keys, or the entities whose id a predicate holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseSelector {
    Keys(Vec<EraseKey>),
    Predicate(ErasePredicate),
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseRows {
    pub table: TableRef,
    /// The transaction key the erase is recorded under, already scoped to the requesting principal.
    pub key: Vec<u8>,
    pub permit_digest: [u8; 32],
    pub selector: EraseSelector,
    pub reach: EraseReach,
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
