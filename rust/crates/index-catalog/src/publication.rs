use rtdb_format::PublishRecord;
use rtdb_types::{Result, TableRef, kernel::{ObjectName, Pos}};

/// The outcome of deciding a publication against a table's catalog.
/// Every variant other than `Applied` leaves the catalog unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Applied,
    AlreadyApplied,
    TableRetired,
    Empty,
    BaseNotBeforePublication,
    InputNotLive(ObjectName),
    OutputNotFresh(ObjectName),
    TailMismatch,
    InvalidErasureWitness(Pos),
    InvalidErasurePosition { erase: Pos, applying: Pos, catalog: Pos },
    ErasedSincePlan(Pos),
    TaintedInput { name: ObjectName, erase: Pos },
    /// An output's custody index excludes a group its publication's filter set does not name.
    UnbackedCustodyExclusion(ObjectName),
    MarkerAboveFloor,
    FloorBeyondCut { floor: Pos, at: Pos },
    IncompleteBelow(ObjectName),
    HorizonInputMissing(ObjectName),
    /// A `Removed` record names a file that is still live.
    RemovedLive(ObjectName),
    /// The table's leaf pages are not resident: load them with `BoundedCatalog::tries` first.
    NotResident(TableRef),
    /// The table has no oid: no transaction registered it.
    Unregistered(TableRef),
    /// A publication names an oid the registry gives no table.
    UnregisteredOid(u32),
}

/// Where a builder of derived files submits the publication recording them: the leader's writer in replication's default
/// mode, the database's writer in Multi.
/// Resolves once the catalog has folded the publication, with its decision; `AlreadyApplied` and `InputNotLive` are
/// outcomes rather than errors, and on `InputNotLive` the builder retries on the file that superseded the trie.
#[async_trait::async_trait]
pub trait DerivedPublisher: Send + Sync {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision>;
}
