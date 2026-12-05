use {rtdb_value::{id::TableRef, position::Pos}, rtdb_budget::kernel::ObjectName};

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
