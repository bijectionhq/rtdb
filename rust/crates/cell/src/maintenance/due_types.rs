//! Shared maintenance work descriptors below the due queue and runner.

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum MaintenanceWork {
    Pass,
    ActivateIndex(rtdb_domain::typed_tables::IndexActivation),
    /// Finish an erase that landed and name the rows it still owes.
    /// A writer that finds none of these, and has no undecided append, has nothing to do.
    FinishErase,
    /// Cut a new root in the place of this published one, by its position and catalog, or of the birth root of a database
    /// that has published none. A collection could not open its object.
    ReplaceDamagedRoot { root: Option<(u64, [u8; 32])> },
    /// Rewrite the tables and drop the segments that a raised history floor still owes. A collection found them owed.
    PruneHistory,
    /// Bring the family hold lease up to date for an eraser that waits for it. It is not done while something that the stream
    /// sent has not settled.
    SettleHoldLease,
    /// Hold a writer of a database whose next row expiry is over. The writer sweeps by itself, so this only seats one where
    /// none lives, and answers when to look again.
    RowExpiry,
}
