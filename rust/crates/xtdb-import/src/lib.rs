//! Client-to-client migration tool reading XTDB history over pgwire and replaying it into RTDB
//! through RTDB's public native write API with full-history verification (Pass H D14, D48m).
//!
//! Architecture (one object, one role):
//! - Passive [`XtdbPageReader`]: decodes pgwire `RowDescription` + `DataRow` frames and Transit
//!   cells via [`rtdb_xtdb_wire::TransitCodec`] into typed [`SourceRow`]s or [`ImportRefusal`].
//! - Passive [`ReplayGrouping`]: groups decoded source rows by source `system_time` into one
//!   [`ReplayBatch`] per distinct `system_time` for explicit-system-time replay; erasures are not
//!   observable over XTDB SQL and are never replayed.
//! - Passive [`HistoryVerifier`]: compares full target history against replayed source rows and
//!   returns typed [`HistoryMismatch`] diagnostics without repairing in place.
//! - Active [`XtdbImport`]: runs a `tokio::select!` loop over source rows arriving, RTDB write
//!   acknowledgements, and cancellation, followed by full-history verification.

pub mod error;
pub mod grouping;
pub mod importer;
pub mod page_reader;
pub mod verify;

pub use error::{HistoryMismatch, ImportError, ImportRefusal};
pub use grouping::{ReplayBatch, ReplayGrouping, ReplayRow};
pub use importer::{ImportOutcome, TargetReader, TargetWriter, XtdbImport};
pub use page_reader::{
    PG_OID_BOOL, PG_OID_FLOAT8, PG_OID_INT8, PG_OID_TEXT, PG_OID_TIMESTAMPTZ, PG_OID_TRANSIT_JSON,
    PG_OID_TRANSIT_MSGPACK, PG_OID_UUID, PgwireColumn, PgwireFormat, PgwirePage, SourceRow,
    XtdbPageReader, history_query_sql,
};
pub use verify::{HistoryVerifier, VerificationReport};
