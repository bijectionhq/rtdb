//! What a caller of one RTDB database can ask of it, wherever the database runs.
//!
//! `rtdb-embedded` answers [`Database`] from a directory of this process, and `rtdb-client` from a cell over gRPC.
//! A handle is bound to one database and one authority when it is made, so no call names either.
//! The `arrow` feature adds `AnalyticalReader` for scanning a table as Arrow batches.
//! [`Database::changes`] follows a selection from that cut.
//! [`evidence`] records what a client has verified.
//! `dev/architecture/client.md` states the contract. This crate holds no runtime, no clock and no transport.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(feature = "arrow")]
mod analytics;
pub mod changes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_api_step;
mod decision;
pub mod evidence;
mod feed;
mod fingerprint;
mod interests;
mod lease;
pub mod query;
mod read;
mod retry_key;
pub mod schema;
mod view;

use async_trait::async_trait;
pub use rtdb_schema::{errors::READ_PAGE_BYTES, model};
pub use rtdb_read::{
    filter,
    read::{AdapterOrigin, AdapterRow, Described, ExactFallback},
    query_witness::QueryWitness,
    view::{ViewContent, ViewDef, ViewKind},
};
pub use rtdb_series::instant;
pub use rtdb_changes::interest;
pub use rtdb_submit::submit;

/// Time series reductions and their input formats.
pub mod series_query {
    pub use rtdb_series::series_query::{
        Input, Operator, Reduction, encode_fields, encode_fields_with_attachment, fields_attachment, replace_fields_attachment,
        encode_frame, encode_frame_with_attachment, frame_attachment, replace_frame_attachment,
    };
}

pub mod series_buckets {
    pub use rtdb_series::series_buckets::{MAX_SERIES_BUCKETS, SeriesMeasure};
}

pub mod series_frames {
    pub use rtdb_series::series_frames::{Frame, MAX_FRAME_SAMPLES, Spacing};
}

pub mod series_resample {
    pub use rtdb_series::series_resample::{Basis, MAX_RESAMPLE_INSTANTS, Method};
}

pub use rtdb_domain::{scope, table_versions, typed_tables};
pub use {rtdb_storage_encoding::hash::Digest, rtdb_storage_encoding::key_range::KeyRange};
pub use rtdb_submit::submit::{EraseScope, Mutation, Submit};
pub use rtdb_value::error::ErrorClass;
pub use {rtdb_storage_encoding::coord::LogId, rtdb_value::{database::{DatabaseId, Version}, error::{Anomaly, IncorrectKind, Kind}, timestamp::Timestamp}, rtdb_domain::retry_identity::RetryIdentity};

#[cfg(feature = "arrow")]
pub use analytics::{AnalyticalReader, ArrowPage, ArrowScan, Fetched, read_arrow_stream};
pub use decision::{Applied, Decision, Rejection, RejectionDetail, Settlement, SubmitError, closing_request};
pub use evidence::{CommitProof, CommitProver, CommitReceipt, CutRecord, CutWriter, VerifiedCut, Verify};
pub use feed::{ChangeEvent, ChangePage, Feed, Follow, Rebuild};
pub use fingerprint::{STORAGE_CONTRACT_VERSION, storage_fingerprint};
pub use interests::{COMMANDS_IN_FLIGHT, CursorEnd, InterestEvent, InterestPage, InterestSource, InterestStream, Notice};
pub use lease::{Pin, PinClass, PinLease, PinStore};
pub use read::{Answered, Ask, Continuation, ReadAt, ReadPage, ReadRequest};
pub use retry_key::RetryKey;
pub use schema::{IndexBuild, Schema, SchemaError, SchemaStatus, TableSchema, TableState};
pub use view::{ViewPage, ViewRequest};
/// The strength of a [`CommitReceipt`].
pub use rtdb_frame_evidence::writer_evidence::CommitEvidence;
/// What [`Database::raise_floor`] speaks of, so that a caller names no storage crate.
mod retention;
pub use retention::{FloorClamp, FloorHolder, RaisedFloor};

/// A position on one database's history and its recorded timestamp.
/// RTDB applies expiry before returning rows, even when a restore rolls this timestamp back.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cut {
    pub basis: rtdb_storage_encoding::coord::Cut,
    pub timestamp: Timestamp,
}

impl From<rtdb_storage_encoding::coord::TimedCut> for Cut {
    fn from(cut: rtdb_storage_encoding::coord::TimedCut) -> Self {
        Self { basis: cut.basis, timestamp: cut.system_time }
    }
}

/// One RTDB database under one authority.
///
/// A future that is dropped ends the wait and nothing else. A submission that was dropped may still be decided, so its caller
/// treats it as [`SubmitError::Unknown`].
#[async_trait]
pub trait Database: Send + Sync {
    fn id(&self) -> DatabaseId;

    /// Decides one request. A decision is durable before it is returned, and the same request again gets the same decision.
    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError>;

    /// Submit once, resolving any lost answer by closing the key. A cancelled call resumes settlement on the same key.
    /// Use the same handle throughout. A forgotten outcome leaves any carried pins to witnessed expiry.
    async fn submit_settled(&self, key: &mut RetryKey) -> Result<Settlement, SubmitError> { key.send(self).await }

    /// The release executor for pins placed under this handle's authority.
    fn history_pins(self: std::sync::Arc<Self>) -> Result<std::sync::Arc<dyn PinStore>, Anomaly>;

    /// Arm cleanup before placing a fresh pin. Dropping the future also drops an unacknowledged placement.
    async fn pin_lease(self: std::sync::Arc<Self>, pin: Pin) -> Result<PinLease, Anomaly> {
        PinLease::acquire(self.history_pins()?, pin).await
    }

    /// Draw a private name from the handle's entropy source and arm it before placement.
    async fn fresh_pin_lease(self: std::sync::Arc<Self>, after: Version, until: Timestamp, class: PinClass) -> Result<PinLease, Anomaly> {
        let store = self.history_pins()?;
        let pin = Pin { id: store.fresh_id()?, after, until, class };
        PinLease::acquire(store, pin).await
    }

    /// Answers every ask at one cut.
    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly>;

    /// What a maintained view holds for one scope at one cut. The table keeps the view if its schema declares it: see
    /// [`TableSchema::with_views`]. A table that does not keep it is refused, and never read row by row instead.
    async fn read_view(&self, request: &ViewRequest) -> Result<ViewPage, Anomaly> { view::read(self, request).await }

    /// Waits until the database commits something after the cursor, and returns the first page that follows it. The page holds
    /// whole commits and can hold none, where nothing up to its end is selected. The caller goes on from the end of the page.
    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly>;

    /// The oldest version at which the database can still be read and followed. A cursor below it is over, and the floor only rises.
    ///
    /// A cell tells it to an authority over the whole database.
    async fn retained_floor(&self) -> Result<Version, Anomaly>;

    /// Gives up the history below `floor`, as far as no pin or hold keeps it. The answer names what stopped it.
    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<Cut>, Anomaly>;

    /// A time that has passed for certain, as the keepers of the database's log witnessed it during this call.
    ///
    /// Judge the end of a lease or of a grant by it, as the later of this and what an earlier call told. It is a lower bound,
    /// so it can show that something ended and never that something still stands. No clock of the caller has a part in it.
    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly>;

    /// Atomically observes the current head cut and keeper-witnessed lower/upper
    /// time bounds bracketing that cut (`lower <= cut <= upper`).
    ///
    /// Implementations whose head state and clock witness are serialized under
    /// one lock (such as `EmbeddedDatabase`) answer both from a single keeper
    /// witness round; the default performs a witnessed lower bound, an empty
    /// head read, and a witnessed upper bound.
    async fn head_cut_and_time(&self) -> Result<(Cut, Timestamp, Timestamp), Anomaly> {
        let lower = self.witnessed_time().await?;
        let page = self.read(&ReadRequest::default()).await?;
        let after = self.witnessed_time().await?;
        let upper = Timestamp(client_api_step::latest_of(lower.0, page.cut.timestamp.0, after.0));
        Ok((page.cut, lower, upper))
    }

    /// Takes every table of `schema` to its definition there, and returns once all of them stand. A table that stands is left as
    /// it is, so an application calls this at each start.
    ///
    /// A table with rows gets a new index only when the index is whole. This call prepares it, keeps its lease and waits, for
    /// as long as the database builds. The handle needs authority over the whole database. A caller that goes away, or an
    /// error, undoes nothing: the same call goes on from what stands, in this process or in another.
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError>;

    /// How far each table of `schema` is. It changes nothing, and waits for nothing.
    async fn schema_status(&self, schema: &Schema) -> Result<SchemaStatus, Anomaly> { schema::status(self, schema).await }

    /// Finds out what became of a request whose answer was lost, and closes its key if nothing did.
    ///
    /// The closing request has the key of `request` and a window that ended long ago, so whichever of the two is ordered first
    /// excludes the other. An error settles nothing, and the call can be repeated. Give the request exactly as it was sent.
    async fn settle(&self, request: &Submit) -> Result<Settlement, Anomaly> {
        match self.submit(&closing_request(request)).await {
            Ok(Decision::Refused { refusal, .. }) if refusal.key_occupied() => {},
            closing => return decision::closed(closing),
        }
        decision::recovered(self.submit(request).await)
    }

    /// Retires every row of a scope, now and for good: the units of the scope are closed, no read at or after the decision
    /// returns a row that depends on one, and no later write can use one.
    ///
    /// A scope is the set of erasure units that its rows were written under. The bytes are removed afterwards, under the
    /// deadline of the erase, and the decision does not wait for that.
    async fn retire_scope(&self, retry_key: RetryIdentity, scope: EraseScope) -> Result<Decision, SubmitError> {
        self.submit(&Submit {
            database_id: LogId::of(self.id()).bytes(), retry_key, guards: Vec::new(), ops: vec![Mutation::Erase(scope)],
            within: None, blinding: None,
        }).await
    }
}

/// Refuses a submission that names the log of another database.
pub fn require_log(id: DatabaseId, request: &Submit) -> Result<(), SubmitError> {
    if client_api_step::same_log(&request.database_id, &LogId::of(id).bytes()) { return Ok(()); }
    Err(SubmitError::NotApplied(invalid("The submission names another database")))
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message) }

#[cfg(test)]
mod tests;
