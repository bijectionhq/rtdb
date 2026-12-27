//! Typed reads at one cut.
use std::sync::Arc;

use rtdb_typed::{
    model::TableDef,
    query::{Answer, Query, join_read::{JoinAnswer, JoinQuery}},
    read::AdapterRow,
    recorded_answer::AnswerObservation,
};
use {rtdb_value::{coord::{TimedCut, Version}, timestamp::Timestamp}, rtdb_domain::table_versions::{ObservedVersions, VersionExpectation}};

use crate::{VerifiedCut, Verify};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadAt {
    #[default]
    Head,
    /// This cut and no other. Its answer never changes, so a client may ask for it twice.
    Exact(Version),
    /// The newest cut that the answering copy has, which is this one or a later one.
    AtLeast(Version),
}

/// Where a page of sections goes on. Only the database that gave it can read it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Continuation(Vec<u8>);

impl Continuation {
    /// For an implementation of [`crate::Database`], and for a caller that kept [`Self::as_bytes`].
    pub fn from_bytes(bytes: Vec<u8>) -> Self { Self(bytes) }

    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

#[derive(Clone, Debug)]
pub struct Ask {
    /// Its `section_after` stays empty, because `after` says where the query goes on.
    pub query: Query,
    pub after: Option<Continuation>,
}

impl From<Query> for Ask {
    fn from(query: Query) -> Self { Self { query, after: None } }
}

#[derive(Clone, Debug, Default)]
pub struct ReadRequest {
    pub at: ReadAt,
    pub asks: Vec<Ask>,
    pub max_page_bytes: Option<u64>,
    /// Records each answer, so that a later submission can be guarded by it. A read that does not ask writes nothing.
    pub record: bool,
    /// The versions that must be in force at the cut. Where one differs, the read fails before it reads a row, and
    /// `VersionMismatch::of_anomaly` gives the difference back. An entry without a version is only observed.
    pub expect_versions: Option<VersionExpectation>,
    /// Fails the read unless the record at the cut was verified as asked. The page then carries [`ReadPage::verified`]. A handle
    /// that believes no such writer refuses it as unsupported.
    pub verify: Verify,
}

/// One answer per ask, in the order of the asks.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadPage {
    pub cut: TimedCut,
    /// The time at which the caller judges expiry over the answers, where the database has decided anything.
    pub order_time: Option<Timestamp>,
    /// The versions in force at the cut, in the order of the expectation. `None` for a read that expected nothing, and for one that
    /// only observes, where the history of the versions no longer reaches back to the cut.
    pub versions: Option<ObservedVersions>,
    /// Present exactly if the read asked to verify.
    pub verified: Option<VerifiedCut>,
    pub answers: Vec<Answered>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Answered {
    /// The definition at the cut of the table that the query names.
    pub def: Arc<TableDef>,
    /// Its footprints carry no witness. Guard a submission with `observation` instead.
    pub answer: Answer<AdapterRow, Continuation, ()>,
    /// Present for an answer of a read that records, where the shape of the query can be recorded.
    pub observation: Option<AnswerObservation>,
}

/// One join of several tables at one cut. The database runs it whole, so no caller pages through a table to join it.
#[derive(Clone, Debug, PartialEq)]
pub struct JoinRequest {
    /// Name the cut of the first page to read the pages after it.
    pub at: ReadAt,
    pub join: JoinQuery,
    /// As [`ReadRequest::expect_versions`].
    pub expect_versions: Option<VersionExpectation>,
    /// As [`ReadRequest::verify`].
    pub verify: Verify,
}

impl JoinRequest {
    pub fn new(at: ReadAt, join: JoinQuery) -> Self { Self { at, join, expect_versions: None, verify: Verify::No } }
}

/// The rows of a join and the cut at which every table of it was read. Its other fields are those of a [`ReadPage`].
#[derive(Clone, Debug, PartialEq)]
pub struct JoinedPage {
    pub cut: TimedCut,
    pub order_time: Option<Timestamp>,
    pub versions: Option<ObservedVersions>,
    pub verified: Option<VerifiedCut>,
    pub answer: JoinAnswer,
}
