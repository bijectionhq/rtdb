//! Typed reads at one cut.
use std::sync::Arc;

use rtdb_typed::{
    model::TableDef,
    query::{Answer, Query},
    read::AdapterRow,
    recorded_answer::AnswerObservation,
};
use rtdb_value::{coord::{TimedCut, Version}, timestamp::Timestamp};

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
}

/// One answer per ask, in the order of the asks.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadPage {
    pub cut: TimedCut,
    /// The time at which the caller judges expiry over the answers, where the database has decided anything.
    pub order_time: Option<Timestamp>,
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
