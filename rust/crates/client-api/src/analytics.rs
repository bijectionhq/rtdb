//! The rows of one table at one cut, as Arrow batches.
//!
//! [`read_arrow_stream`] walks the primary keys of a table page by page. Every page is read at the same cut, so the stream is
//! one answer however long it takes. Every database answers a page with the same columns, wherever it runs.
use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::{Stream, stream};
use rtdb_typed_model::{filter::{Keyset, Predicate}, model::Value, query::{Projection, Query, Shape}};
use rtdb_value::{
    MAX_ANSWER_ROWS,
    coord::{TimedCut, Version},
    error::{Anomaly, FaultKind, IncorrectKind, Kind, LimitKind},
};

/// Which rows of a table, at which cut.
#[derive(Clone, Debug)]
pub struct ArrowScan {
    pub at: Version,
    pub predicate: Predicate,
    pub project: Projection,
    /// The most rows of one page. The stream asks for fewer where a page would be too large.
    pub page_rows: u32,
    /// Adds the commit time of each version.
    pub include_system_from: bool,
    pub max_page_bytes: Option<u64>,
}

impl ArrowScan {
    pub fn of(at: Version, predicate: Predicate, project: Projection) -> Self {
        Self { at, predicate, project, page_rows: MAX_ANSWER_ROWS, include_system_from: false, max_page_bytes: None }
    }

    /// The query of one page, for an implementation of [`AnalyticalReader`].
    pub fn query(&self, rows: u32, after: Option<&Keyset>) -> Query {
        Query {
            predicate: self.predicate.clone(),
            shape: Shape::PrimaryRows {
                project: self.project.clone(), limit: rows, after: after.cloned(), include_system_from: self.include_system_from,
            },
            staged: Default::default(), section_after: None,
        }
    }
}

/// Rows in the order of their primary keys. A page can hold none and still not be the last one.
#[derive(Clone, Debug)]
pub struct ArrowPage {
    pub cut: TimedCut,
    /// The newest version of the erasure state that the rows of the page depend on, or `None` if the database looked up to the
    /// cut and found none. It is opaque: only its order says something.
    pub mark: Option<u64>,
    pub batches: Vec<RecordBatch>,
}

/// What came of one page.
#[derive(Clone, Debug)]
pub enum Fetched {
    /// `resume` is absent on the last page.
    Page { page: ArrowPage, resume: Option<Keyset> },
    /// The page is larger than it may be. One of fewer rows can pass.
    TooLarge(Anomaly),
}

impl Fetched {
    /// What a refused page is to the scan: one that is too large is asked for again, and any other ends it.
    pub fn refused(anomaly: Anomaly) -> Result<Self, Anomaly> {
        let too_large = anomaly.code.name == rtdb_typed_model::errors::READ_PAGE_BYTES.name
            || matches!(anomaly.kind, Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)));
        if too_large { Ok(Self::TooLarge(anomaly)) } else { Err(anomaly) }
    }
}

/// A database that answers a scan page by page. [`read_arrow_stream`] asks for the pages in order.
#[async_trait]
pub trait AnalyticalReader: Send + Sync {
    /// At most `rows` rows behind `after`, at the cut of the scan.
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly>;
}

struct Walk<'a, S: ?Sized> {
    source: &'a S,
    scan: ArrowScan,
    rows: u32,
    after: Option<Keyset>,
}

impl<S: AnalyticalReader + ?Sized> Walk<'_, S> {
    /// The next page, and whether another one follows it.
    async fn page(&mut self) -> Result<(ArrowPage, bool), Anomaly> {
        loop {
            match self.source.arrow_page(&self.scan, self.rows, self.after.as_ref()).await? {
                Fetched::TooLarge(anomaly) if self.rows <= 1 => return Err(anomaly),
                Fetched::TooLarge(_) => self.rows /= 2,
                Fetched::Page { page, resume } => {
                    if page.cut.basis.version() != self.scan.at { return Err(broken("A page of a scan stands at another cut")); }
                    if resume.as_ref().is_some_and(|next| !advances(self.after.as_ref(), next)) {
                        return Err(broken("A page of a scan does not advance"));
                    }
                    let more = resume.is_some();
                    self.after = resume;
                    return Ok((page, more));
                }
            }
        }
    }
}

/// Reads every row of the scan, in the order of their primary keys. The stream ends after its first error.
///
/// Dropping it ends the read. A caller that lost the stream starts it again at the same cut and gets the same rows.
pub fn read_arrow_stream<S: AnalyticalReader + ?Sized>(source: &S, scan: ArrowScan) -> impl Stream<Item = Result<ArrowPage, Anomaly>> + '_ {
    let rows = scan.page_rows.clamp(1, MAX_ANSWER_ROWS);
    stream::unfold(Some(Walk { source, scan, rows, after: None }), |walk| async move {
        let mut walk = walk?;
        match walk.page().await {
            Ok((page, more)) => Some((Ok(page), more.then_some(walk))),
            Err(anomaly) => Some((Err(anomaly), None)),
        }
    })
}

/// Whether a scan goes on: a page can end early without a row, but its storage key and optional valid time must advance.
fn advances(previous: Option<&Keyset>, next: &Keyset) -> bool {
    let Some(next) = position(next) else { return false };
    previous.is_none_or(|previous| {
        position(previous).is_some_and(|previous| previous.1.is_some() == next.1.is_some() && previous < next)
    })
}

fn position(cursor: &Keyset) -> Option<(&[u8], Option<i64>)> {
    match cursor.0.as_slice() {
        [Value::Binary(key)] if !key.is_empty() => Some((key.as_slice(), None)),
        [Value::Binary(key), Value::Timestamp(start)] if !key.is_empty() => Some((key.as_slice(), Some(*start))),
        _ => None,
    }
}

fn broken(message: &str) -> Anomaly { Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), message) }

#[cfg(test)]
mod tests;
