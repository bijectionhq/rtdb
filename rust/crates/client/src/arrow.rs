//! The rows of one table at one cut, as Arrow batches.
//!
//! [`read_arrow_stream`] walks the primary keys of a table page by page. Every page is read at the same cut, so the stream is
//! one answer however long it takes. A cell sends its pages as Arrow, and they are not turned into rows on the way.
mod request_step;
mod admission;
mod refusal;
#[cfg(test)]
mod tests;

use std::io::Cursor;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use futures::{Stream, stream};
use rtdb_adapter_api::{data::v1 as proto, requirement::REQUIRE_HEADER, status, typed};
use rtdb_arrow_ipc::reader::StreamReader;
use rtdb_client_api::{Database, ReadAt, ReadRequest};
use rtdb_typed::{filter::Keyset, query::{Answer, Predicate, Projection, Query, Shape}};
use rtdb_value::{
    MAX_ANSWER_ROWS,
    coord::{TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, UnsupportedKind},
};
use tonic::metadata::MetadataValue;

use crate::{HostedDatabase, answers::{self, malformed}, connections::Lane, hedge::Copied};
use admission::{Asked, Reply};

pub use refusal::{ERROR_HEADER, ReadError, ReadStatus};

/// Which rows of a table, at which cut.
#[derive(Clone, Debug)]
pub struct ArrowScan {
    pub at: Version,
    pub predicate: Predicate,
    pub project: Projection,
    /// The most rows of one page. The stream asks for fewer where a page would be too large.
    pub page_rows: u32,
    /// Adds the commit time of each version. Only a cell answers it.
    pub include_system_from: bool,
    pub max_page_bytes: Option<u64>,
}

impl ArrowScan {
    pub fn of(at: Version, predicate: Predicate, project: Projection) -> Self {
        Self { at, predicate, project, page_rows: MAX_ANSWER_ROWS, include_system_from: false, max_page_bytes: None }
    }

    fn query(&self, rows: u32, after: Option<&Keyset>) -> Query {
        Query {
            predicate: self.predicate.clone(),
            shape: Shape::PrimaryRows {
                project: self.project.clone(), limit: rows, after: after.cloned(), include_system_from: self.include_system_from,
            },
            staged: Default::default(), section_after: None,
        }
    }
}

/// What a page says of the custody of the keys that its rows are sealed under.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Custody {
    /// The database runs in this process and states nothing of it.
    Unstated,
    /// The newest version that was observed up to the cut, or `None` where the cell looked and found none.
    Observed(Option<u64>),
}

/// Rows in the order of their primary keys. A page can hold none and still not be the last one.
#[derive(Clone, Debug)]
pub struct ArrowPage {
    pub cut: TimedCut,
    pub batches: Vec<RecordBatch>,
    pub custody: Custody,
}

/// What came of one page.
#[derive(Clone, Debug)]
pub enum Fetched {
    /// `resume` is absent on the last page.
    Page { page: ArrowPage, resume: Option<Keyset> },
    /// The page is larger than it may be. One of fewer rows can pass.
    TooLarge(Anomaly),
}

/// A database that answers a scan page by page. [`read_arrow_stream`] asks for the pages in order.
#[async_trait]
pub trait ArrowPages: Send + Sync {
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly>;
}

struct Walk<'a, S: ?Sized> {
    source: &'a S,
    scan: ArrowScan,
    rows: u32,
    after: Option<Keyset>,
}

impl<S: ArrowPages + ?Sized> Walk<'_, S> {
    /// The next page, and whether another one follows it.
    async fn page(&mut self) -> Result<(ArrowPage, bool), Anomaly> {
        loop {
            match self.source.arrow_page(&self.scan, self.rows, self.after.as_ref()).await? {
                Fetched::TooLarge(anomaly) if self.rows <= 1 => return Err(anomaly),
                Fetched::TooLarge(_) => self.rows /= 2,
                Fetched::Page { page, resume } => {
                    if page.cut.basis.version() != self.scan.at { return Err(malformed()); }
                    if let Some(next) = &resume {
                        admission::strictly_advances(self.after.as_ref(), next).map_err(|_| malformed())?;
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
pub fn read_arrow_stream<S: ArrowPages + ?Sized>(source: &S, scan: ArrowScan) -> impl Stream<Item = Result<ArrowPage, Anomaly>> + '_ {
    let rows = scan.page_rows.clamp(1, MAX_ANSWER_ROWS);
    stream::unfold(Some(Walk { source, scan, rows, after: None }), |walk| async move {
        let mut walk = walk?;
        match walk.page().await {
            Ok((page, more)) => Some((Ok(page), more.then_some(walk))),
            Err(anomaly) => Some((Err(anomaly), None)),
        }
    })
}

fn batches(stream: Bytes) -> Result<Vec<RecordBatch>, Anomaly> {
    let reader = StreamReader::try_new(Cursor::new(stream), None).map_err(|_| malformed())?.with_own_buffers();
    reader.collect::<Result<_, _>>().map_err(|_| malformed())
}

impl HostedDatabase {
    async fn arrow_once(&self, asked: &Asked<'_>, message: &proto::ReadRequest, features: &'static str, lane: Lane) -> Result<Reply, Anomaly> {
        self.in_time(async {
            let mut request = self.admitted(message.clone()).await?;
            // Beside what the handle requires of every call.
            request.metadata_mut().append(REQUIRE_HEADER, MetadataValue::from_static(features));
            let mut client = self.connections.call(lane);
            let mut replies = client.read_within(request, admission::affordable).await.map_err(answers::failed)?.into_inner();
            let reply = crate::database::only(&mut replies).await?;
            match asked.admit(reply).map_err(|_| malformed())? {
                Reply::Refused(refusal) => match ReadError::from(refusal.clone()) {
                    ReadError::Protocol(_) => Err(malformed()),
                    error if error.page_size_exceeded() => Ok(Reply::Refused(refusal)),
                    _ => Err(status::refused(&refusal)),
                },
                page @ Reply::Page(_) => Ok(page),
            }
        }).await
    }
}

#[async_trait]
impl ArrowPages for HostedDatabase {
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        let query = typed::query_to_wire(&scan.query(rows, after), None).map_err(|status| answers::invalid(status.message()))?;
        let message = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::of(Some(self.id_bytes()))),
            selector: typed::ReadAt::Exact(scan.at.0).to_wire(), queries: vec![query], database: self.config.name.clone(),
            max_page_bytes: scan.max_page_bytes, writer_epoch: self.config.binding.writer_epoch, ..Default::default()
        };
        let features = request_step::required_features(scan.include_system_from);
        let asked = Asked { database: self.id(), at: scan.at, after };
        let effects = &self.connections.effects;
        let reply = self.session.read(&*effects.entropy, |pause| Some(effects.clock.sleep(pause)), || async {
            let lane = self.connections.turn();
            self.connections.hedges.ask(&*effects.clock, |copy| {
                self.arrow_once(&asked, &message, features, if copy == Copied::First { lane } else { lane.beside() })
            }).await
        }, |answer| answer.as_ref().err().cloned()).await?;
        match reply {
            Reply::Refused(refusal) => Ok(Fetched::TooLarge(status::refused(&refusal))),
            Reply::Page(page) => Ok(Fetched::Page {
                page: ArrowPage { cut: page.cut, batches: batches(page.arrow_ipc)?, custody: Custody::Observed(page.custody) },
                resume: page.resume,
            }),
        }
    }
}

/// Builds the batches from the rows that a [`Database`] answers, such as one that runs in this process.
///
/// It gives the batches of a cell, except that it cannot tell the commit time of a version.
pub struct FromRows<'a>(pub &'a dyn Database);

#[async_trait]
impl ArrowPages for FromRows<'_> {
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        if scan.include_system_from {
            return Err(Anomaly::from_code(
                Kind::Unsupported(UnsupportedKind::Unsupported).code(), "Only a cell tells the commit time of each version",
            ));
        }
        let request = ReadRequest {
            at: ReadAt::Exact(scan.at), asks: vec![scan.query(rows, after).into()], max_page_bytes: scan.max_page_bytes, ..Default::default()
        };
        let page = match self.0.read(&request).await {
            Ok(page) => page,
            Err(anomaly) if too_large(&anomaly) => return Ok(Fetched::TooLarge(anomaly)),
            Err(anomaly) => return Err(anomaly),
        };
        let answered = page.answers.into_iter().next().ok_or_else(malformed)?;
        let Answer::Rows { rows, resume } = answered.answer else { return Err(malformed()) };
        let batch = typed::rows::answered_batch(&answered.def, &rows).map_err(|_| malformed())?;
        Ok(Fetched::Page { page: ArrowPage { cut: page.cut, batches: vec![batch], custody: Custody::Unstated }, resume })
    }
}

/// The two limits that a page of fewer rows can meet.
fn too_large(anomaly: &Anomaly) -> bool {
    anomaly.code.name == rtdb_typed::errors::READ_PAGE_BYTES.name
        || matches!(anomaly.kind, Kind::Incorrect(IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::MessageSize)))
}
