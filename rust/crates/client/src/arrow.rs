//! The pages of a scan ([`AnalyticalReader`]), as a cell sends them. They are Arrow already, and are not turned into rows on the way.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod request_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_w39_step;
mod admission;
mod refusal;
#[cfg(test)]
mod tests;

use std::io::Cursor;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use rtdb_adapter_api::{v1::tables as proto, requirement::REQUIRE_HEADER, typed};
use rtdb_arrow_ipc::reader::StreamReader;
use rtdb_client_api::{AnalyticalReader, ArrowPage, ArrowScan, Database, Fetched};
use rtdb_typed_model::filter::Keyset;
use rtdb_value::error::Anomaly;
use tonic::metadata::MetadataValue;

use crate::{HostedDatabase, answers::{self, malformed}, connections::Lane, hedge::Copied};
use admission::{Asked, Reply};
use arrow_w39_step::Told;

pub use refusal::{ERROR_HEADER, ReadError, ReadStatus};

fn batches(stream: Bytes) -> Result<Vec<RecordBatch>, Anomaly> {
    let reader = StreamReader::try_new(Cursor::new(stream), None).map_err(|_| malformed())?.with_own_buffers();
    reader.collect::<Result<_, _>>().map_err(|_| malformed())
}

impl HostedDatabase {
    async fn arrow_once(&self, asked: &Asked<'_>, message: &rtdb_adapter_api::v1::QueryRequest, features: &'static str, lane: Lane) -> Result<Reply, Anomaly> {
        self.in_time(async {
            let mut request = self.admitted(message.clone()).await?;
            // Beside what the handle requires of every call.
            request.metadata_mut().append(REQUIRE_HEADER, MetadataValue::from_static(features));
            let mut client = self.connections.call(lane);
            let mut replies = client.read_within(request, admission::affordable).await.map_err(answers::failed)?.into_inner();
            let reply = crate::database::only(&mut replies).await?;
            match asked.admit(reply).map_err(|_| malformed())? {
                Reply::Refused(refusal) => {
                    let error = ReadError::from(refusal.clone());
                    match arrow_w39_step::told(matches!(error, ReadError::Protocol(_)), error.page_size_exceeded()) {
                        Told::Malformed => Err(malformed()),
                        Told::TooLarge => Ok(Reply::Refused(refusal)),
                        Told::Refused => Err(answers::rejection(&refusal)),
                    }
                }
                page @ Reply::Page(_) => Ok(page),
            }
        }).await
    }
}

#[async_trait]
impl AnalyticalReader for HostedDatabase {
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        let query = typed::query_to_wire(&scan.query(rows, after), None).map_err(|status| answers::invalid(status.message()))?;
        let message = rtdb_adapter_api::v1::QueryRequest {
            identity: Some(rtdb_adapter_api::v1::query_request::Identity::of(Some(self.id_bytes()))),
            selector: typed::ReadAt::Exact(scan.at.0).to_wire(), queries: vec![query], database: self.config.name.clone(),
            max_page_bytes: scan.max_page_bytes, ..Default::default()
        };
        let features = request_step::required_features(scan.include_system_from);
        let asked = Asked { database: self.id(), at: scan.at, after };
        let effects = &self.connections.effects;
        let reply = self.session.read(&*effects.entropy, Some(self.config.patience), |pause| Some(effects.clock.sleep(pause)), || async {
            let lane = self.connections.turn();
            self.connections.hedges.ask(&*effects.clock, |copy| {
                self.arrow_once(&asked, &message, features, if copy == Copied::First { lane } else { lane.beside() })
            }).await
        }, |answer| answer.as_ref().err().cloned()).await?;
        match reply {
            Reply::Refused(refusal) => Ok(Fetched::TooLarge(answers::rejection(&refusal))),
            Reply::Page(page) => Ok(Fetched::Page {
                page: ArrowPage { cut: page.cut.into(), batches: batches(page.arrow_ipc)? },
                resume: page.resume,
            }),
        }
    }
}
