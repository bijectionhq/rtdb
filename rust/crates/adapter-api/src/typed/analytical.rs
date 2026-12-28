//! A client's exact, one-place PrimaryRows request over a
//! private transport. Reuse Data.Read on both sides, including its cursor,
//! Arrow schema and system time. The caller owns
//! authentication, placement, scope, admission of the issued read and delivery.
use bytes::Bytes;
use prost::Message as _;
use rtdb_budget::memory::MemoryBudget;
use rtdb_typed_model::{query::Query, read::TypedAnswer};
use rtdb_storage_encoding::coord::TimedCut;
use rtdb_wire::status::Status;

use super::{FootprintWitness, invalid, proto, query, sealed_answer_to_wire};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod analytical_step;
use analytical_step as step;

/// A read at one exact basis. The query owns no staging or section cursor.
pub struct PrimaryPage {
    database: [u8; 16],
    at: u64,
    query: Query,
    budget: usize,
}

impl PrimaryPage {
    /// Accept only the Data.Read envelope emitted by `rtdb_client_api::read_arrow_stream`
    /// for a handle that is bound to no writer epoch.
    /// The caller sets both the transport and per-page memory ceiling.
    pub fn decode(
        bytes: &[u8], name: &str, database: [u8; 16], ceiling: usize,
    ) -> Result<Self, Status> {
        if !step::fits(bytes.len(), ceiling) { return Err(not_a_page()); }
        let request = crate::v1::QueryRequest::decode(bytes).map_err(|_| not_a_page())?;
        let (at, one) = exact_read(&request)?;
        let Some(budget) = step::page_budget(request.max_page_bytes, ceiling) else { return Err(not_a_page()) };
        let same = request == envelope(name, database, at, one.clone(), request.max_page_bytes);
        if !step::is_plain(same, one.staged.is_some(), one.section_after.is_some()) { return Err(not_a_page()); }
        let query = query(one)?.query;
        if query.primary_page_columns().is_none() { return Err(not_a_page()); }
        Ok(Self { database, at, query, budget })
    }

    pub fn query(&self) -> &Query { &self.query }
    pub fn at(&self) -> u64 { self.at }
    pub fn budget(&self) -> usize { self.budget }

    /// The caller admitted this page with the native issuer before encoding.
    pub fn reply(
        &self, cut: TimedCut, answers: &[TypedAnswer], witnesses: &[Option<Vec<u8>>],
    ) -> Result<Vec<u8>, Status> {
        let ([answer], [witness]) = (answers, witnesses) else { return Err(not_witnessed()) };
        let same_database = cut.basis.database_id() == self.database;
        if !step::is_of_page(same_database, cut.basis.position(), self.at, answer.def.table == self.query.predicate.table) {
            return Err(not_witnessed());
        }
        let wire = sealed_answer_to_wire(
            answer, FootprintWitness::sealed(witness.as_deref()), None, &MemoryBudget::new(self.budget),
        )?;
        if !matches!(wire.answer.as_ref(), Some(proto::answer::Answer::Rows(_))) { return Err(not_witnessed()); }
        Ok(self.framed(cut, wire).encode_to_vec())
    }

    /// The whole reply around its one answer.
    fn framed(&self, cut: TimedCut, answer: proto::Answer) -> crate::v1::QueryFrame {
        let database_id = Bytes::copy_from_slice(&self.database);
        crate::v1::QueryFrame {
            database_id: database_id.clone(),
            outcome: Some(crate::v1::query_frame::Outcome::Page(proto::ReadPage {
                cut: Some(proto::Cut {
                    database_id, position: Some(self.at), time_micros: step::cut_time(self.at, cut.system_time.0),
                }),
                answers: vec![answer],
                complete: true,
                ..Default::default()
            })),
        }
    }
}

fn not_a_page() -> Status { invalid("expected one exact analytical page") }

fn not_witnessed() -> Status { invalid("expected a witnessed primary page at the selected cut") }

/// The basis and the only query of a request that names an exact one.
fn exact_read(request: &crate::v1::QueryRequest) -> Result<(u64, &proto::Query), Status> {
    let Some(&crate::v1::query_request::Selector::At(at)) = request.selector.as_ref() else { return Err(not_a_page()) };
    let [one] = request.queries.as_slice() else { return Err(not_a_page()) };
    Ok((at, one))
}

/// The request that the analytical client writes for `query`. Every other field stays unset.
fn envelope(
    name: &str, database: [u8; 16], at: u64, query: proto::Query, max_page_bytes: Option<u64>,
) -> crate::v1::QueryRequest {
    use crate::v1::query_request::{Identity, Selector};
    crate::v1::QueryRequest {
        database: name.to_owned(),
        identity: Some(Identity::DatabaseId(Bytes::copy_from_slice(&database))),
        selector: Some(Selector::At(at)),
        queries: vec![query],
        max_page_bytes,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_head_foreign_database_and_non_primary_reads() {
        let mut request = crate::v1::QueryRequest {
            database: "local".into(),
            identity: Some(crate::v1::query_request::Identity::DatabaseId(vec![7; 16].into())),
            queries: vec![proto::Query {
                predicate: Some(proto::Predicate {
                    table: Some(proto::Table { schema: "app".into(), name: "orders".into() }),
                    partition_in: vec![vec![3].into()],
                    ..Default::default()
                }),
                shape: Some(proto::query::Shape::PrimaryRows(proto::query::PrimaryRows {
                    limit: 3,
                    project: Some(proto::Projection {
                        projection: Some(proto::projection::Projection::Columns(Default::default())),
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        let read = |r: &crate::v1::QueryRequest, id| PrimaryPage::decode(&r.encode_to_vec(), "local", id, 1 << 20);
        assert!(read(&request, [7; 16]).is_err());
        request.selector = Some(crate::v1::query_request::Selector::At(0));
        let page = read(&request, [7; 16]).unwrap();
        assert_eq!(page.at(), 0);
        let answer = TypedAnswer {
            def: rtdb_typed_model::model::TableDef {
                table: page.query().predicate.table.clone(),
                columns: vec![], indexes: vec![], valid_mode: false.into(),
                expires: false, primary_key: vec!["_id".into()], partition_by: None,
            }.into(),
            visibility_column: None, uncovered_fields: Default::default(),
            answer: rtdb_typed_model::query::Answer::Rows { rows: vec![], resume: None },
            section_footprint: None, series_digest: None, row_erasure: None,
            count_contributors: None, row_system_from: None,
        };
        let cut = TimedCut {
            basis: rtdb_storage_encoding::coord::Cut::new([7; 16], 0),
            system_time: rtdb_value::timestamp::Timestamp(0),
        };
        let bytes = page.reply(cut, &[answer], &[None]).unwrap();
        let reply = crate::v1::QueryFrame::decode(bytes.as_slice()).unwrap();
        let Some(crate::v1::query_frame::Outcome::Page(reply)) = reply.outcome else { panic!("missing page") };
        assert_eq!(reply.cut.unwrap().time_micros, None);
        assert!(read(&request, [8; 16]).is_err());
        request.queries[0].shape = None;
        assert!(read(&request, [7; 16]).is_err());
    }
}
