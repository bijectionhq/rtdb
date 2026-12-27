//! A client's exact, one-place PrimaryRows request over a
//! private transport. Reuse Data.Read on both sides, including its cursor,
//! Arrow schema, system time and custody observation. The caller owns
//! authentication, placement, scope, admission of the issued read and delivery.
use bytes::Bytes;
use prost::Message as _;
use rtdb_budget::memory::MemoryBudget;
use rtdb_typed::{query::Query, read::TypedAnswer};
use rtdb_value::coord::TimedCut;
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
    /// Accept only the Data.Read envelope emitted by `rtdb_client::read_arrow_stream`
    /// for a handle that is bound to no writer epoch.
    /// The caller sets both the transport and per-page memory ceiling.
    pub fn decode(
        bytes: &[u8], name: &str, database: [u8; 16], ceiling: usize,
    ) -> Result<Self, Status> {
        if !step::fits(bytes.len(), ceiling) { return Err(not_a_page()); }
        let request = proto::ReadRequest::decode(bytes).map_err(|_| not_a_page())?;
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
    /// Preserve even a negative observation in every footprint.
    pub fn reply(
        &self, cut: TimedCut, answers: &[TypedAnswer], witnesses: &[Option<Vec<u8>>], custody: Option<u64>,
    ) -> Result<Vec<u8>, Status> {
        let ([answer], [witness]) = (answers, witnesses) else { return Err(not_witnessed()) };
        let same_database = cut.basis.database_id() == self.database;
        if !step::is_of_page(same_database, cut.basis.position(), self.at, answer.def.table == self.query.predicate.table) {
            return Err(not_witnessed());
        }
        let mut wire = sealed_answer_to_wire(
            answer, FootprintWitness::sealed(witness.as_deref()), None, &MemoryBudget::new(self.budget),
        )?;
        let evidence = proto::EdepEvidence { observation: Some(observation(step::observed(custody, self.at))) };
        let Some(proto::answer::Answer::Rows(rows)) = &mut wire.answer else { return Err(not_witnessed()) };
        // A primary scan can have no footprint at all. Never invent one.
        for footprint in rows.footprint.iter_mut().chain(wire.summary_footprint.iter_mut()) {
            footprint.edep_evidence = Some(evidence.clone());
        }
        Ok(self.framed(cut, evidence, wire).encode_to_vec())
    }

    /// The whole reply around its one answer.
    fn framed(&self, cut: TimedCut, evidence: proto::EdepEvidence, answer: proto::Answer) -> proto::ReadReply {
        let database_id = Bytes::copy_from_slice(&self.database);
        proto::ReadReply {
            database_id: database_id.clone(),
            outcome: Some(proto::read_reply::Outcome::Page(proto::ReadPage {
                cut: Some(proto::Cut {
                    database_id, position: Some(self.at), time_micros: step::cut_time(self.at, cut.system_time.0),
                }),
                edep_evidence: Some(evidence),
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
fn exact_read(request: &proto::ReadRequest) -> Result<(u64, &proto::Query), Status> {
    let Some(&proto::read_request::Selector::At(at)) = request.selector.as_ref() else { return Err(not_a_page()) };
    let [one] = request.queries.as_slice() else { return Err(not_a_page()) };
    Ok((at, one))
}

/// The request that the analytical client writes for `query`. Every other field stays unset.
fn envelope(
    name: &str, database: [u8; 16], at: u64, query: proto::Query, max_page_bytes: Option<u64>,
) -> proto::ReadRequest {
    use proto::read_request::{Identity, Selector};
    proto::ReadRequest {
        database: name.to_owned(),
        identity: Some(Identity::DatabaseId(Bytes::copy_from_slice(&database))),
        selector: Some(Selector::At(at)),
        queries: vec![query],
        max_page_bytes,
        ..Default::default()
    }
}

fn observation(seen: step::Seen) -> proto::edep_evidence::Observation {
    match seen {
        step::Seen::Base(version) => proto::edep_evidence::Observation::Base(version),
        step::Seen::NoneThrough(position) => proto::edep_evidence::Observation::NoneThrough(position),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_head_foreign_database_and_non_primary_reads() {
        let mut request = proto::ReadRequest {
            database: "local".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(vec![7; 16].into())),
            queries: vec![proto::Query {
                predicate: Some(proto::Predicate {
                    table: Some(proto::Table { schema: "app".into(), name: "orders".into() }),
                    places: vec![vec![3].into()],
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
        let read = |r: &proto::ReadRequest, id| PrimaryPage::decode(&r.encode_to_vec(), "local", id, 1 << 20);
        assert!(read(&request, [7; 16]).is_err());
        request.selector = Some(proto::read_request::Selector::At(0));
        let page = read(&request, [7; 16]).unwrap();
        assert_eq!(page.at(), 0);
        let answer = TypedAnswer {
            def: rtdb_typed::model::TableDef {
                table: page.query().predicate.table.clone(),
                columns: vec![], indexes: vec![], valid_mode: false.into(),
                expires: false, place_by: None, domain: None, rewind_exempt: false,
            }.into(),
            visibility_column: None, uncovered_fields: Default::default(),
            answer: rtdb_typed::query::Answer::Rows { rows: vec![], resume: None },
            section_footprint: None, series_digest: None, row_erasure: None,
            count_contributors: None, row_system_from: None,
        };
        let cut = TimedCut {
            basis: rtdb_value::coord::Cut::new([7; 16], 0),
            system_time: rtdb_value::timestamp::Timestamp(0),
        };
        let bytes = page.reply(cut, &[answer], &[None], None).unwrap();
        let reply = proto::ReadReply::decode(bytes.as_slice()).unwrap();
        let Some(proto::read_reply::Outcome::Page(reply)) = reply.outcome else { panic!("missing page") };
        assert_eq!(reply.cut.unwrap().time_micros, None);
        assert!(matches!(reply.edep_evidence.unwrap().observation,
            Some(proto::edep_evidence::Observation::NoneThrough(0))));
        assert!(read(&request, [8; 16]).is_err());
        request.queries[0].shape = None;
        assert!(read(&request, [7; 16]).is_err());
    }
}
