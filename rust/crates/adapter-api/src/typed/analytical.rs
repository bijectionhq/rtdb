//! An analytical client's exact, one-place PrimaryRows request over a
//! private transport. Reuse Data.Read on both sides, including its cursor,
//! Arrow schema, system time and custody observation. The caller owns
//! authentication, placement, scope, admission of the issued read and delivery.
use bytes::Bytes;
use prost::Message as _;
use rtdb_budget::memory::MemoryBudget;
use rtdb_typed::{query::{Projection, Query, Shape}, read::TypedAnswer};
use rtdb_value::coord::TimedCut;
use rtdb_wire::status::Status;

use super::{FootprintWitness, invalid, proto, query, sealed_answer_to_wire};

/// A read at one exact basis. The query owns no staging or section cursor.
pub struct PrimaryPage {
    database: [u8; 16],
    at: u64,
    query: Query,
    budget: usize,
}

impl PrimaryPage {
    /// Accept only the Data.Read envelope emitted by the analytical client.
    /// The caller sets both the transport and per-page memory ceiling.
    pub fn decode(
        bytes: &[u8], name: &str, database: [u8; 16], ceiling: usize,
    ) -> Result<Self, Status> {
        use proto::read_request::{Identity, Selector};
        let bad = || invalid("expected one exact analytical page");
        if bytes.len() > ceiling { return Err(bad()); }
        let request = proto::ReadRequest::decode(bytes).map_err(|_| bad())?;
        let Some(&Selector::At(at)) = request.selector.as_ref() else { return Err(bad()) };
        let [one] = request.queries.as_slice() else { return Err(bad()) };
        let budget = request.max_page_bytes.map_or(Ok(ceiling), usize::try_from).map_err(|_| bad())?;
        if budget == 0 || budget > ceiling || request != (proto::ReadRequest {
            database: name.to_owned(),
            identity: Some(Identity::DatabaseId(Bytes::copy_from_slice(&database))),
            selector: Some(Selector::At(at)),
            queries: vec![one.clone()],
            max_page_bytes: request.max_page_bytes,
            ..Default::default()
        }) || one.staged.is_some() || one.section_after.is_some() {
            return Err(bad());
        }
        let query = query(one)?.query;
        if query.predicate.places.len() != 1 || !query.predicate.families.is_empty()
            || !matches!(&query.shape, Shape::PrimaryRows { project: Projection::Columns(_), .. })
        {
            return Err(bad());
        }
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
        use proto::edep_evidence::Observation;
        let bad = || invalid("expected a witnessed primary page at the selected cut");
        let ([answer], [witness]) = (answers, witnesses) else { return Err(bad()) };
        if cut.basis.database_id() != self.database || cut.basis.position() != self.at
            || answer.def.table != self.query.predicate.table
        {
            return Err(bad());
        }
        let mut wire = sealed_answer_to_wire(
            answer, FootprintWitness::sealed(witness.as_deref()), None, &MemoryBudget::new(self.budget),
        )?;
        let evidence = proto::EdepEvidence {
            observation: Some(custody.map_or(Observation::NoneThrough(self.at), Observation::Base)),
        };
        let Some(proto::answer::Answer::Rows(rows)) = &mut wire.answer else { return Err(bad()) };
        // A primary scan can have no footprint at all. Never invent one.
        for footprint in rows.footprint.iter_mut().chain(wire.summary_footprint.iter_mut()) {
            footprint.edep_evidence = Some(evidence.clone());
        }
        let database_id = Bytes::copy_from_slice(&self.database);
        let reply = proto::ReadReply {
            database_id: database_id.clone(),
            outcome: Some(proto::read_reply::Outcome::Page(proto::ReadPage {
                cut: Some(proto::Cut {
                    database_id, position: Some(self.at), time_micros: (self.at > 0).then_some(cut.system_time.0),
                }),
                edep_evidence: Some(evidence),
                answers: vec![wire],
                complete: true,
                ..Default::default()
            })),
        };
        Ok(reply.encode_to_vec())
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
                expires: false, place_by: None, domain: None,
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
