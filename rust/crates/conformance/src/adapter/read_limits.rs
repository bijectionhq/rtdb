use bytes::Bytes;
use prost::Message;
use rtdb_index::read_token::READ_ENVELOPE_BYTES;
use rtdb_typed_model::model::MAX_KEY_BYTES;

use super::{Adapter, Result, rules, wire};
use wire::{Refusal, Reason, refusal::{Effect, LimitKind}};

impl Adapter {
    pub(super) async fn read_request_bytes(&mut self) -> Result<()> {
        let count = rules::selector_count(READ_ENVELOPE_BYTES, MAX_KEY_BYTES)
            .expect("each half of the envelope holds a full-width selector");
        let query = self.count_selectors(count, MAX_KEY_BYTES);
        let base = wire::ReadRequest {
            database: self.target.name.clone(), identity: Some(wire::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
            writer_epoch: self.target.writer_epoch, queries: vec![query.clone()], ..Default::default()
        };
        let single = base.encoded_len();
        let oversized = wire::ReadRequest { queries: vec![query.clone(), query], ..base };
        assert!(rules::request_crossing(single, oversized.encoded_len(), READ_ENVELOPE_BYTES));
        let refusal = self.read_refusal(oversized).await?;
        assert_eq!(refusal.effect(), Effect::NotApplied);
        assert!(matches!(refusal.reason(), Some(Reason::LimitExceeded(limit))
            if rules::byte_refusal(limit.kind() == LimitKind::ReadRequestBytes, limit.limit, READ_ENVELOPE_BYTES as u64)));
        Ok(())
    }

    pub(super) async fn byte_budgeted_selectors(&mut self) -> Result<()> {
        let query = self.count_selectors(100, 8);
        let table = query.predicate.as_ref().and_then(|predicate| predicate.table.clone()).unwrap();
        let request = wire::ReadRequest {
            database: self.target.name.clone(), identity: Some(wire::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
            writer_epoch: self.target.writer_epoch, queries: vec![query], ..Default::default()
        };
        assert!(request.encoded_len() < READ_ENVELOPE_BYTES);
        let refusal = self.read_refusal(request).await?;
        assert!(matches!(refusal.reason(), Some(Reason::UnknownTable(unknown)) if unknown.table == Some(table)));
        Ok(())
    }

    fn count_selectors(&self, count: usize, length: usize) -> wire::Query {
        let places = (0..count).map(|id| {
            let place = rules::selector_place((id as u64).to_be_bytes(), length)
                .expect("the fixture place holds a selector ordinal");
            Bytes::from(place)
        }).collect();
        wire::Query {
            predicate: Some(wire::Predicate {
                table: Some(wire::Table { schema: "app".into(), name: format!("budget_{}", self.scope.simple()) }),
                places,
                ..Default::default()
            }),
            shape: Some(wire::query::Shape::Count(wire::Empty {})),
            ..Default::default()
        }
    }

    pub(super) async fn read_refusal(&mut self, body: wire::ReadRequest) -> Result<Refusal> {
        let request = self.request(body);
        let failure = match self.data.read(request).await {
            Ok(response) => match response.into_inner().message().await {
                Ok(Some(reply)) => {
                    assert_eq!(reply.database_id.as_ref(), self.target.id);
                    return match reply.outcome {
                        Some(wire::read_reply::Outcome::Refusal(refusal)) => Ok(refusal),
                        _ => Err("expected a typed read refusal".into()),
                    };
                }
                Ok(None) => return Err("the read stream ended without its refusal".into()),
                Err(status) => status,
            },
            Err(status) => status,
        };
        rtdb_adapter_api::status::decode_refusal(&failure)?.ok_or_else(|| failure.into())
    }
}
