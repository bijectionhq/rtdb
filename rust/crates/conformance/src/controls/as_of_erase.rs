use super::Error;
use super::super::sql_logic::{Running, combine};
use rtdb_conformance::{ObservationReceipt, Outcome};
use rtdb_columnar::read_value;
use rtdb_session::node_runtime::Node;
use rtdb_session::connection::NativeSessionService;
use rtdb_auth::Clock;
use rtdb_session::connection::NativeSession;
use rtdb_session::connection::AutonomousTxOptions;
use rtdb_tx::{Documents, EntityIds, TxOp};
use rtdb_value::{id::{EntityId, Keyword, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeSet, sync::{Arc, atomic::{AtomicI64, Ordering}}};

#[derive(Deserialize)]
pub(crate) struct Fixture {
    schema_version: u32,
    timezone: String,
    put_system_time: String,
    put_keyword_ids: [String; 2],
    erase_system_time: String,
    erase_keyword_id: String,
    query_time: String,
    queries: [Query; 2],
}

#[derive(Deserialize)]
struct Query {
    sql: String,
    live_observation: String,
    flushed_observation: String,
}

struct FixtureClock(AtomicI64);

impl Clock for FixtureClock {
    fn now(&self) -> Timestamp { Timestamp(self.0.load(Ordering::SeqCst)) }
}

async fn flush(running: &Running) -> Result<(), Error> {
    running.serving.maintenance().retained_root(None).await?;
    Ok(())
}

async fn published_through(running: &Running) -> Result<u64, Error> {
    let root = running.serving.maintenance().job_root().await.ok_or("erase fixture has no published root")?;
    Ok(root.through)
}

async fn query(session: &mut NativeSession<NativeSessionService<Node>>, query: &Query, live: bool) -> Result<ObservationReceipt, Error> {
    let mut cursor = session.query_sql(&query.sql, vec![]).await?;
    let fields = cursor.schema().fields();
    if fields.len() != 1 || fields[0].name != "_id" {
        return Err("erase fixture query must project only _id".into());
    }
    let mut ids = BTreeSet::new();
    while let Some(batch) = cursor.next_batch().await? {
        let schema = batch.batch().schema();
        for row in 0..batch.batch().num_rows() {
            let value = read_value(schema.field(0), batch.batch().column(0).as_ref(), row)?;
            let Value::Keyword(id) = value else {
                return Err("erase fixture query returned a non-keyword _id".into());
            };
            ids.insert(id);
        }
    }
    let values: Vec<_> = ids.into_iter().map(|id| {
        let (namespace, name) = id.as_str().split_once('/').map_or((None, id.as_str()), |(ns, name)| (Some(ns), name));
        json!({"kind":"keyword","namespace":namespace,"name":name})
    }).collect();
    let id = if live { &query.live_observation } else { &query.flushed_observation };
    Ok(ObservationReceipt { id: id.clone(), executed: true, outcome: Outcome::Returned { typed_value: json!(values) } })
}

async fn observe_node(running: &Running, clock: &FixtureClock, fixture: &Fixture, put_time: Timestamp, erase_time: Timestamp) -> Result<Vec<ObservationReceipt>, Error> {
    let table = TableRef::new("public", "docs");
    let documents = fixture.put_keyword_ids.iter().map(|id| {
        Ok(StructFields::from([("_id".into(), Value::Keyword(Keyword::parse(id)?))]))
    }).collect::<Result<Vec<_>, Error>>()?;
    let erased = EntityId::Keyword(Keyword::parse(&fixture.erase_keyword_id)?);
    let mut session = running.session()?;
    let put = TxOp::PutDocs { table: table.clone(), documents: Documents::new(documents, running.node.memory())?,
        valid_from: None, valid_to: None };
    let put = session.state_mut().execute_tx(vec![put.into()], AutonomousTxOptions::default()).await?;
    if !put.committed() || put.tx_key().system_time != put_time {
        return Err("erase fixture put did not commit at its fixture clock reading".into());
    }
    flush(running).await?;
    let put_cut = published_through(running).await?;
    if put_cut < u64::try_from(put.tx_key().tx_id.0)? {
        return Err("erase fixture did not publish its inserted documents".into());
    }

    clock.0.store(erase_time.0, Ordering::SeqCst);
    let erase = TxOp::EraseDocs { table: table.clone(), ids: EntityIds::new(vec![erased], running.node.memory())? };
    let erase = session.state_mut().execute_tx(vec![erase.into()], AutonomousTxOptions::default()).await?;
    if !erase.committed() || erase.tx_key().system_time != erase_time {
        return Err("erase fixture erase did not commit at its fixture clock reading".into());
    }
    let erase_position = u64::try_from(erase.tx_key().tx_id.0)?;
    if erase_position <= put_cut || published_through(running).await? != put_cut {
        return Err("erase fixture published the erase before its live queries".into());
    }
    let mut observations = Vec::with_capacity(4);
    for sql in &fixture.queries {
        observations.push(query(&mut session, sql, true).await?);
    }

    flush(running).await?;
    if published_through(running).await? < erase_position {
        return Err("erase fixture did not publish a new cut after flushing the erase".into());
    }
    for sql in &fixture.queries {
        observations.push(query(&mut session, sql, false).await?);
    }
    Ok(observations)
}

pub(crate) async fn observe(fixture: &Fixture) -> Result<Vec<ObservationReceipt>, Error> {
    let put_time = rtdb_value::instant_text::Instant::parse_iso(&fixture.put_system_time)?.as_micros()?;
    let erase_time = rtdb_value::instant_text::Instant::parse_iso(&fixture.erase_system_time)?.as_micros()?;
    let query_time = rtdb_value::instant_text::Instant::parse_iso(&fixture.query_time)?.as_micros()?;
    if fixture.schema_version != 1 || fixture.timezone != "UTC" || put_time >= erase_time || query_time != erase_time
        || fixture.put_keyword_ids[0] == fixture.put_keyword_ids[1] || !fixture.put_keyword_ids.contains(&fixture.erase_keyword_id)
    {
        return Err("invalid AS OF erase fixture".into());
    }
    let clock = Arc::new(FixtureClock(AtomicI64::new(put_time.0)));
    let running = Running::open_with_clock(clock.clone(), &fixture.timezone).await?;
    let work = observe_node(&running, &clock, fixture, put_time, erase_time).await;
    combine(work, running.close().await)
}

#[cfg(test)]
#[tokio::test]
async fn historical_window_after_erase() {
    let fixture = include_bytes!("../../../../conformance/fixtures/as-of-erase.json");
    let observations = super::observe(fixture).await.unwrap();
    let ids: Vec<_> = observations.iter().map(|observation| observation.id.as_str()).collect();
    assert_eq!(ids, [
        "as_of_before_erase_with_live_erase",
        "system_time_range_before_erase_with_live_erase",
        "as_of_before_erase_with_flushed_erase",
        "system_time_range_before_erase_with_flushed_erase",
    ]);
    let survivor = json!([{"kind":"keyword","namespace":null,"name":"other-doc"}]);
    for observation in observations {
        assert!(observation.executed);
        match observation.outcome {
            Outcome::Returned { typed_value } => assert_eq!(typed_value, survivor),
            other => panic!("expected typed erase observation, got {other:?}"),
        }
    }
}
