//! Exercise the same cases against a fresh embedded or hosted database.
use rtdb_client_api::{
    Database, ErrorClass, Follow, LogId, ReadRequest, Rejection, RetryIdentity, Submit, Version,
    interest::Selection, query::Query,
};

use crate::{
    Batch, Check, Change, Database::Parent, Evidence, Expected, Mark, Observations, Operation, ReadAnswer,
    Receipt, Result, Timeline, Vector, checks::{self, Submission}, vectors::{Fixture, database_vectors},
};

/// Each vector owns its table names, retry keys and saved receipts.
pub async fn check_database(database: &dyn Database) -> Result<()> {
    let fixture = Fixture { epoch: database.witnessed_time().await? };
    for (index, vector) in database_vectors(&fixture).into_iter().enumerate() {
        let client = Client { database, scope: u64::try_from(index)? };
        client.check(&vector).await.map_err(|error| format!("{}: {error}", vector.name))?;
    }
    Ok(())
}

struct Client<'a> {
    database: &'a dyn Database,
    scope: u64,
}

impl Client<'_> {
    fn request(&self, batch: &Batch) -> Result<Submit> {
        let key = checks::fixture_key(b"contract", self.scope.to_be_bytes(), batch.retry);
        Ok(batch.request(self.database.id(), RetryIdentity::perpetual(key)?))
    }

    async fn apply(&self, batch: &Batch) -> Result<()> {
        let decision = self.database.submit(&self.request(batch)?).await?;
        assert!(checks::setup_applied(&decision), "expected an applied batch, got {decision:?}");
        Ok(())
    }

    async fn submit(&self, observed: &mut Observations, batch: &Batch, expected: &Expected) -> Result<()> {
        let request = self.request(batch)?;
        let decision = self.database.submit(&request).await?;
        match checks::submission(decision, expected) {
            Ok(Submission::Applied(applied)) => {
                assert_eq!(applied.head.cut.log, LogId::of(self.database.id()));
                let receipt = Receipt {
                    position: applied.head.cut.through.0,
                    time: applied.head.time,
                    digest: applied.batch_digest,
                    adds: applied.adds.into_iter().map(|add| add.effective_delta).collect(),
                };
                observed.decision(crate::Decision::Applied(receipt), expected);
            }
            Ok(Submission::Validated(head)) => assert_eq!(head.cut.log, LogId::of(self.database.id())),
            Ok(Submission::Refused(refusal, reason)) => {
                let wanted = Rejection::from(reason.clone());
                let actual = (refusal.class(), refusal.key_occupied());
                let target = (wanted.class(), wanted.key_occupied());
                assert!(checks::public_refusal(actual.0 == target.0, actual.1, target.1),
                    "expected (class, key occupied) {target:?}, received {actual:?}");
            }
            Err(actual) => panic!("expected {expected:?}, received {actual:?}"),
        }
        Ok(())
    }

    async fn read(&self, observed: &mut Observations, vector: &Vector, at: Option<Mark>,
        query: &Query, expected: &Expected) -> Result<()> {
        let cut = at.map(|mark| observed.receipt_position(mark));
        let request = ReadRequest {
            at: checks::read_at(cut), asks: vec![query.clone().into()], ..Default::default()
        };
        let page = match self.database.read(&request).await {
            Err(error) if checks::expects_invalid_query(expected) => {
                // A window that no page can resolve is refused by its storage work, which is a limit.
                assert!(matches!(error.class(), ErrorClass::InvalidRequest | ErrorClass::LimitExceeded), "{}: {error:?}", vector.name);
                return Ok(());
            }
            result => result?,
        };
        assert_eq!(page.cut.basis.database, self.database.id());
        let slot = checks::single_answer(page.answers).ok_or("expected one read answer")?;
        assert!(slot.observation.is_none());
        let answer = ReadAnswer::complete(slot.answer)?;
        observed.check_read(vector, query, cut, page.cut.basis.position(), answer, expected);
        Ok(())
    }

    async fn answer_guard(&self, observed: &mut Observations, query: &Query,
        intervening: &Batch, check: &Batch, expected: &Expected) -> Result<()> {
        let page = self.database.read(&ReadRequest {
            asks: vec![query.clone().into()], record: true, ..Default::default()
        }).await?;
        let slot = checks::single_answer(page.answers).ok_or("expected one recorded answer")?;
        let guard = rtdb_client_api::submit::Guard::Query(slot.observation.ok_or("read omitted the requested observation")?);
        self.apply(intervening).await?;
        let mut check = check.clone();
        check.guards.push(guard);
        self.submit(observed, &check, expected).await
    }

    async fn changes(&self, selection: &Selection, after: Version, through: Version) -> Result<Vec<Change>> {
        let mut follow = Follow { selection: selection.clone(), after, limit_commits: 1 };
        let mut rows = Vec::new();
        while checks::changes_pending(follow.after, through) {
            let feed = self.database.changes(&follow).await?;
            let page = checks::change_page(feed).ok_or("change feed ended before the requested commit")?;
            assert!(page.follows(self.database.id(), &follow));
            let events = checks::window_events(page.commits, through).expect("expected at most one commit");
            for event in events {
                rows.push(checks::row_change(event).ok_or("expected a row change")?);
            }
            follow.after = page.through.basis.version();
        }
        Ok(rows)
    }

    async fn check(&self, vector: &Vector) -> Result<()> {
        let mut observed = Observations::default();
        for batch in &vector.setup {
            self.apply(batch).await?;
        }
        for Check { operation, expected } in &vector.operation {
            match operation {
                Operation::Submit(batch) => self.submit(&mut observed, batch, expected).await?,
                Operation::Read { database: Parent, at, query } => {
                    self.read(&mut observed, vector, *at, query, expected).await?;
                }
                Operation::Evidence(Evidence::AnswerGuard { query, intervening, check }) => {
                    self.answer_guard(&mut observed, query, intervening, check, expected).await?;
                }
                Operation::Timeline(Timeline::Changes { after, through, selection }) => {
                    let start = Version(observed.receipt_position(after));
                    let end = Version(observed.receipt_position(through));
                    let rows = self.changes(selection, start, end).await?;
                    Observations::admitted(selection, &rows);
                    Observations::images(vector, rows, expected);
                }
                other => panic!("{} requires a native test runner: {other:?}", vector.name),
            }
        }
        Ok(())
    }
}
