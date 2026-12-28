//! Exercise the same cases against a fresh embedded or hosted database.
use rtdb_client_api::{
    ChangeEvent, Database, Decision, ErrorClass, Feed, Follow, LogId, ReadAt, ReadRequest, Rejection,
    RetryIdentity, Submit, Version,
};

use crate::{
    Batch, Check, Change, Database::Parent, Evidence, Expected, Observations, Operation, ReadAnswer,
    Receipt, Result, Timeline, Vector, vectors::{Fixture, database_vectors},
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
        let mut key = b"contract".to_vec();
        key.extend_from_slice(&self.scope.to_be_bytes());
        key.push(batch.retry);
        Ok(batch.request(self.database.id(), RetryIdentity::perpetual(key)?))
    }

    async fn apply(&self, batch: &Batch) -> Result<()> {
        let decision = self.database.submit(&self.request(batch)?).await?;
        assert!(matches!(decision, Decision::Applied(_)), "expected an applied batch, got {decision:?}");
        Ok(())
    }

    async fn submit(&self, observed: &mut Observations, batch: &Batch, expected: &Expected) -> Result<()> {
        let request = self.request(batch)?;
        match (self.database.submit(&request).await?, expected) {
            (Decision::Applied(applied), Expected::Applied { .. } | Expected::Replay(_)) => {
                assert_eq!(applied.head.cut.log, LogId::of(self.database.id()));
                let receipt = Receipt {
                    position: applied.head.cut.through.0,
                    time: applied.head.time,
                    digest: applied.batch_digest,
                    adds: applied.adds.into_iter().map(|add| add.effective_delta).collect(),
                };
                observed.decision(crate::Decision::Applied(receipt), expected);
            }
            (Decision::Validated { head }, Expected::Validated) => assert_eq!(head.cut.log, LogId::of(self.database.id())),
            (Decision::Refused { refusal, .. }, Expected::Refused(reason)) => {
                let wanted = Rejection::from(reason.clone());
                assert_eq!(refusal.class(), wanted.class());
                assert_eq!(refusal.key_occupied(), wanted.key_occupied());
            }
            (actual, expected) => panic!("expected {expected:?}, received {actual:?}"),
        }
        Ok(())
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
                    let cut = at.map(|mark| observed.receipt_position(mark));
                    let request = ReadRequest {
                        at: cut.map_or(ReadAt::Head, |v| ReadAt::Exact(Version(v))),
                        asks: vec![query.clone().into()], ..Default::default()
                    };
                    let page = match self.database.read(&request).await {
                        Err(error) if matches!(expected, Expected::Read(ReadAnswer::InvalidQuery)) => {
                            assert_eq!(error.class(), ErrorClass::InvalidRequest);
                            continue;
                        }
                        result => result?,
                    };
                    assert_eq!(page.cut.basis.database, self.database.id());
                    let [slot]: [_; 1] = page.answers.try_into().map_err(|_| "expected one read answer")?;
                    assert!(slot.observation.is_none());
                    let answer = ReadAnswer::complete(slot.answer)?;
                    observed.check_read(vector, query, cut, page.cut.basis.position(), answer, expected);
                }
                Operation::Evidence(Evidence::AnswerGuard { query, intervening, check }) => {
                    let page = self.database.read(&ReadRequest {
                        asks: vec![query.clone().into()], record: true, ..Default::default()
                    }).await?;
                    let [slot]: [_; 1] = page.answers.try_into().map_err(|_| "expected one recorded answer")?;
                    let guard = slot.observation.ok_or("read omitted the requested observation")?.guard();
                    self.apply(intervening).await?;
                    let mut check = check.clone();
                    check.guards.push(guard);
                    self.submit(&mut observed, &check, expected).await?;
                }
                Operation::Timeline(Timeline::Changes { after, through, selection }) => {
                    let mut follow = Follow {
                        selection: selection.clone(), after: Version(observed.receipt_position(after)), limit_commits: 1,
                    };
                    let end = Version(observed.receipt_position(through));
                    let mut rows = Vec::new();
                    while follow.after < end {
                        let Feed::Page(page) = self.database.changes(&follow).await? else {
                            return Err("change feed ended before the requested commit".into());
                        };
                        assert!(page.follows(self.database.id(), &follow));
                        assert!(page.commits.len() <= 1);
                        for group in page.commits.into_iter().take_while(|group| group.at <= end) {
                            for event in group.events {
                                let ChangeEvent::Row { change, .. } = event else { return Err("expected a row change".into()) };
                                rows.push(Change {
                                    matched: None, place: change.place, id: change.id, before: change.before, action: change.action,
                                });
                            }
                        }
                        follow.after = page.through.basis.version();
                    }
                    Observations::admitted(selection, &rows);
                    Observations::images(vector, rows, expected);
                }
                other => panic!("{} requires a native test runner: {other:?}", vector.name),
            }
        }
        Ok(())
    }
}
