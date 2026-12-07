use std::collections::VecDeque;

use prost::Message;
use crate::protocol::Subscription;
use rtdb_log::feed_key::MAX_FEED_KEY;
use rtdb_value::error::AnomalyCategory;

use super::*;

use proto::{pool_watch_ended::Cause, pool_watch_head::Head as WatchedHead, subscription_event::Event};

#[derive(Clone, PartialEq, Message)]
struct Resume {
    #[prost(message, optional, tag = "1")]
    position: Option<proto::PoolWatchPosition>,
    #[prost(message, optional, tag = "2")]
    database: Option<proto::PoolWatchDatabaseCursor>,
}

struct Subscriber {
    node: Arc<NodeHeads>,
    principal: Arc<Principal>,
    database: uuid::Uuid,
    database_id: Bytes,
    interval: proto::FeedKeyInterval,
    from: u64,
    resume: Resume,
    scope: Option<proto::ServingScope>,
    pending: VecDeque<proto::SubscriptionEvent>,
    ended: bool,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    retained: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
    signal: rtdb_cell::head_access::FeedSignal,
    catch_up: bool,
}

impl PoolWatch {
    pub(in crate::heads::route) fn serving_pool(&self) -> &str { &self.pool }

    pub(in crate::heads::route) async fn confirm_interval(
        &self, node: &NodeHeads, principal: &Principal, db: uuid::Uuid,
    ) -> Result<FeedInterval> {
        let forbidden = || denied("The feed grant does not admit this database");
        let grant = principal.workload_grant().ok_or_else(forbidden)?;
        let key = node.access.birth_feed_key(db).await?.ok_or_else(forbidden)?;
        let interval = database_interval(key);
        grant.admit_feed(node.access.cell(), self.pool.as_str(), std::slice::from_ref(&interval), rtdb_value::timestamp::Timestamp(self.wall.now().as_micros()))?;
        let target = AccessTarget::Database {
            id: *db.as_bytes(),
            birth_key: &interval.start,
            labels: &LabelCoverage::All,
        };
        grant.admit_capability(node, self.pool.as_str(), target, Right::Read, self.wall.as_ref()).await?;
        Ok(interval)
    }

    pub(in crate::heads::route) async fn subscribe(
        &self, node: Arc<NodeHeads>, principal: Arc<Principal>, request: proto::SubscribeRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Subscription> {
        let id = uuid::Uuid::from_slice(&request.database_id)
            .map_err(|_| invalid("Invalid subscription database id"))?;
        let from = request.from.as_ref().map(|cut| cut.position)
            .ok_or_else(|| invalid("Missing subscription starting cut"))?;
        let interval = self.confirm_interval(&node, &principal, id).await?;
        let signal = node.access.database_feed_signal(&self.pool, &interval.start, id)
            .ok_or_else(|| feed_unavailable("The pool change feed is unavailable"))?;
        let resume = decode_resume(&self.pool, request.resume_cursor)?;
        if resume.database.as_ref().is_some_and(|cursor| cursor.database_id != request.database_id
            || cursor.committed.as_ref().is_some_and(|committed| committed.position > from))
        {
            return Err(invalid("The subscription cursor does not match the starting cut"));
        }
        let scope = resume.database.as_ref().and_then(|cursor| cursor.head.as_ref()).and_then(|head| head.scope.clone());
        let subscriber = Subscriber {
            node, principal, database: id, database_id: request.database_id, interval: store_interval(interval), from, resume, scope,
            pending: VecDeque::new(), ended: false, memory, retained: None, signal, catch_up: true,
        };
        Ok(futures::stream::try_unfold(subscriber, |mut subscriber| async move {
            subscriber.next().await.map(|event| event.map(|event| (event, subscriber)))
        }).boxed())
    }
}

fn decode_resume(pool: &str, bytes: Bytes) -> Result<Resume> {
    let resume = Resume::decode(bytes).map_err(|_| invalid("Invalid subscription cursor"))?;
    if let Some(position) = &resume.position {
        crate::protocol::pool_watch_position(pool, position)
            .map_err(|_| invalid("Invalid subscription pool position"))?;
    }
    Ok(resume)
}

fn database_interval(start: Vec<u8>) -> FeedInterval {
    let end = if start.len() < MAX_FEED_KEY {
        let mut end = start.clone();
        end.push(0);
        Some(end)
    } else {
        start.iter().rposition(|byte| *byte < u8::MAX).map(|index| {
            let mut end = start[..=index].to_vec();
            end[index] += 1;
            end
        })
    };
    FeedInterval { start, end }
}

pub(super) fn store_interval(interval: FeedInterval) -> proto::FeedKeyInterval {
    proto::FeedKeyInterval { start: interval.start.into(), end: interval.end.map(Into::into) }
}

impl Subscriber {
    async fn next(&mut self) -> Result<Option<proto::SubscriptionEvent>> {
        let node = Arc::clone(&self.node);
        let watch = node.pool_watch.get().ok_or_else(|| feed_unavailable("The pool change feed is unavailable"))?;
        loop {
            let grant = self.principal.workload_grant().ok_or_else(|| denied("Subscribe requires a feed grant"))?;
            grant.admit_feed_change(&self.interval.start, rtdb_value::timestamp::Timestamp(watch.wall.now().as_micros()))?;
            if let Some(event) = self.pending.pop_front() {
                let target = AccessTarget::Database {
                    id: *self.database.as_bytes(),
                    birth_key: &self.interval.start,
                    labels: &LabelCoverage::All,
                };
                grant.admit_capability(node.as_ref(), watch.pool.as_str(), target, Right::Read, watch.wall.as_ref()).await?;
                return Ok(Some(event));
            }
            if self.ended {
                return Ok(None);
            }

            if !self.catch_up { self.signal.changed().await; }
            let request = proto::PoolWatchRequest {
                pool: watch.pool.as_str().to_owned(),
                intervals: vec![self.interval.clone()],
                position: self.resume.position.clone(),
                databases: Vec::new(),
            };
            let cursors = database_cursors(self.resume.database.iter().cloned().collect());
            let read = self.memory.reserve(2 * CHANGE_BYTES)?;
            let ReadPage { page, full } = match watch.poll_interval(&node, &self.principal, request, Some(self.database), &cursors).await {
                Ok(read) => read,
                Err(Reason::CursorExpired(expired)) => {
                    self.rescan(Reason::CursorExpired(expired));
                    continue;
                }
                Err(Reason::CutRetired(retired)) => {
                    self.rescan(Reason::CutRetired(retired));
                    continue;
                }
                Err(Reason::IncompleteHistory(incomplete)) => {
                    self.rescan(Reason::IncompleteHistory(incomplete));
                    continue;
                }
                Err(Reason::Forbidden(_) | Reason::Unauthorized(_)) => return Err(denied("The feed grant expired")),
                Err(_) => return Err(feed_unavailable("The pool change feed could not answer")),
            };
            self.catch_up = full;
            self.resume.position = page.position;
            if let Some(change) = page.changes.into_iter().find(|change| change.database_id == self.database_id) {
                let cursor = change.cursor.clone();
                self.changed(change);
                self.resume.database = cursor;
                if let Some(last) = self.pending.back_mut() {
                    last.resume_cursor = self.resume.encode_to_vec().into();
                }
            }
            let retained = self.resume.encoded_len()
                + self.scope.as_ref().map_or(0, Message::encoded_len)
                + self.pending.iter().map(Message::encoded_len).sum::<usize>();
            self.retained = Some(self.memory.reserve(4 * retained + self.pending.capacity() * std::mem::size_of::<proto::SubscriptionEvent>())?);
            drop(read);
        }
    }

    fn emit(&mut self, event: Event) {
        self.pending.push_back(proto::SubscriptionEvent {
            database_id: self.database_id.clone(),
            resume_cursor: Bytes::new(),
            event: Some(event),
        });
    }

    fn rescan(&mut self, reason: Reason) {
        self.ended = true;
        self.emit(Event::Rescan(proto::SubscriptionRescan {
            refusal: Some(proto::Refusal::new(reason, crate::protocol::RefusalEffect::NotApplied)),
        }));
    }

    fn changed(&mut self, change: proto::PoolWatchChange) {
        use proto::pool_watch_lifecycle::Kind;

        for event in change.lifecycle {
            if event.kind() == Kind::Restored {
                self.rescan(Reason::IncompleteHistory(Empty {}));
                return;
            }
            let Some(head) = event.head else { continue };
            if let Some(WatchedHead::Ended(ended)) = head.head {
                self.ended = true;
                match ended.cause {
                    Some(Cause::Moved(destination)) => self.emit(Event::Rescoped(proto::SubscriptionRescoped {
                        scope: None, pool: destination.pool, successor_database_id: destination.database_id,
                    })),
                    cause => {
                        let successor = match cause {
                            Some(Cause::Lost(loss)) => loss.successor.map(|destination| destination.database_id).unwrap_or_default(),
                            _ => Bytes::new(),
                        };
                        self.emit(Event::Ended(proto::SubscriptionEnded { through: head.cut, successor_database_id: successor }));
                    }
                }
                return;
            }
            if let Some(scope) = head.scope
                && head.cut.as_ref().is_some_and(|cut| cut.position >= self.from)
            {
                self.rescope(scope);
            }
        }
        if let Some(scope) = change.scope {
            self.rescope(scope);
        }
        if let Some(through) = change.committed.filter(|cut| cut.position > self.from) {
            self.from = through.position;
            let sealed = change.cursor.and_then(|cursor| cursor.last).filter(|evidence| {
                decode(evidence, None).is_ok_and(|(_, seal)| seal.is_some_and(|seal| {
                    seal.holds(Lsn(through.position)) && seal.commit.0 >= through.position
                }))
            });
            self.emit(Event::Changed(proto::SubscriptionChanged { through: Some(through), sealed }));
        }
    }

    fn rescope(&mut self, scope: proto::ServingScope) {
        if self.scope.as_ref().is_some_and(|prior| prior != &scope) {
            self.emit(Event::Rescoped(proto::SubscriptionRescoped {
                scope: Some(scope.clone()), pool: String::new(), successor_database_id: Bytes::new(),
            }));
        }
        self.scope = Some(scope);
    }
}

fn invalid(message: &str) -> Anomaly { Anomaly::incorrect("rtdb.adapter/subscription-cursor", message) }
fn denied(message: &str) -> Anomaly { Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant", message) }
fn feed_unavailable(message: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.adapter/subscription-feed", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_subscription_allows_an_idle_database_to_park() {
        use rtdb_cell::decide::Outcome;
        use rtdb_testkit::cell::{FakeStorage, SharedLog, key, node};

        use rtdb_cell::PoolLogs;
        use rtdb_store::directory::Pool;

        struct TestLogs(rtdb_log::PoolLog);
        impl PoolLogs for TestLogs {
            fn of(&self, _: &Pool) -> Result<rtdb_log::PoolLog> { Ok(self.0.clone()) }
        }

        let registers = rtdb_testkit::cell::registers();
        let storage = Arc::new(FakeStorage::default());
        let pool = Pool::new("pool");
        let host = node(&registers, &storage, vec![(pool.clone(), SharedLog::default().as_writer(key(1)))], "host", key(1));
        let Outcome::Created { db } = host.lifecycle.create("orders", rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap()
            else { panic!("expected birth") };
        assert!(matches!(host.lifecycle.wake(db, false).await.unwrap(), Outcome::Writing { .. }));
        let database_id = Bytes::copy_from_slice(db.0.as_bytes());
        let scope = host.lifecycle.serving_scope(db).await.unwrap();
        let wire_scope = proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: scope.r#ref.writer_epoch },
            pool.as_str(), host.lifecycle.cell().as_str(),
        );
        let signals = crate::heads::route::tests::fixture_heads();
        let signal = signals.access.database_feed_signal(pool.as_str(), &database_id, db.0).unwrap();
        let mut subscriber = Subscriber {
            node: NodeHeads::new(HeadAccess::new(registers, Arc::new(TestLogs(host.log.clone())), None, None, host.lifecycle.cell().clone())),
            principal: crate::heads::route::tests::reader(&["orders"]).await,
            database: db.0, database_id: database_id.clone(), interval: store_interval(database_interval(database_id.to_vec())),
            from: 0, resume: Resume::default(), scope: Some(wire_scope.clone()), pending: VecDeque::new(), ended: false,
            memory: rtdb_budget::memory::MemoryBudget::new(1 << 20), retained: None, signal, catch_up: true,
        };

        host.lifecycle.park(db).await.unwrap();
        let parked = host.db(db).head().await.unwrap();
        assert!(matches!(parked.value, Head::Cold(..)));
        assert!(host.lifecycle.version(db).is_none());
        subscriber.changed(proto::PoolWatchChange {
            database_id: database_id.clone(),
            committed: Some(proto::Cut { database_id: database_id.clone(), position: 0, time_micros: None }),
            scope: Some(wire_scope),
            ..Default::default()
        });
        assert!(!subscriber.ended);
        assert!(subscriber.pending.is_empty());

        subscriber.changed(proto::PoolWatchChange {
            database_id: database_id.clone(),
            committed: Some(proto::Cut { database_id: database_id.clone(), position: 1, time_micros: None }),
            ..Default::default()
        });
        let event = subscriber.pending.pop_front().unwrap();
        assert_eq!(event.database_id, database_id);
        assert!(matches!(event.event, Some(Event::Changed(_))));
    }

    #[test]
    fn subscription_refuses_a_position_with_retired_keeper_cursor_fields() {
        let selection = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
        let resume = Resume {
            position: Some(proto::PoolWatchPosition {
                cell: "cell".into(), pool: "pool".into(), intervals: vec![selection],
                keeper_streams: vec![proto::KeeperFeedCursor::default()], ..Default::default()
            }),
            database: None,
        };
        assert!(decode_resume("pool", resume.encode_to_vec().into()).is_err());
        assert!(decode_resume("pool", Bytes::new()).is_ok());
    }

    #[test]
    fn subscription_range_contains_one_possible_birth_key() {
        let interval = database_interval(b"orders".to_vec());
        assert!(interval.contains(b"orders"));
        assert!(!interval.contains(b"orders-1"));
        assert!(!interval.contains(b"order"));
        let interval = database_interval(vec![255; MAX_FEED_KEY]);
        assert!(interval.valid());
        assert!(interval.contains(&vec![255; MAX_FEED_KEY]));
        assert!(!interval.contains(&vec![255; MAX_FEED_KEY - 1]));
    }
}
