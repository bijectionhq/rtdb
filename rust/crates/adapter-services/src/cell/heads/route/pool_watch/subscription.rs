use std::collections::VecDeque;

use prost::Message;
use crate::protocol::decode::cell::DecodedWatchPosition;
use crate::protocol::{errors::unusable_cursor, renewed::RENEWAL_PATIENCE};
use crate::protocol::{Outcome, Subscription, watch_bytes_refusal, watch_subscription_refusal};
use rtdb_pool_feed::{COMMIT_WAIT, HEAD_READ_PERIOD, HeadReads};
use rtdb_domain::birth::MAX_FEED_KEY;

use super::*;
use super::head_reads::HeadRead;
use bijection_effects::Tick;
use rtdb_storage_encoding::coord::Version;

use proto::{pool_watch_ended::Cause, pool_watch_head::Head as WatchedHead, subscription_event::Event};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opening;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod subscription_step;

#[derive(Clone, PartialEq, Message)]
struct Resume {
    #[prost(message, optional, tag = "1")]
    position: Option<proto::PoolWatchPosition>,
    #[prost(message, optional, tag = "2")]
    database: Option<proto::PoolWatchDatabaseCursor>,
}

impl Resume {
    fn encode_for_session(&self) -> Outcome<Bytes> {
        if self.encoded_len() > crate::protocol::watch::watch_resume_bytes() {
            return Err(watch_bytes_refusal());
        }
        Ok(self.encode_to_vec().into())
    }
}

struct Subscriber {
    node: Arc<NodeHeads>,
    principal: Arc<Principal>,
    database: uuid::Uuid,
    database_id: Bytes,
    interval: FeedInterval,
    reported: opening::Reported,
    resume: Resume,
    prior: Option<DecodedWatchPosition>,
    scope: Option<proto::ServingScope>,
    pending: VecDeque<proto::SubscriptionEvent>,
    ended: bool,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    retained: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
    catch_up: bool,
    /// When this node next reads the database's head itself.
    head_due: Tick,
    heads: HeadReads,
    /// The starting cut and the reported ends are versions. The feed, the head and the resume cursor name log positions.
    line: Option<FrameCoordinates>,
}

impl PoolWatch {
    pub(in crate::cell::heads::route) fn serving_pool(&self) -> &str { &self.pool }

    pub(in crate::cell::heads::route) async fn confirm_database(
        &self, node: &NodeHeads, principal: &Principal, db: uuid::Uuid,
    ) -> Result<(AdmittedDatabase, FeedInterval)> {
        let (admitted, key) = self.member_birth_key(node, principal, db).await?
            .ok_or_else(|| denied("The capability does not admit this database"))?;
        Ok((admitted, self.confirm_key(node, principal, db, key)?))
    }

    /// The birth key of `db`, read only for the caller's proved tenant member.
    pub(super) async fn member_birth_key(&self, node: &NodeHeads, principal: &Principal, db: uuid::Uuid) -> Result<Option<(AdmittedDatabase, Vec<u8>)>> {
        node.access.admitted_birth_feed_key(db, principal.tenant_member()).await
    }

    /// Mints the release of one sealed page of `db` from the caller's chain, admitted for Read on the database's birth
    /// in this pool at the current root observation. `patience` is how long the page waits for the provider of the account.
    pub(in crate::cell::heads::route) async fn release_sealed_page(
        &self, node: &NodeHeads, principal: &Principal, db: uuid::Uuid, patience: Duration,
    ) -> Result<()> {
        let forbidden = || denied("The capability does not admit this database");
        let (_, key) = self.member_birth_key(node, principal, db).await?.ok_or_else(forbidden)?;
        let renewed = Renewed::within(principal, patience, self.monotonic.as_ref(), self.wall.as_ref()).await?;
        self.release_birth(node, renewed, db, key)
    }

    fn release_birth(
        &self, node: &NodeHeads, renewed: Renewed<'_>, db: uuid::Uuid, key: Vec<u8>,
    ) -> Result<()> {
        let forbidden = || denied("The capability does not admit this database");
        let capability = renewed.role_session().ok_or_else(forbidden)?;
        // The permit below judges the right.
        if !matches!(pool_reach(true, Some(self.held(node, capability, Some(true)))), PoolReach::Served) {
            return Err(forbidden());
        }
        let (sampled, now) = (self.monotonic.now(), self.wall.now());
        capability.authorize_database(&self.pool, *db.as_bytes(), &key, &rtdb_domain::tenant::KeyGrants::NONE,
            rtdb_trust::rights::RightSet::only(Right::Read), now)?
            .check_page(capability, sampled, now)
    }

    /// The birth key of `db` if the caller may read the database: its audience admits the caller's proved member, and the
    /// capability holds Read on its birth in this pool. The head answers, a database subscription and a database that a
    /// pool feed follows by id all take this one decision. It does not say whether the database serves in this pool.
    pub(super) async fn covered_birth(&self, node: &NodeHeads, principal: &Principal, db: uuid::Uuid) -> Result<Option<Vec<u8>>> {
        let Some((_, key)) = self.member_birth_key(node, principal, db).await? else { return Ok(None) };
        Ok(self.covered_key(node, principal, db, key)?.map(|interval| interval.start))
    }

    fn confirm_key(
        &self, node: &NodeHeads, principal: &Principal, db: uuid::Uuid, key: Vec<u8>,
    ) -> Result<FeedInterval> {
        self.covered_key(node, principal, db, key)?
            .ok_or_else(|| denied("The capability does not admit this database"))
    }

    fn covered_key(
        &self, node: &NodeHeads, principal: &Principal, db: uuid::Uuid, key: Vec<u8>,
    ) -> Result<Option<FeedInterval>> {
        let Some(capability) = principal.role_session() else { return Ok(None) };
        let interval = database_interval(key);
        let target = AccessTarget::Database {
            id: *db.as_bytes(),
            birth_key: &interval.start,
        };
        let reads = capability.rights_on(target, self.wall.now()).map(|rights| rights.contains(Right::Read));
        match pool_reach(true, Some(self.held(node, capability, pool_watch_step::read_grant(&reads)))) {
            PoolReach::Served => Ok(Some(interval)),
            PoolReach::Unjudged => reads.map(|_| None),
            PoolReach::Forbidden | PoolReach::NotThisPool => Ok(None),
        }
    }

    pub(in crate::cell::heads::route) async fn subscribe(
        &self, node: Arc<NodeHeads>, principal: Arc<Principal>, request: proto::SubscribeRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Subscription> {
        let id = uuid::Uuid::from_slice(&request.database_id)
            .map_err(|_| invalid("Invalid subscription database id"))?;
        let from = subscription_step::starting_position(request.from.as_ref().map(told))
            .ok_or_else(|| invalid("Missing subscription starting cut"))?;
        let (_, interval) = self.confirm_database(&node, &principal, id).await?;
        node.access.pool_feed(&self.pool)
            .ok_or_else(|| feed_unavailable("The pool change feed is unavailable"))?;
        let resume = Resume::decode(request.resume_cursor).map_err(|_| unusable_cursor("Invalid subscription cursor"))?;
        let prior = resume.position.as_ref().map(|position| DecodedWatchPosition::decode(&self.pool, position))
            .transpose().map_err(|_| unusable_cursor("Invalid subscription pool position"))?;
        let binding = resume.database.as_ref().map(|cursor| (
            cursor_in_scope(cursor, node.access.cell(), &self.pool), cursor_matches(cursor, &request.database_id, from),
        ));
        if !subscription_step::valid_resume(binding) {
            return Err(unusable_cursor("The subscription cursor does not match the starting cut"));
        }
        let scope = resume.database.as_ref().and_then(|cursor| cursor.head.as_ref()).and_then(|head| head.scope.clone());
        let subscriber = Subscriber {
            node, principal, database: id, database_id: request.database_id, interval, reported: opening::Reported::starting_at(from), resume, prior, scope,
            pending: VecDeque::new(), ended: false, memory, retained: None, catch_up: true,
            head_due: self.monotonic.now().saturating_add(HEAD_READ_PERIOD), heads: HeadReads::new(), line: None,
        };
        Ok(futures::stream::try_unfold(subscriber, |mut subscriber| async move {
            subscriber.next().await.map(|event| event.map(|event| (event, subscriber)))
        }).boxed())
    }
}

fn cursor_matches(cursor: &proto::PoolWatchDatabaseCursor, database: &Bytes, from: u64) -> bool {
    let committed = cursor.committed.as_ref().map(|committed| committed.told().ok().map(|committed| committed.position));
    subscription_step::cursor_matches(cursor.database_id == *database, committed, from)
}

fn database_interval(start: Vec<u8>) -> FeedInterval {
    let end = subscription_step::interval_end(&start, MAX_FEED_KEY);
    FeedInterval { start, end }
}

pub(super) fn store_interval(interval: FeedInterval) -> proto::FeedKeyInterval {
    proto::FeedKeyInterval { start: interval.start.into(), end: interval.end.map(Into::into) }
}

impl Subscriber {
    async fn next(&mut self) -> Outcome<Option<proto::SubscriptionEvent>> {
        let node = Arc::clone(&self.node);
        let watch = node.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        loop {
            let capability = self.principal.role_session().ok_or(Reason::Forbidden(Empty {}))?;
            let target = AccessTarget::Database {
                id: *self.database.as_bytes(),
                birth_key: &self.interval.start,
            };
            if !capability.rights_on(target, watch.wall.now()).map_err(|error| watch_subscription_refusal(&error))?.contains(Right::Read) {
                return Err(Reason::Forbidden(Empty {}));
            }
            if let Some(event) = self.pending.pop_front() {
                watch.release_sealed_page(&node, &self.principal, self.database, RENEWAL_PATIENCE).await
                    .map_err(|error| watch_subscription_refusal(&error))?;
                return Ok(Some(event));
            }
            if self.ended {
                return Ok(None);
            }

            if !self.catch_up {
                self.await_commit(&node, watch).await.map_err(|error| watch_subscription_refusal(&error))?;
            }
            let born_here = |_: &rtdb_cell_registers::records::Pool, birth_key: &[u8]| Ok(birth_key == self.interval.start);
            let admits = |access: &rtdb_history::attachment::access::AttachmentAccess| access.admits(self.principal.tenant_member());
            match node.access.moved_from(watch.serving_pool(), self.database, admits, born_here).await {
                Ok(Some(route)) => {
                    self.ended = true;
                    self.emit(Event::Rescoped(proto::SubscriptionRescoped {
                        scope: None, pool: route.pool.to_string(), successor_database_id: self.database_id.clone(),
                    }));
                    continue;
                }
                Ok(None) => {}
                Err(error) if error.code == rtdb_cell_registers::errors::MOVE_IN_FLIGHT => {}
                Err(error) => return Err(watch_subscription_refusal(&error)),
            }
            // A read without a sampled position starts at the feed's tail, past whatever committed since `from`.
            let opening = self.prior.as_ref().is_none_or(|prior| prior.cursor.is_none());
            let request = PoolWatchSelection {
                pool: rtdb_cell_registers::records::Pool::new(watch.pool.clone()),
                intervals: vec![self.interval.clone()],
                prior: self.prior.take(),
            };
            let cursors = database_cursors(self.resume.database.iter().cloned().collect());
            let read = self.memory.reserve(2 * CHANGE_BYTES).map_err(|_| watch_bytes_refusal())?;
            let ReadPage { page, full, position, first, .. } = match watch.poll_interval(&node, &self.principal, request, Some(self.database), &cursors).await {
                Ok(read) => read,
                Err(Reason::CutRetired(retired)) => {
                    self.rescan(Reason::CutRetired(retired));
                    continue;
                }
                Err(Reason::IncompleteHistory(incomplete)) => {
                    self.rescan(Reason::IncompleteHistory(incomplete));
                    continue;
                }
                Err(reason) => return Err(forbidden(reason)),
            };
            self.catch_up = full;
            self.resume.position = page.position;
            self.prior = Some(DecodedWatchPosition {
                cell: rtdb_cell_registers::records::Cell::new(node.access.cell()),
                intervals: vec![self.interval.clone()],
                cursor: Some(position),
            });
            if let Some(change) = page.changes.into_iter().find(|change| change.database_id == self.database_id) {
                self.read_line(&node, watch).await?;
                self.take(change)?;
            }
            // The round follows the sampled tail, so a commit lies at or below its end or after the sample.
            // Only the last event carries the cursor: an earlier one would resume past an unreported end.
            if opening && !self.ended {
                let head = node.access.read_feed_head(watch.serving_pool(), self.database).await
                    .map_err(|error| watch_subscription_refusal(&error))?.ok_or(Reason::Unavailable(Empty {}))?;
                self.read_line(&node, watch).await?;
                self.opened(&head)?;
            }
            self.stamp(first)?;
            self.retain()?;
            drop(read);
            if !self.ended {
                self.read_head(&node, watch).await?;
            }
        }
    }

    /// Learns the database's version line, once. It stays unknown while the database has committed nothing of its own.
    async fn read_line(&mut self, node: &NodeHeads, watch: &PoolWatch) -> Outcome<()> {
        if self.line.is_some() { return Ok(()); }
        let Some(line) = node.access.version_line(watch.serving_pool(), self.database, node.seal_history.get()).await
            .map_err(|error| watch_subscription_refusal(&error))? else { return Ok(()) };
        self.line = Some(line);
        self.validate_line()
    }

    fn validate_line(&self) -> Outcome<()> {
        let version = self.resume.database.as_ref().and_then(|cursor| cursor.committed.as_ref())
            .map(|cut| self.version(told(cut)?)).transpose()?;
        if !subscription_step::line_accepts(version, self.reported.position()) {
            return Err(watch_subscription_refusal(&unusable_cursor("The subscription cursor does not match the starting cut")));
        }
        Ok(())
    }

    /// The version at log position `at`. A position that no line is known for ends the subscription, which resumes from its
    /// last event: passing over it would keep the commit from the subscriber.
    fn version(&self, at: u64) -> Outcome<u64> {
        let line = self.line.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        line.version(Lsn(at)).map(|version| version.0).map_err(|error| watch_subscription_refusal(&error))
    }

    /// `cut` of a head or a feed entry, by its version.
    fn cut(&self, cut: proto::Cut) -> Outcome<proto::Cut> {
        Ok(proto::Cut { position: Some(self.version(told(&cut)?)?), ..cut })
    }

    /// Moves the subscription's cursor over `change` and queues its events.
    fn take(&mut self, change: proto::PoolWatchChange) -> Outcome<()> {
        let cursor = change.cursor.clone();
        self.changed(change)?;
        self.resume.database = cursor;
        Ok(())
    }

    /// Gives the last queued event the subscription's cursor.
    fn stamp(&mut self, first: Option<proto::refusal::feed_item_position::Cell>) -> Outcome<()> {
        if let Some(last) = self.pending.back_mut() {
            let limit = crate::protocol::watch::watch_resume_bytes();
            if let Some(item) = subscription_step::oversized_item(self.resume.encoded_len(), limit, first) {
                return Err(cell_item_bytes_refusal(item, limit));
            }
            last.resume_cursor = self.resume.encode_for_session()?;
        }
        Ok(())
    }

    fn retain(&mut self) -> Outcome<()> {
        let retained = self.resume.encoded_len()
            + self.scope.as_ref().map_or(0, Message::encoded_len)
            + self.pending.iter().map(Message::encoded_len).sum::<usize>();
        let charge = subscription_step::retained_charge(
            retained, self.pending.capacity(), std::mem::size_of::<proto::SubscriptionEvent>(),
        ).ok_or_else(watch_bytes_refusal)?;
        self.retained = Some(self.memory.reserve(charge).map_err(|_| watch_bytes_refusal())?);
        Ok(())
    }

    /// Once every [`HEAD_READ_PERIOD`], reads the database's head and delivers from the log what the feed did not.
    /// An advance still undelivered one period after it was seen ends the subscription with a rescan. A head that two reads
    /// in a row could not give ends it with their refusal.
    async fn read_head(&mut self, node: &NodeHeads, watch: &PoolWatch) -> Outcome<()> {
        let now = watch.monotonic.now();
        if now < self.head_due { return Ok(()); }
        self.head_due = now.saturating_add(HEAD_READ_PERIOD);
        let target = AccessTarget::FeedOf { id: *self.database.as_bytes(), birth_key: &self.interval.start };
        let capability = watch.admit(node, &self.principal, &watch.pool, target).map_err(forbidden)?;
        let head = node.access.read_feed_head(&watch.pool, self.database).await.map_err(|error| watch_subscription_refusal(&error));
        let (change, unread) = subscription_step::head_answer(head, Reason::Unavailable(Empty {}));
        if change.is_some() { self.read_line(node, watch).await?; }
        let from = self.head_start();
        let reserved = self.memory.reserve(2 * CHANGE_BYTES).map_err(|_| watch_bytes_refusal())?;
        let cursors = database_cursors(self.resume.database.iter().cloned().collect());
        let mut changes = PageChanges::default();
        let reader = super::FeedReader {
            node, principal: &self.principal, capability: &capability, ranges: std::slice::from_ref(&self.interval),
        };
        let read = HeadRead { reader, database: self.database, from, by_id: false };
        let settled = watch.settle_head(&read, change, &mut self.heads, &cursors, &mut changes).await;
        let result = self.accept_head(settled, unread, changes);
        drop(reserved);
        result
    }

    // Every position of the log lies above a starting cut in the history the database began with.
    fn head_start(&self) -> u64 {
        let known = self.line.and_then(|line| line.lsn(Version(self.reported.position())));
        subscription_step::log_start(known.map(|at| at.0))
    }

    fn accept_head(&mut self, settled: Outcome<()>, unread: Option<Reason>, mut changes: PageChanges) -> Outcome<()> {
        if !self.head_settled(settled, unread)? { return Ok(()); }
        if let Some(change) = changes.by_database.remove(&self.database_id) {
            self.take(change.value)?;
            self.stamp(changes.first)?;
            self.retain()?;
        }
        Ok(())
    }

    /// Whether the subscription goes on after its head was read and settled.
    fn head_settled(&mut self, settled: Outcome<()>, unread: Option<Reason>) -> Outcome<bool> {
        match settled {
            Ok(()) => {}
            Err(Reason::IncompleteHistory(incomplete)) => {
                self.rescan(Reason::IncompleteHistory(incomplete));
                return Ok(false);
            }
            Err(reason) => return Err(forbidden(reason)),
        }
        // No register answered for a whole period, and an event of a subscription carries no claim of completeness.
        // The subscriber resumes from its last event, so what is still queued is not lost.
        let repeated = unread.as_ref().map(|_| self.heads.unread()) == Some(true);
        match subscription_step::repeated_refusal(unread, repeated) {
            Some(reason) => Err(forbidden(reason)),
            None => Ok(true),
        }
    }

    /// Waits, bounded, until a keeper names a commit of the database or its head is due to be read. The feed position moves past
    /// the commits of other databases meanwhile, so it stays in reach of what the keepers still hold.
    /// The answer only paces the subscriber: it reads the head once that is due, whatever the keepers said, so none can hide
    /// a commit by naming none. Dropping the subscription stream cancels the wait.
    async fn await_commit(&mut self, node: &NodeHeads, watch: &PoolWatch) -> Result<()> {
        let feed = node.access.pool_feed(watch.serving_pool())
            .ok_or_else(|| feed_unavailable("The pool change feed is unavailable"))?;
        let Some(position) = self.prior.as_mut().and_then(|prior| prior.cursor.as_mut()) else { return Ok(()) };
        let selection = FeedSelection::Database(self.database);
        tokio::select! {
            biased;
            () = watch.monotonic.sleep_until(self.head_due) => Ok(()),
            waited = feed.await_commit(&selection, position, COMMIT_WAIT) => waited.map(drop).map_err(feed_wait_error),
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
            refusal: Some(proto::Refusal::for_verb(Verb::PoolWatch, reason, true)),
        }));
    }

    /// Reports what committed between the starting cut and the feed position the subscription opened at, from the `head` that was
    /// read after that position.
    fn opened(&mut self, head: &FeedChange) -> Outcome<()> {
        if let FeedChangeKind::Ended(_) = head.kind {
            let event = proto::PoolWatchLifecycle { head: Some(wire_head(head)?), ..Default::default() };
            return self.lifecycle_ends(event).map(drop);
        }
        self.committed(Some(proto::Cut {
            database_id: self.database_id.clone(), position: Some(head.through.0), time_micros: None,
        }))
    }

    fn changed(&mut self, change: proto::PoolWatchChange) -> Outcome<()> {
        for event in change.lifecycle {
            if self.lifecycle_ends(event)? { return Ok(()); }
        }
        if let Some(scope) = change.scope {
            self.rescope(scope);
        }
        self.committed(change.committed)
    }

    /// Reports one event of the database's life, and answers whether the subscription ends with it.
    fn lifecycle_ends(&mut self, event: proto::PoolWatchLifecycle) -> Outcome<bool> {
        let restored = event.kind() == proto::pool_watch_lifecycle::Kind::Restored;
        let head = match subscription_step::lifecycle_head(restored, event.head) {
            Ok(Some(head)) => head,
            Ok(None) => return Ok(false),
            Err(()) => {
                self.rescan(Reason::IncompleteHistory(Empty {}));
                return Ok(true);
            }
        };
        self.lifecycle_change(head)
    }

    fn lifecycle_change(&mut self, head: proto::PoolWatchHead) -> Outcome<bool> {
        if let Some(WatchedHead::Ended(ended)) = head.head {
            let through = head.cut.map(|cut| self.cut(cut)).transpose()?;
            self.ended = true;
            self.emit(Event::Ended(proto::SubscriptionEnded { through, successor_database_id: successor(ended.cause) }));
            return Ok(true);
        }
        if let Some((scope, cut)) = head.scope.zip(head.cut) {
            self.lifecycle_scope(scope, cut)?;
        }
        Ok(false)
    }

    fn lifecycle_scope(&mut self, scope: proto::ServingScope, cut: proto::Cut) -> Outcome<()> {
        let version = self.line.as_ref().map(|_| self.version(told(&cut)?)).transpose()?;
        if subscription_step::scope_current(version, self.reported.position()) {
            self.rescope(scope);
        }
        Ok(())
    }

    /// Reports what `committed` adds. A log without a record has only the history that the database began with.
    fn committed(&mut self, committed: Option<proto::Cut>) -> Outcome<()> {
        let Some(committed) = committed else { return Ok(()) };
        if !subscription_step::holds_records(told(&committed)?) { return Ok(()); }
        let through = self.cut(committed)?;
        if self.reported.report(told(&through)?).is_some() {
            self.emit(Event::Changed(proto::SubscriptionChanged { through: Some(through), ..Default::default() }));
        }
        Ok(())
    }

    fn rescope(&mut self, scope: proto::ServingScope) {
        if subscription_step::scope_moved(self.scope.as_ref().map(|prior| *prior == scope)) {
            self.emit(Event::Rescoped(proto::SubscriptionRescoped {
                scope: Some(scope.clone()), pool: String::new(), successor_database_id: Bytes::new(),
            }));
        }
        self.scope = Some(scope);
    }
}

/// The database that goes on from one that was lost.
fn successor(cause: Option<Cause>) -> Bytes {
    match cause {
        Some(Cause::Lost(loss)) => loss.successor.map(|destination| destination.database_id).unwrap_or_default(),
        _ => Bytes::new(),
    }
}

/// The position of a cut that this node made or the resume cursor brought. Without it the subscription ends, and is never at zero.
fn told(cut: &proto::Cut) -> Outcome<u64> { cut.told().map(|cut| cut.position).map_err(|_| Reason::IncompleteHistory(Empty {})) }

/// A subscriber whose grant lapsed is told it may not read, not that it is unknown.
fn forbidden(reason: Reason) -> Reason {
    if matches!(reason, Reason::Unauthorized(_)) { Reason::Forbidden(Empty {}) } else { reason }
}

fn feed_wait_error(error: FeedPollError) -> Anomaly {
    use StorageRefusal::{Invalid, Transient, Unauthorized};
    match error {
        FeedPollError::KeeperRefused(refused @ (Unauthorized | Invalid | Transient)) => refused.anomaly(),
        FeedPollError::Unread(error) => error,
        FeedPollError::KeeperRefused(_) => feed_unavailable("The pool change feed could not answer"),
    }
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::protocol::errors::SUBSCRIPTION_CURSOR, message) }
fn denied(message: &str) -> Anomaly { Anomaly::from_code(rtdb_trust::errors::WORKLOAD_GRANT, message) }
fn feed_unavailable(message: &str) -> Anomaly {
    Anomaly::from_code(crate::protocol::errors::SUBSCRIPTION_FEED, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_watch_reports_definite_keeper_wait_refusals() {
        use crate::protocol::watch_subscription_refusal;
        use rtdb_value::error::Retry;

        for (refused, expected) in [
            (StorageRefusal::Unauthorized, Reason::Forbidden(Empty {})),
            (StorageRefusal::Invalid, Reason::Internal(Empty {})),
        ] {
            let error = feed_wait_error(FeedPollError::KeeperRefused(refused));
            assert_eq!(error.retry(), Retry::Never);
            assert_eq!(watch_subscription_refusal(&error), expected);
        }
    }

    #[test]
    fn a_subscription_only_emits_resume_tokens_that_fit_its_next_request() {
        let bound = crate::protocol::watch::watch_resume_bytes();
        let mut resume = Resume {
            position: Some(proto::PoolWatchPosition {
                feed_position: Bytes::from(vec![1; bound - 32]), ..Default::default()
            }),
            database: None,
        };
        let token = resume.encode_for_session().unwrap();
        assert!(token.len() > 64 << 10);
        assert_eq!(Resume::decode(token).unwrap(), resume);
        resume.position.as_mut().unwrap().feed_position = Bytes::from(vec![1; bound]);
        assert!(resume.encode_for_session().is_err());
    }

    #[tokio::test]
    async fn a_subscription_reports_a_commit_by_its_version_and_none_before_the_first_record() {
        use crate::cell::heads::route::test_fixtures::{Fixture, reader};
        let database = uuid::Uuid::from_u128(5);
        let database_id = Bytes::copy_from_slice(database.as_bytes());
        let mut subscriber = Subscriber {
            node: Arc::clone(&Fixture::new().heads), principal: reader(&["orders"]).await,
            database, database_id: database_id.clone(), interval: database_interval(database_id.to_vec()),
            reported: opening::Reported::starting_at(0), resume: Resume::default(), prior: None, scope: None, pending: VecDeque::new(), ended: false,
            memory: rtdb_budget::memory::MemoryBudget::new(1 << 20), retained: None, catch_up: true,
            head_due: rtdb_effects::system::monotonic().now(), heads: HeadReads::new(), line: Some(FrameCoordinates::default()),
        };
        let committed = |position| proto::PoolWatchChange {
            database_id: database_id.clone(),
            committed: Some(proto::Cut { database_id: database_id.clone(), position: Some(position), time_micros: None }),
            ..Default::default()
        };
        let mut told = |subscriber: &mut Subscriber| match subscriber.pending.pop_front().map(|event| event.event) {
            None => None,
            Some(Some(Event::Changed(changed))) => changed.through.unwrap().position,
            Some(other) => panic!("expected a change, not {other:?}"),
        };
        subscriber.changed(committed(0)).unwrap();
        assert_eq!(told(&mut subscriber), None);
        subscriber.changed(committed(1)).unwrap();
        assert_eq!(told(&mut subscriber), Some(1));
        subscriber.changed(committed(1)).unwrap();
        assert_eq!(told(&mut subscriber), None, "one advance is told once");

        // The same feed on a database restored at version 40: its position 2 is version 42, which passes a reader at 41.
        subscriber.line = Some(FrameCoordinates::aligned(40));
        subscriber.reported = opening::Reported::starting_at(41);
        subscriber.changed(committed(1)).unwrap();
        assert_eq!(told(&mut subscriber), None, "the reader holds version 41");
        subscriber.changed(committed(2)).unwrap();
        assert_eq!(told(&mut subscriber), Some(42));

        subscriber.line = None;
        subscriber.changed(committed(0)).unwrap();
        assert_eq!(told(&mut subscriber), None, "a database that never committed reports nothing");
        assert!(matches!(subscriber.changed(committed(3)), Err(Reason::Unavailable(_))), "a commit is never passed over");
        assert!(!subscriber.ended);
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
