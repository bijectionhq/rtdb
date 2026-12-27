//! One hosted database under one authority.
use std::{collections::VecDeque, future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_effects::Tick;
use bytes::Bytes;
use futures::{FutureExt, stream};
use parking_lot::Mutex;
use rtdb_adapter_api::{data::v1 as proto, evidence::request::DecisionRequest, requirement::REQUIRE_HEADER, status, typed};
use rtdb_client_api::{
    Database, Decision, Feed, Follow, InterestSource, InterestStream, JoinRequest, JoinedPage, Pin, ReadAt, ReadPage, ReadRequest, Schema,
    SchemaError, SchemaStatus, SubmitError, Verify, require_log, schema,
};
use rtdb_domain::names::PoolName;
use rtdb_client_api::RaisedFloor;
use rtdb_typed_model::{query::join_read::JOIN_FEATURE, read::UNWITNESSED_READ_FEATURE, submit::Submit};
use {rtdb_value::{coord::{Cut, DatabaseId, SpeculativeGeneration, TimedCut, Version}, error::{Anomaly, IncorrectKind, Kind, OutcomeEffect, UnsupportedKind}, timestamp::Timestamp}, rtdb_domain::table_versions::VersionExpectation};
use rtdb_wire::grpc::pool::target_database;
use tonic::{Request, Streaming, metadata::MetadataValue};

use self::database_w40_step::Judge;
use crate::{
    Capabilities, DatabaseSession, EffectiveCapabilities, answers::{self, malformed}, connections::{Connections, Lane},
    credentials::{self, Credentials}, evidence::HandleEvidence, feed::{Commands, Heard, LiveFeed, Opening, SharedFeed}, footprint::Footprint, hedge::Copied,
    retry::{self, Next, Sends, Told},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_w40_step;
mod evidenced;
pub use evidenced::EraseProgress;

/// Feeds between two calls of their followers.
const IDLE_FEEDS: usize = 16;

/// Which database, and as whom.
pub struct HostedConfig {
    pub id: DatabaseId,
    pub name: String,
    pub credentials: Arc<dyn Credentials>,
    /// How long one send may take. It does not bound the wait of a feed for the next commit.
    pub patience: Duration,
    pub binding: Binding,
    /// What each process that relays or serves a call has to have. One that lacks a feature refuses the call before the work.
    pub requires: Capabilities,
    /// By what the evidence of the database is judged. With it a decision without a valid record is `Unknown`, a read can ask for
    /// a verified cut, and the calls whose answer is evidence work. Without it the client trusts the server that TLS authenticated.
    pub evidence: Option<HandleEvidence>,
}

/// What the answers of a handle are held to beyond the database. The default holds them to nothing more.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Binding {
    /// The one writer that may answer, by its epoch. Another one refuses every submission, read, feed and raised floor, and the
    /// caller makes a new handle. A pin goes to whichever writer serves, because its request names none.
    pub writer_epoch: Option<u64>,
    /// The one pool that may answer: the one whose signer the caller admitted. A database that has moved out of it is refused.
    pub pool: Option<PoolName>,
}

/// A place in the order that a writer has announced and not yet made durable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpeculativeCut {
    pub position: Version,
    pub generation: SpeculativeGeneration,
}

/// A database that a cell serves.
///
/// Submissions of one handle that meet are decided in the order in which they were made, and the others are in flight together.
/// Two handles of one database have no order between them.
pub struct HostedDatabase {
    pub(crate) connections: Arc<Connections>,
    pub(crate) config: HostedConfig,
    pub(crate) session: DatabaseSession,
    idle: IdleFeeds,
    login: Option<crate::admin::Login>,
}

/// Open feeds whose followers have a page and will ask for the next one. The oldest makes room.
struct IdleFeeds(Mutex<VecDeque<LiveFeed>>);

impl IdleFeeds {
    fn take(&self, follow: &Follow) -> Option<LiveFeed> {
        let mut feeds = self.0.lock();
        let at = feeds.iter().position(|feed| feed.serves(follow))?;
        feeds.remove(at)
    }

    fn keep(&self, feed: LiveFeed) {
        let mut feeds = self.0.lock();
        if database_w40_step::makes_room(feeds.len(), IDLE_FEEDS) { feeds.pop_front(); }
        feeds.push_back(feed);
    }
}

/// The feed of one wait. A wait that is given up leaves it for the next one, because no reply was lost.
struct Followed<'a> {
    idle: &'a IdleFeeds,
    feed: Option<LiveFeed>,
}

impl Drop for Followed<'_> {
    fn drop(&mut self) {
        if let Some(feed) = self.feed.take() { self.idle.keep(feed); }
    }
}

impl HostedDatabase {
    pub fn new(connections: Arc<Connections>, config: HostedConfig) -> Self {
        Self { session: DatabaseSession::new(config.id), connections, config, idle: IdleFeeds(Mutex::default()), login: None }
    }

    /// Use the same configured account for every data call, including stream registration.
    pub fn with_login(mut self, login: crate::admin::Login) -> Self {
        self.login = Some(login);
        self
    }

    pub(crate) fn id_bytes(&self) -> Bytes { Bytes::copy_from_slice(&self.config.id.0) }

    fn now(&self) -> Tick { self.connections.effects.clock.now() }

    fn address<T>(&self, request: &mut Request<T>) {
        self.route(request);
        if let Some(names) = self.config.requires.header() { request.metadata_mut().append(REQUIRE_HEADER, names.clone()); }
    }

    fn route<T>(&self, request: &mut Request<T>) {
        if let Some(login) = &self.login { login.admit(request); }
        target_database(request, self.session.target(), self.config.binding.pool.as_ref());
    }

    pub(crate) async fn admitted<T>(&self, message: T) -> Result<Request<T>, Anomaly> {
        let chain = self.config.credentials.chain().await?;
        let mut request = Request::new(message);
        credentials::admit(&mut request, chain.as_ref());
        self.address(&mut request);
        Ok(request)
    }

    pub(crate) async fn in_time<T>(&self, call: impl Future<Output = Result<T, Anomaly>>) -> Result<T, Anomaly> {
        tokio::select! {
            biased;
            answer = call => answer,
            () = self.connections.effects.clock.sleep(self.config.patience) => Err(answers::unanswered()),
        }
    }

    /// A call that has the same effect however often it is sent.
    pub(crate) async fn repeated<T, F>(&self, send: impl Fn() -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        self.session.repeated(&self.connections.effects, send).await
    }

    /// The features of the process that answers this call. Another one can have others, so a caller that relies on a feature names
    /// it in [`HostedConfig::requires`]. This tells beforehand what a cell lacks: see [`Capabilities::missing`].
    pub async fn capabilities(&self) -> Result<Capabilities, Anomaly> {
        Capabilities::new(self.offered().await?.features).map_err(|_| malformed())
    }

    /// What the credentials of this handle may do in the cell. A host that needs more does not serve: a read under too narrow a
    /// scope leaves rows out without an error.
    pub async fn caller(&self) -> Result<EffectiveCapabilities, Anomaly> {
        EffectiveCapabilities::told(self.offered().await?.caller)
    }

    async fn offered(&self) -> Result<proto::Capabilities, Anomaly> {
        self.repeated(|| self.in_time(async {
            let chain = self.config.credentials.chain().await?;
            let mut request = Request::new(proto::Empty {});
            credentials::admit(&mut request, chain.as_ref());
            // It requires nothing, or a cell that lacks a feature could not say so.
            self.route(&mut request);
            let mut client = self.connections.call(self.connections.turn());
            Ok(client.capabilities(request).await.map_err(answers::failed)?.into_inner())
        })).await
    }

    /// Who verifies the page of a read, if it asks for that. Every record that a client verifies is by a certified writer.
    fn page_evidence(&self, verify: Verify) -> Result<Option<&HandleEvidence>, Anomaly> {
        match database_w40_step::judge(verify != Verify::No, self.config.evidence.is_some()) {
            Judge::Nobody => Ok(None),
            Judge::Handle => Ok(self.config.evidence.as_ref()),
            Judge::Missing => Err(Anomaly::from_code(
                Kind::Unsupported(UnsupportedKind::Unsupported).code(), "The client holds no authority to verify a cut by",
            )),
        }
    }

    /// What every read says beside its question.
    fn read_message(&self, at: ReadAt, expected: Option<&VersionExpectation>, verify: Verify) -> proto::ReadRequest {
        let verify = verify != Verify::No;
        proto::ReadRequest {
            identity: Some(proto::read_request::Identity::of(Some(self.id_bytes()))), selector: answers::selector(at).to_wire(),
            database: self.config.name.clone(), writer_epoch: self.config.binding.writer_epoch,
            expect_versions: expected.map(typed::table_versions::expectation_to_wire),
            require_cut_evidence: verify, signed_cut: verify.then(proto::SignedCutRequest::default),
            ..Default::default()
        }
    }

    /// Sends a read until it is answered or refused. `admit` says what the page answers.
    async fn read_page<T: Send>(
        &self, at: ReadAt, expected: Option<&VersionExpectation>, message: &proto::ReadRequest,
        admit: impl Fn(&proto::ReadPage) -> Result<T, Anomaly> + Send + Sync,
    ) -> Result<T, Anomaly> {
        // Only an answer that cannot change is asked for twice, and only by a read that writes nothing.
        let twice = database_w40_step::asks_twice(matches!(at, ReadAt::Exact(_)), message.record_answers);
        let once = |lane| self.read_once(expected, message, lane, &admit);
        let send = || async {
            let lane = self.connections.turn();
            if !twice { return once(lane).await; }
            self.connections.hedges.ask(&*self.connections.effects.clock, |copy| {
                once(if copy == Copied::First { lane } else { lane.beside() })
            }).await
        };
        if !twice { return self.repeated(send).await; }
        let effects = &self.connections.effects;
        self.session.read(&*effects.entropy, |pause| Some(effects.clock.sleep(pause)), send, |answer| {
            answer.as_ref().err().cloned()
        }).await
    }

    async fn read_once<T>(
        &self, expected: Option<&VersionExpectation>, message: &proto::ReadRequest, lane: Lane,
        admit: &(impl Fn(&proto::ReadPage) -> Result<T, Anomaly> + Sync),
    ) -> Result<T, Anomaly> {
        self.in_time(async {
            let mut request = self.admitted(message.clone()).await?;
            if message.unwitnessed {
                request.metadata_mut().append(REQUIRE_HEADER, MetadataValue::from_static(UNWITNESSED_READ_FEATURE));
            }
            if message.join.is_some() { request.metadata_mut().append(REQUIRE_HEADER, MetadataValue::from_static(JOIN_FEATURE)); }
            let mut replies = self.connections.call(lane).read(request).await.map_err(answers::failed)?.into_inner();
            let reply = only(&mut replies).await?;
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::read_reply::Outcome::Page(page) => admit(&page),
                proto::read_reply::Outcome::Refusal(refusal) => Err(answers::unread(expected, &refusal)),
            }
        }).await
    }

    async fn submit_once(
        &self, sent: &Sent<'_>, lane: Lane, progress: &mut (dyn FnMut(SpeculativeCut) + Send),
    ) -> Result<Decision, SubmitError> {
        use typed::submit_stream::{Exchange, Failure};
        let Sent { message, floor, verified_by } = sent;
        let exchange = Exchange::new(message, *floor).map_err(|_| SubmitError::NotApplied(malformed()))?;
        let request = self.admitted(stream::iter([proto::SubmitRequest::clone(message)])).await.map_err(SubmitError::NotApplied)?;
        let decided = self.in_time(async {
            let mut client = self.connections.call(lane);
            let mut replies = client.submit(request).await.map_err(answers::failed)?.into_inner();
            let told = |position, generation| progress(SpeculativeCut { position: Version(position), generation });
            match exchange.receive_stream(&mut replies, told).await {
                Ok(terminal) => self.told_decision(&terminal.into_reply(), verified_by.as_ref()),
                Err(Failure::Malformed) => Err(malformed()),
                Err(Failure::Interrupted(status)) => Err(answers::failed(status)),
            }
        }).await;
        decided.unwrap_or_else(|anomaly| Err(undecided(anomaly)))
    }

    /// The decision in `reply`, with its receipt if the caller verifies it. A receipt that is not valid leaves no decision.
    fn told_decision(
        &self, reply: &proto::SubmitReply, verified_by: Option<&(&HandleEvidence, DecisionRequest)>,
    ) -> Result<Result<Decision, SubmitError>, Anomaly> {
        let receipt = match verified_by {
            Some((evidence, request)) => evidence.decision(self.config.id, request, reply)?,
            None => None,
        };
        let decision = answers::decision(self.config.id, reply);
        Ok(match receipt {
            Some(receipt) => decision.map(|decision| decision.verified_by(receipt)),
            None => decision,
        })
    }

    /// [`Database::submit`], and tells the place of the submission in the order before it is durable.
    ///
    /// `basis` is what a speculative read of the caller stood on. The submission is decided in that generation after that
    /// position, or refused.
    ///
    /// `progress` is told at most once in each send, and can be told again after a lost answer. What it is told may be
    /// withdrawn, and never comes to be if the writer fails. Only the decision that this call returns stands. It runs between
    /// two messages of the reply, so it returns at once.
    pub async fn submit_phased(
        &self, request: &Submit, basis: Option<SpeculativeCut>, progress: &mut (dyn FnMut(SpeculativeCut) + Send),
    ) -> Result<Decision, SubmitError> {
        self.send_submission(request, basis, progress, false, false).await
    }

    /// Requires independently verified keeper votes even for a replay.
    pub async fn submit_quorum(&self, request: &Submit) -> Result<Decision, SubmitError> {
        if self.config.evidence.is_none() {
            return Err(SubmitError::NotApplied(answers::invalid("Quorum verification requires cell trust anchors")));
        }
        self.send_submission(request, None, &mut |_| {}, true, false).await
    }

    /// Spend a bounded copy budget on slow keyed writes. Both sends carry the same request and retry identity.
    pub async fn submit_hedged(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.send_submission(request, None, &mut |_| {}, false, !request.ops.is_empty()).await
    }

    async fn send_submission(
        &self, request: &Submit, basis: Option<SpeculativeCut>, progress: &mut (dyn FnMut(SpeculativeCut) + Send),
        require_keeper_quorum: bool, hedge: bool,
    ) -> Result<Decision, SubmitError> {
        require_log(self.config.id, request)?;
        let mut message = typed::submit_to_wire(
            request, self.config.id, &self.config.name, self.config.binding.writer_epoch, basis.map(|basis| basis.generation),
        ).map_err(|status| {
            SubmitError::NotApplied(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), status.message()))
        })?;
        message.require_keeper_quorum = require_keeper_quorum;
        // The digest is of the request as it is sent, so nothing of a reply enters it.
        let verified_by = self.config.evidence.as_ref().map(|evidence| DecisionRequest::submit(&message).map(|request| (evidence, request)))
            .transpose().map_err(SubmitError::NotApplied)?;
        let sent = Sent { message: &message, floor: basis.map(|basis| basis.position.0), verified_by };
        let _place = self.session.turn(Footprint::of(request)).await;
        let (mut sends, mut told) = (Sends::new(), Told::default());
        loop {
            let lane = self.connections.turn();
            let answer = if hedge {
                let sent = &sent;
                self.connections.submit_hedges.submit(&*self.connections.effects.clock, |copy| async move {
                    let lane = if copy == Copied::First { lane } else { lane.beside() };
                    self.submit_once(sent, lane, &mut |_| {}).await
                }).await
            } else {
                self.submit_once(&sent, lane, progress).await
            };
            let error = match told.hear(answer) {
                Next::Return(answer) => return answer,
                Next::SendAgain(error) => error,
            };
            self.session.learn(error.anomaly());
            let effects = &self.connections.effects;
            let Some(pause) = sends.pause(error.anomaly(), &*effects.entropy) else { return Err(error) };
            effects.clock.sleep(pause).await;
        }
    }

    /// Opens a feed that is registered at the cursor of `follow`, or says what ended it before that.
    async fn open_feed(&self, follow: &Follow) -> Result<LiveFeed, Result<Feed, Ended>> {
        let opened = self.in_time(async {
            let chain = self.config.credentials.chain().await?;
            let client = self.connections.feed();
            let mut feed = LiveFeed::open(
                client, self.config.id, follow, chain, self.config.binding.writer_epoch, |request| self.address(request), &self.config.name,
            ).await?;
            loop {
                match feed.hear().await {
                    Heard::Registered => return Ok(Ok(feed)),
                    Heard::Nothing => {}
                    Heard::Told(told) => return Ok(Err(Ok(told))),
                    Heard::Broken(anomaly) => return Ok(Err(Err(Ended::Broken(anomaly)))),
                    Heard::Failed(anomaly) => return Ok(Err(Err(Ended::Failed(anomaly)))),
                }
            }
        }).await;
        match opened {
            Ok(opened) => opened,
            Err(anomaly) => Err(Err(Ended::unopened(anomaly))),
        }
    }

    /// Hears a feed until it tells something or ends. It is kept unless it has ended.
    async fn hear(&self, feed: LiveFeed) -> Result<Feed, Ended> {
        let mut followed = Followed { idle: &self.idle, feed: None };
        let feed = followed.feed.insert(feed);
        let last = loop {
            match feed.hear().await {
                Heard::Nothing | Heard::Registered => {}
                Heard::Told(Feed::Page(page)) => return Ok(Feed::Page(page)),
                Heard::Told(told) => break Ok(told),
                Heard::Broken(anomaly) => break Err(Ended::Broken(anomaly)),
                Heard::Failed(anomaly) => break Err(Ended::Failed(anomaly)),
            }
        };
        followed.feed = None;
        last
    }

    /// Hears one feed, the `idle` one or a new one, and says how long it stood. One that did not open never stood.
    async fn follow_once(&self, idle: Option<LiveFeed>, follow: &Follow) -> (Result<Feed, Ended>, Duration) {
        let opened = match idle {
            Some(feed) => Ok(feed),
            None => self.open_feed(follow).await,
        };
        match opened {
            Ok(feed) => {
                let started = self.now();
                let told = self.hear(feed).await;
                (told, self.now().saturating_duration_since(started))
            }
            Err(told) => (told, Duration::ZERO),
        }
    }
}

/// One submission, as each of its sends carries it and judges its answer.
struct Sent<'a> {
    message: &'a proto::SubmitRequest,
    /// The position that the decision has to lie after.
    floor: Option<u64>,
    verified_by: Option<(&'a HandleEvidence, DecisionRequest)>,
}

/// The streams of a database that carry many interests.
pub(crate) struct HostedInterests(pub(crate) Arc<HostedDatabase>);

impl InterestSource for HostedInterests {
    fn open(&self, after: Version) -> Box<dyn InterestStream> {
        let database = Arc::clone(&self.0);
        let HostedConfig { id, patience, .. } = self.0.config;
        let clock = Arc::clone(&self.0.connections.effects.clock);
        Box::new(SharedFeed::new(id, after, clock, patience, |rest: Commands| {
            async move {
                let HostedConfig { credentials, name, binding, .. } = &database.config;
                let chain = credentials.chain().await?;
                let opening = Opening { id, database: name, writer_epoch: binding.writer_epoch, after, limit_commits: 0 };
                opening.send(database.connections.feed(), chain, |request| database.address(request), rest).await
            }.boxed()
        }))
    }

    fn learn(&self, anomaly: &Anomaly) { self.0.session.learn(anomaly); }
}

/// How a feed ended without an answer.
enum Ended {
    /// Another feed at the same cursor can go on.
    Broken(Anomaly),
    Failed(Anomaly),
}

impl Ended {
    /// What the failure to open a feed says of the next one.
    fn unopened(anomaly: Anomaly) -> Self {
        if retry::may_repeat(&anomaly) { Self::Broken(anomaly) } else { Self::Failed(anomaly) }
    }
}

/// What a send without a decision says of the submission.
fn undecided(anomaly: Anomaly) -> SubmitError {
    if anomaly.effect() == OutcomeEffect::NotApplied { SubmitError::NotApplied(anomaly) } else { SubmitError::Unknown(anomaly) }
}

/// The one reply of a call, once the call has ended well.
pub(crate) async fn only<T>(replies: &mut Streaming<T>) -> Result<T, Anomaly> {
    let reply = replies.message().await.map_err(answers::failed)?.ok_or_else(malformed)?;
    if replies.message().await.map_err(answers::failed)?.is_some() { return Err(malformed()); }
    Ok(reply)
}

#[async_trait]
impl Database for HostedDatabase {
    fn id(&self) -> DatabaseId { self.config.id }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.submit_phased(request, None, &mut |_| {}).await
    }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        let evidence = self.page_evidence(request.verify)?;
        let message = proto::ReadRequest {
            queries: request.asks.iter().map(answers::query).collect::<Result<_, _>>()?,
            max_page_bytes: request.max_page_bytes, record_answers: request.record, unwitnessed: !request.record,
            ..self.read_message(request.at, request.expect_versions.as_ref(), request.verify)
        };
        self.read_page(request.at, request.expect_versions.as_ref(), &message, |page| {
            answers::page(self.config.id, request, &message, evidence, page)
        }).await
    }

    async fn query_join(&self, request: &JoinRequest) -> Result<JoinedPage, Anomaly> {
        // Nothing is sent for a join that no database could answer.
        request.join.check()?;
        let evidence = self.page_evidence(request.verify)?;
        let message = proto::ReadRequest {
            join: Some(typed::join_to_wire(&request.join).map_err(|status| answers::invalid(status.message()))?), unwitnessed: true,
            ..self.read_message(request.at, request.expect_versions.as_ref(), request.verify)
        };
        self.read_page(request.at, request.expect_versions.as_ref(), &message, |page| {
            answers::joined(self.config.id, request, evidence, page)
        }).await
    }

    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut recovery = self.session.feed_recovery();
        let mut idle = self.idle.take(follow);
        loop {
            let (told, standing) = self.follow_once(idle.take(), follow).await;
            let anomaly = match told {
                Ok(feed) => return Ok(feed),
                Err(Ended::Failed(anomaly)) => return Err(anomaly),
                Err(Ended::Broken(anomaly)) => anomaly,
            };
            let effects = &self.connections.effects;
            let Some(pause) = recovery.broken(&anomaly, standing, &*effects.entropy) else { return Err(anomaly) };
            effects.clock.sleep(pause).await;
        }
    }

    async fn pin(&self, pin: Pin) -> Result<TimedCut, Anomaly> {
        let message = proto::PinFeedRequest {
            database_id: self.id_bytes(), pin_id: Some(pin.id), after: Some(pin.after.0), until_micros: Some(pin.until.0),
            database: self.config.name.clone(), pin_class: pin.class.number(), ..Default::default()
        };
        self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.pin_feed(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::pin_feed_reply::Outcome::Recorded(cut) => answers::cut(self.config.id, &cut),
                proto::pin_feed_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await
    }

    async fn unpin(&self, id: u64) -> Result<(), Anomaly> {
        let message = proto::ReleaseFeedPinRequest { database_id: self.id_bytes(), pin_id: Some(id), database: self.config.name.clone() };
        self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.release_feed_pin(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::release_feed_pin_reply::Outcome::Released(_) => Ok(()),
                proto::release_feed_pin_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await
    }

    async fn retained_floor(&self) -> Result<Version, Anomaly> {
        let message = proto::RetainedFloorRequest { database_id: self.id_bytes() };
        let retained = self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.retained_floor(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::retained_floor_reply::Outcome::Retained(retained) => Ok(retained),
                proto::retained_floor_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await?;
        let admitted = rtdb_adapter_api::evidence::floors::admit_retained(&self.config.id.0, &retained).map_err(|_| malformed())?;
        self.verify_retained(&retained).await?;
        Ok(Version(admitted.floor.position))
    }

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        let message = proto::RaiseFloorRequest {
            database_id: self.id_bytes(), database: self.config.name.clone(), writer_epoch: self.config.binding.writer_epoch,
            floor: Some(floor.0),
        };
        let raised = self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.raise_floor(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::raise_floor_reply::Outcome::Raised(raised) => Ok(raised),
                proto::raise_floor_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await?;
        self.verify_raise(&raised).await?;
        self.raised(floor, &raised)
    }

    /// Opens the head without a query. The server joins a keeper round for that, or gives the one that routed the call.
    /// Every look and every step is bounded and repeated as a call of its own is. The wait for the builds has no bound but the
    /// caller, and stops when the caller does.
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError> {
        schema::apply(self, &self.connections.effects, schema).await
    }

    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> {
        let message = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::of(Some(self.id_bytes()))), selector: typed::ReadAt::Head.to_wire(),
            database: self.config.name.clone(), writer_epoch: self.config.binding.writer_epoch, ..Default::default()
        };
        self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut replies = self.connections.call(self.connections.turn()).read(request).await.map_err(answers::failed)?.into_inner();
            let reply = only(&mut replies).await?;
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::read_reply::Outcome::Page(page) => answers::witnessed(&page),
                proto::read_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await
    }
}

impl HostedDatabase {
    fn raised(&self, asked: Version, raised: &proto::RaisedFloor) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        let rtdb_history::history_pin::RaisedFloor { floor, clamp } =
            rtdb_adapter_api::evidence::floors::admit_raise(&self.config.id.0, asked.0, raised).map_err(|_| malformed())?;
        let system_time = Timestamp(floor.time_micros.ok_or_else(malformed)?);
        Ok(rtdb_history::history_pin::RaisedFloor { floor: TimedCut { basis: Cut::new(floor.database, floor.position), system_time }, clamp }.into())
    }
}

#[async_trait]
impl rtdb_client_api::CommitProver for HostedDatabase {
    async fn commit_proof(&self, version: Version) -> Result<rtdb_client_api::CommitProof, Anomaly> {
        use prost::Message;
        use rtdb_history::proof;
        self.page_evidence(Verify::Certified)?;
        let at = ReadAt::Exact(version);
        let message = self.read_message(at, None, Verify::Certified);
        self.read_page(at, None, &message, |page| {
            let evidence = proto::ReadPage {
                cut: page.cut.clone(), evidence: page.evidence.clone(), signed_cut: page.signed_cut.clone(), ..Default::default()
            };
            let proof = rtdb_client_api::CommitProof::from_bytes(proof::wrap(proof::HOSTED_CUT_V1, evidence.encode_to_vec()));
            self.verify_commit(version, &proof)?;
            Ok(proof)
        }).await
    }

    fn verify_commit(&self, version: Version, proof: &rtdb_client_api::CommitProof) -> Result<rtdb_client_api::VerifiedCut, Anomaly> {
        let evidence = self.page_evidence(Verify::Certified)?.ok_or_else(malformed)?;
        crate::EvidenceVerifier::new(evidence.anchors.clone()).commit_proof(self.config.id, version, proof)
    }
}
