//! One hosted database under one authority.
use std::{collections::VecDeque, future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_effects::Tick;
use bytes::Bytes;
use futures::{FutureExt, stream};
use parking_lot::Mutex;
use rtdb_adapter_api::{v1::tables as proto, evidence::request::DecisionRequest, requirement::REQUIRE_HEADER, typed};
use rtdb_client_api::{
    Database, Decision, Feed, Follow, InterestSource, InterestStream, ReadAt, ReadPage, ReadRequest, Schema,
    SchemaError, SchemaStatus, SubmitError, Verify, require_log, schema,
};
use rtdb_client_api::RaisedFloor;
use rtdb_read::read::UNWITNESSED_READ_FEATURE;
use rtdb_submit::submit::Submit;
use {rtdb_storage_encoding::coord::{Cut, DatabaseId, SpeculativeGeneration, TimedCut, Version}, rtdb_value::{error::{Anomaly, IncorrectKind, Kind, OutcomeEffect, UnsupportedKind}, timestamp::Timestamp}, rtdb_domain::table_versions::VersionExpectation};
use rtdb_wire::grpc::database::target_database;
use tonic::{Request, Streaming, metadata::MetadataValue};

use self::database_w40_step::Judge;
use self::database_w45_step::Submission;
use crate::{
    Capabilities, DatabaseSession, answers::{self, malformed}, connections::{Connections, Lane},
    credentials::{self, Credentials}, evidence::HandleEvidence, feed::{Commands, Heard, LiveFeed, Opening, SharedFeed}, footprint::Footprint,
    retry::{self, Next, Sends, Told}, window::FeedRecovery,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_w45_step;
mod evidenced;
mod pins;
pub use evidenced::DatabaseEvidence;

/// Feeds between two calls of their followers.
const IDLE_FEEDS: usize = 16;

/// Which database, and as whom.
pub struct HostedConfig {
    pub id: DatabaseId,
    pub name: String,
    pub credentials: Arc<dyn Credentials>,
    /// How long one send may take. It does not bound the wait of a feed for the next commit.
    pub patience: Duration,
    /// What each process that relays or serves a call has to have. One that lacks a feature refuses the call before the work.
    pub requires: Capabilities,
    /// By what the evidence of the database is judged. With it a decision without a valid record is `Unknown`, a read can ask for
    /// a verified cut, and the calls whose answer is evidence work. Without it the client trusts the server that TLS authenticated.
    pub evidence: Option<HandleEvidence>,
}

/// A place in the order that a writer has announced and not yet made durable.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct SpeculativeCut {
    pub position: Version,
    generation: SpeculativeGeneration,
}

impl std::fmt::Debug for SpeculativeCut {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("SpeculativeCut").field("position", &self.position).finish_non_exhaustive()
    }
}

/// A database that a cell serves.
///
/// Submissions of one handle that meet are decided in the order in which they were made, and the others are in flight together.
/// Two handles of one database have no order between them.
pub struct HostedDatabase {
    pub(crate) access: DatabaseAccess,
    idle: IdleFeeds,
}

/// One database's transport, authority and learned route, independent of any open feeds.
#[derive(Clone)]
pub(crate) struct DatabaseAccess {
    pub(crate) connections: Arc<Connections>,
    pub(crate) config: Arc<HostedConfig>,
    pub(crate) session: Arc<DatabaseSession>,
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
        let access = DatabaseAccess {
            session: Arc::new(DatabaseSession::new(config.id)), connections, config: Arc::new(config), login: None,
        };
        Self { access, idle: IdleFeeds(Mutex::default()) }
    }

    /// Use the same configured account for every data call, including stream registration.
    pub fn with_login(mut self, login: crate::admin::Login) -> Self {
        self.access.login = Some(login);
        self
    }
}

impl DatabaseAccess {
    pub(crate) fn id_bytes(&self) -> Bytes { Bytes::copy_from_slice(&self.config.id.0) }

    fn now(&self) -> Tick { self.connections.effects.clock.now() }

    fn address<T>(&self, request: &mut Request<T>) {
        self.route(request);
        if let Some(names) = self.config.requires.header() { request.metadata_mut().append(REQUIRE_HEADER, names.clone()); }
    }

    fn route<T>(&self, request: &mut Request<T>) {
        if !request.metadata().contains_key("authorization") && let Some(login) = &self.login { login.admit(request); }
        target_database(request, self.session.target());
    }

    pub(crate) async fn admitted<T>(&self, message: T) -> Result<Request<T>, Anomaly> {
        let token = self.config.credentials.bearer().await?;
        let mut request = Request::new(message);
        credentials::admit(&mut request, token.as_ref());
        self.address(&mut request);
        rtdb_wire::grpc::set_timeout(&mut request, self.config.patience);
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
        self.session.repeated(&self.connections.effects, self.config.patience, send).await
    }

    /// Sends a read at a fixed version that writes nothing until it is answered or refused. A late one goes out twice.
    pub(crate) async fn exact_read<T, F>(&self, once: impl Fn(Lane) -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        let effects = &self.connections.effects;
        self.session.read(&*effects.entropy, Some(self.config.patience), |pause| Some(effects.clock.sleep(pause)), || async {
            let lane = self.connections.turn();
            self.connections.hedges.ask(&*effects.clock, |copy| once(lane.of(copy))).await
        }, |answer| answer.as_ref().err().cloned()).await
    }

    /// Waits until a submission may be sent again. The error comes back if there is no other send.
    async fn before_resubmit(&self, sends: &mut Sends, error: SubmitError) -> Result<(), SubmitError> {
        self.session.learn(error.anomaly());
        let effects = &self.connections.effects;
        let Some(pause) = sends.pause(error.anomaly(), Some(self.config.patience), &*effects.entropy) else { return Err(error) };
        effects.wait_out(pause).await;
        Ok(())
    }

    /// Waits until another feed may be opened at the same cursor. The anomaly comes back if none may.
    async fn before_reopen(
        &self, recovery: &mut FeedRecovery<'_>, anomaly: Anomaly, standing: Duration,
    ) -> Result<(), Anomaly> {
        let effects = &self.connections.effects;
        let Some(pause) = recovery.broken(&anomaly, standing, &*effects.entropy) else { return Err(anomaly) };
        effects.wait_out(pause).await;
        Ok(())
    }
}

impl HostedDatabase {
    /// The features of the process that answers this call. Another one can have others, so a caller that relies on a feature names
    /// it in [`HostedConfig::requires`]. This tells beforehand what a cell lacks: see [`Capabilities::missing`].
    pub async fn capabilities(&self) -> Result<Capabilities, Anomaly> {
        Capabilities::new(self.offered().await?.features).map_err(|_| malformed())
    }

    async fn offered(&self) -> Result<rtdb_adapter_api::v1::Capabilities, Anomaly> {
        self.access.repeated(|| self.access.in_time(async {
            let token = self.access.config.credentials.bearer().await?;
            let mut request = Request::new(rtdb_adapter_api::v1::CapabilitiesRequest {});
            credentials::admit(&mut request, token.as_ref());
            // It requires nothing, or a cell that lacks a feature could not say so.
            self.access.route(&mut request);
            rtdb_wire::grpc::set_timeout(&mut request, self.access.config.patience);
            let mut client = self.access.connections.call(self.access.connections.turn());
            Ok(client.capabilities(request).await.map_err(answers::failed)?.into_inner())
        })).await
    }

    /// Who verifies the page of a read, if it asks for that. Every record that a client verifies is by a certified writer.
    fn page_evidence(&self, verify: Verify) -> Result<Option<&HandleEvidence>, Anomaly> {
        match database_w40_step::judge(verify != Verify::No, self.access.config.evidence.is_some()) {
            Judge::Nobody => Ok(None),
            Judge::Handle => Ok(self.access.config.evidence.as_ref()),
            Judge::Missing => Err(Anomaly::from_code(
                Kind::Unsupported(UnsupportedKind::Unsupported).code(), "The client holds no authority to verify a cut by",
            )),
        }
    }

    /// What every read says beside its question.
    fn read_message(&self, at: ReadAt, expected: Option<&VersionExpectation>, verify: Verify) -> rtdb_adapter_api::v1::QueryRequest {
        let verify = verify != Verify::No;
        rtdb_adapter_api::v1::QueryRequest {
            identity: Some(rtdb_adapter_api::v1::query_request::Identity::of(Some(self.access.id_bytes()))), selector: answers::selector(at).to_wire(),
            database: self.access.config.name.clone(),
            expect_versions: expected.map(typed::table_versions::expectation_to_wire),
            require_cut_evidence: verify, signed_cut: verify.then(proto::SignedCutRequest::default),
            ..Default::default()
        }
    }

    /// Sends a read until it is answered or refused. `admit` says what the page answers.
    async fn read_page<T: Send>(
        &self, at: ReadAt, expected: Option<&VersionExpectation>, message: &rtdb_adapter_api::v1::QueryRequest,
        admit: impl Fn(&proto::ReadPage) -> Result<T, Anomaly> + Send + Sync,
    ) -> Result<T, Anomaly> {
        // Only a read at a fixed version that writes nothing may be hedged.
        let twice = database_w40_step::asks_twice(matches!(at, ReadAt::Exact(_)), message.request_query_witnesses);
        let once = |lane| self.read_once(expected, message, lane, &admit);
        if twice { return self.access.exact_read(once).await; }
        self.access.repeated(|| once(self.access.connections.turn())).await
    }

    async fn read_once<T>(
        &self, expected: Option<&VersionExpectation>, message: &rtdb_adapter_api::v1::QueryRequest, lane: Lane,
        admit: &(impl Fn(&proto::ReadPage) -> Result<T, Anomaly> + Sync),
    ) -> Result<T, Anomaly> {
        self.access.in_time(async {
            let mut request = self.access.admitted(message.clone()).await?;
            if message.unwitnessed {
                request.metadata_mut().append(REQUIRE_HEADER, MetadataValue::from_static(UNWITNESSED_READ_FEATURE));
            }
            let mut replies = self.access.connections.call(lane).read(request).await.map_err(answers::failed)?.into_inner();
            let reply = only(&mut replies).await?;
            answers::from_database(self.access.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                rtdb_adapter_api::v1::query_frame::Outcome::Lookup(_) | rtdb_adapter_api::v1::query_frame::Outcome::ArrowIpc(_) | rtdb_adapter_api::v1::query_frame::Outcome::Trailer(_) => Err(malformed()),
                rtdb_adapter_api::v1::query_frame::Outcome::Page(page) => admit(&page),
                rtdb_adapter_api::v1::query_frame::Outcome::Refusal(refusal) => Err(answers::unread(expected, &refusal)),
            }
        }).await
    }

    async fn submit_once(
        &self, sent: &Sent<'_>, lane: Lane, progress: &mut (dyn FnMut(SpeculativeCut) + Send),
    ) -> Result<Decision, SubmitError> {
        use typed::submit_stream::{Exchange, Failure};
        let Sent { message, floor, verified_by } = sent;
        let exchange = Exchange::new(message, *floor).map_err(|_| SubmitError::NotApplied(malformed()))?;
        let request = self.access.admitted(rtdb_adapter_api::v1::TransactRequest::clone(message)).await.map_err(SubmitError::NotApplied)?;
        let decided = self.access.in_time(async {
            let mut client = self.access.connections.call(lane);
            let receipt = client.transact(request).await.map_err(answers::failed)?.into_inner();
            let told = |position, generation| progress(SpeculativeCut { position: Version(position), generation });
            match exchange.receipt(receipt, told) {
                Ok(terminal) => self.told_decision(&terminal.into_reply(), verified_by.as_ref()),
                Err(Failure::Malformed) => Err(malformed()),
            }
        }).await;
        decided.unwrap_or_else(|anomaly| Err(undecided(anomaly)))
    }

    /// The decision in `reply`, with its receipt if the caller verifies it. A receipt that is not valid leaves no decision.
    fn told_decision(
        &self, reply: &rtdb_adapter_api::v1::Receipt, verified_by: Option<&(&HandleEvidence, DecisionRequest)>,
    ) -> Result<Result<Decision, SubmitError>, Anomaly> {
        let receipt = match verified_by {
            Some((evidence, request)) => evidence.decision(self.access.config.id, request, reply)?,
            None => None,
        };
        let decision = answers::decision(self.access.config.id, reply);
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
        self.send_submission(request, basis, progress, Submission::Phased).await
    }

    /// Requires independently verified keeper votes even for a replay.
    pub async fn submit_quorum(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.send_submission(request, None, &mut |_| {}, Submission::Quorum).await
    }

    /// Spend a bounded copy budget on slow keyed writes. Both sends carry the same request and retry identity.
    pub async fn submit_hedged(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.send_submission(request, None, &mut |_| {}, Submission::Hedged).await
    }

    async fn send_submission(
        &self, request: &Submit, basis: Option<SpeculativeCut>, progress: &mut (dyn FnMut(SpeculativeCut) + Send),
        submission: Submission,
    ) -> Result<Decision, SubmitError> {
        let message = self.submission_message(request, basis, submission)?;
        let hedge = database_w45_step::hedge(submission, request.ops.len());
        // The digest is of the request as it is sent, so nothing of a reply enters it.
        let verified_by = self.access.config.evidence.as_ref().map(|evidence| DecisionRequest::submit(&message).map(|request| (evidence, request)))
            .transpose().map_err(SubmitError::NotApplied)?;
        let sent = Sent { message: &message, floor: basis.map(|basis| basis.position.0), verified_by };
        let _place = self.access.session.turn(Footprint::of(request)).await;
        self.send_until_told(&sent, hedge, progress).await
    }

    /// The one message that every send of a submission carries.
    fn submission_message(
        &self, request: &Submit, basis: Option<SpeculativeCut>, submission: Submission,
    ) -> Result<rtdb_adapter_api::v1::TransactRequest, SubmitError> {
        let require_keeper_quorum = database_w45_step::keeper_quorum(submission, self.access.config.evidence.is_some())
            .ok_or_else(|| SubmitError::NotApplied(answers::invalid("Quorum verification requires cell trust anchors")))?;
        require_log(self.access.config.id, request)?;
        let mut message = typed::submit_to_wire(
            request, self.access.config.id, &self.access.config.name, None, basis.map(|basis| basis.generation),
        ).map_err(|status| {
            SubmitError::NotApplied(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), status.message()))
        })?;
        message.require_keeper_quorum = require_keeper_quorum;
        Ok(message)
    }

    /// Sends a submission until [`Told`] says that no other send can change its answer, or none is left.
    async fn send_until_told(
        &self, sent: &Sent<'_>, hedge: bool, progress: &mut (dyn FnMut(SpeculativeCut) + Send),
    ) -> Result<Decision, SubmitError> {
        let (mut sends, mut told) = (Sends::new(), Told::default());
        loop {
            match told.hear(self.submission_attempt(sent, hedge, progress).await) {
                Next::Return(answer) => return answer,
                Next::SendAgain(error) => self.access.before_resubmit(&mut sends, error).await?,
            }
        }
    }

    async fn submission_attempt(
        &self, sent: &Sent<'_>, hedge: bool, progress: &mut (dyn FnMut(SpeculativeCut) + Send),
    ) -> Result<Decision, SubmitError> {
        let lane = self.access.connections.turn();
        if !hedge { return self.submit_once(sent, lane, progress).await; }
        self.access.connections.submit_hedges.submit(&*self.access.connections.effects.clock, |copy| async move {
            self.submit_once(sent, lane.of(copy), &mut |_| {}).await
        }).await
    }

    /// Opens a feed that is registered at the cursor of `follow`, or says what ended it before that.
    async fn open_feed(&self, follow: &Follow) -> Result<LiveFeed, Result<Feed, Ended>> {
        let opened = self.access.in_time(async {
            let token = self.access.config.credentials.bearer().await?;
            let client = self.access.connections.feed();
            let feed = LiveFeed::open(
                client, self.access.config.id, follow, token, |request| self.access.address(request), &self.access.config.name,
            ).await?;
            Ok(until_registered(feed).await)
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
        let told = until_told(feed).await;
        if !matches!(told, Ok(Feed::Page(_))) { followed.feed = None; }
        told
    }

    /// Hears one feed, the `idle` one or a new one, and says how long it stood. One that did not open never stood.
    async fn follow_once(&self, idle: Option<LiveFeed>, follow: &Follow) -> (Result<Feed, Ended>, Duration) {
        let opened = match idle {
            Some(feed) => Ok(feed),
            None => self.open_feed(follow).await,
        };
        match opened {
            Ok(feed) => {
                let started = self.access.now();
                let told = self.hear(feed).await;
                (told, self.access.now().saturating_duration_since(started))
            }
            Err(told) => (told, Duration::ZERO),
        }
    }
}

/// Hears a new feed until it is registered at its cursor, or says what ended it before that.
async fn until_registered(mut feed: LiveFeed) -> Result<LiveFeed, Result<Feed, Ended>> {
    loop {
        match feed.hear().await {
            Heard::Registered => return Ok(feed),
            Heard::Nothing => {}
            Heard::Told(told) => return Err(Ok(told)),
            Heard::Broken(anomaly) => return Err(Err(Ended::Broken(anomaly))),
            Heard::Failed(anomaly) => return Err(Err(Ended::Failed(anomaly))),
        }
    }
}

/// Hears a registered feed until it tells something or ends.
async fn until_told(feed: &mut LiveFeed) -> Result<Feed, Ended> {
    loop {
        match feed.hear().await {
            Heard::Nothing | Heard::Registered => {}
            Heard::Told(told) => return Ok(told),
            Heard::Broken(anomaly) => return Err(Ended::Broken(anomaly)),
            Heard::Failed(anomaly) => return Err(Ended::Failed(anomaly)),
        }
    }
}

/// One submission, as each of its sends carries it and judges its answer.
struct Sent<'a> {
    message: &'a rtdb_adapter_api::v1::TransactRequest,
    /// The position that the decision has to lie after.
    floor: Option<u64>,
    verified_by: Option<(&'a HandleEvidence, DecisionRequest)>,
}

impl InterestSource for HostedDatabase {
    fn open(self: Arc<Self>, after: Version) -> Box<dyn InterestStream> {
        let HostedConfig { id, patience, .. } = *self.access.config;
        let clock = Arc::clone(&self.access.connections.effects.clock);
        Box::new(SharedFeed::new(id, after, clock, patience, |rest: Commands| {
            async move {
                let HostedConfig { credentials, name, .. } = self.access.config.as_ref();
                let token = credentials.bearer().await?;
                let opening = Opening { id, database: name, after, limit_commits: 0 };
                opening.send(self.access.connections.feed(), token, |request| self.access.address(request), rest).await
            }.boxed()
        }))
    }

    fn learn(&self, anomaly: &Anomaly) { self.access.session.learn(anomaly); }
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
    fn id(&self) -> DatabaseId { self.access.config.id }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.submit_phased(request, None, &mut |_| {}).await
    }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        let evidence = self.page_evidence(request.verify)?;
        let message = rtdb_adapter_api::v1::QueryRequest {
            queries: request.asks.iter().map(answers::query).collect::<Result<_, _>>()?,
            max_page_bytes: request.max_page_bytes, request_query_witnesses: request.record, unwitnessed: !request.record,
            ..self.read_message(request.at, request.expect_versions.as_ref(), request.verify)
        };
        self.read_page(request.at, request.expect_versions.as_ref(), &message, |page| {
            answers::page(self.access.config.id, request, &message, evidence, page)
        }).await
    }

    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut recovery = self.access.session.feed_recovery(Some(self.access.config.patience));
        let mut idle = self.idle.take(follow);
        loop {
            let (told, standing) = self.follow_once(idle.take(), follow).await;
            match told {
                Ok(feed) => return Ok(feed),
                Err(Ended::Failed(anomaly)) => return Err(anomaly),
                Err(Ended::Broken(anomaly)) => self.access.before_reopen(&mut recovery, anomaly, standing).await?,
            }
        }
    }

    fn history_pins(self: Arc<Self>) -> Result<Arc<dyn rtdb_client_api::PinStore>, Anomaly> {
        pins::capture(self)
    }

    async fn retained_floor(&self) -> Result<Version, Anomaly> {
        let retained = self.access.read_retained(None).await?;
        let admitted = rtdb_adapter_api::evidence::floors::admit_retained(&self.access.config.id.0, &retained).map_err(|_| malformed())?;
        self.access.verify_retained(&retained).await?;
        Ok(Version(admitted.floor.position))
    }

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<rtdb_client_api::Cut>, Anomaly> {
        let message = proto::AdvanceRetentionFloorRequest {
            database_id: self.access.id_bytes(), database: self.access.config.name.clone(),
            floor: Some(floor.0),
        };
        let raised = self.access.repeated(|| self.access.in_time(async {
            let request = self.access.admitted(message.clone()).await?;
            let mut client = self.access.connections.admin(self.access.connections.turn());
            let reply = client.advance_retention_floor(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.access.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::advance_retention_floor_reply::Outcome::Raised(raised) => Ok(raised),
                proto::advance_retention_floor_reply::Outcome::Refusal(refusal) => Err(answers::rejection(&refusal)),
            }
        })).await?;
        self.access.verify_raise(&raised).await?;
        self.raised(floor, &raised)
    }

    /// Opens the head without a query. The server joins a keeper round for that, or gives the one that routed the call.
    /// Every look and every step is bounded and repeated as a call of its own is. The wait for the builds has no bound but the
    /// caller, and stops when the caller does.
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError> {
        schema::apply(self, &self.access.connections.effects, schema).await
    }

    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> {
        let message = rtdb_adapter_api::v1::QueryRequest {
            identity: Some(rtdb_adapter_api::v1::query_request::Identity::of(Some(self.access.id_bytes()))), selector: typed::ReadAt::Head.to_wire(),
            database: self.access.config.name.clone(), ..Default::default()
        };
        self.access.repeated(|| self.access.in_time(async {
            let request = self.access.admitted(message.clone()).await?;
            let mut replies = self.access.connections.call(self.access.connections.turn()).read(request).await.map_err(answers::failed)?.into_inner();
            let reply = only(&mut replies).await?;
            answers::from_database(self.access.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                rtdb_adapter_api::v1::query_frame::Outcome::Lookup(_) | rtdb_adapter_api::v1::query_frame::Outcome::ArrowIpc(_) | rtdb_adapter_api::v1::query_frame::Outcome::Trailer(_) => Err(malformed()),
                rtdb_adapter_api::v1::query_frame::Outcome::Page(page) => answers::witnessed(self.access.config.id, &page),
                rtdb_adapter_api::v1::query_frame::Outcome::Refusal(refusal) => Err(answers::rejection(&refusal)),
            }
        })).await
    }
}

impl HostedDatabase {
    fn raised(&self, asked: Version, raised: &proto::RaisedFloor) -> Result<RaisedFloor<rtdb_client_api::Cut>, Anomaly> {
        let rtdb_history::history_pin::RaisedFloor { floor, clamp } =
            rtdb_adapter_api::evidence::floors::admit_raise(&self.access.config.id.0, asked.0, raised).map_err(|_| malformed())?;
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
        crate::EvidenceVerifier::new(evidence.anchors.clone()).commit_proof(self.access.config.id, version, proof)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FixedCredentials, connections::{Effects, Origin}, test_clock::TestClock};
    use rtdb_net::MemoryNetwork;

    fn unverified_database(patience: Duration) -> HostedDatabase {
        let effects = Effects { clock: Arc::new(TestClock), entropy: rtdb_effects::system::entropy() };
        let network = Arc::new(MemoryNetwork::new(effects.clock.clone()));
        let address: std::net::SocketAddr = "127.0.0.1:7001".parse().unwrap();
        let origin = Origin::loopback(network, address).unwrap();
        let connections = Arc::new(Connections::new(&origin, effects).unwrap());
        HostedDatabase::new(
            connections,
            HostedConfig {
                id: DatabaseId([9; 16]),
                name: "orders".into(),
                credentials: Arc::new(FixedCredentials(None)),
                patience,
                requires: Capabilities::default(),
                evidence: None,
            },
        )
    }

    #[tokio::test]
    async fn evidence_outlives_the_database_and_still_requires_trust_anchors() {
        let db = unverified_database(Duration::from_secs(5));
        let view: crate::DatabaseEvidence = db.evidence();
        let copy = view.clone();
        assert_eq!(view.database_id(), db.id());
        drop(view);
        drop(db);
        assert_eq!(copy.database_id(), DatabaseId([9; 16]));
        let missing = Kind::Unsupported(UnsupportedKind::Unsupported);
        assert_eq!(copy.attest_lineage().await.unwrap_err().kind, missing);
        assert_eq!(copy.erasure_settlement([3; 16]).await.unwrap_err().kind, missing);
    }

    #[tokio::test]
    async fn unary_requests_carry_grpc_timeout_while_feed_requests_stay_unbounded() {
        let patience = Duration::from_secs(5);
        let db = unverified_database(patience);

        let unary = db.access.admitted(()).await.unwrap();
        assert_eq!(
            unary.metadata().get(rtdb_wire::grpc::TIMEOUT_HEADER).unwrap().to_str().unwrap(),
            rtdb_wire::grpc::encode_timeout(patience),
        );

        let mut feed = Request::new(());
        db.access.address(&mut feed);
        assert!(feed.metadata().get(rtdb_wire::grpc::TIMEOUT_HEADER).is_none());
    }
}
