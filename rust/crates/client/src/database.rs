//! One hosted database under one authority.
use std::{collections::VecDeque, future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_effects::Tick;
use bytes::Bytes;
use futures::stream;
use parking_lot::Mutex;
use rtdb_adapter_api::{data::v1 as proto, requirement::REQUIRE_HEADER, status, typed};
use rtdb_client_api::{Database, Decision, Feed, Follow, Pin, ReadAt, ReadPage, ReadRequest, SubmitError, require_log};
use rtdb_history::history_pin::RaisedFloor;
use rtdb_typed::{read::UNWITNESSED_READ_FEATURE, submit::Submit};
use rtdb_value::{
    coord::{Cut, DatabaseId, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, OutcomeEffect},
    timestamp::Timestamp,
};
use rtdb_wire::grpc::pool::{DatabaseTarget, target_database};
use tonic::{Request, Streaming, metadata::MetadataValue};

use crate::{
    answers::{self, malformed}, connections::{Connections, Lane}, credentials::{self, Credentials}, feed::{Heard, LiveFeed},
    footprint::Footprint, hedge::Copied, pipeline::Pipeline, retry::{self, Next, Sends, Told},
};

/// A feed that stayed open for this long was no failed attempt.
const FEED_STOOD: Duration = Duration::from_secs(10);
/// Feeds between two calls of their followers.
const IDLE_FEEDS: usize = 16;

/// Which database, and as whom.
pub struct HostedConfig {
    pub id: DatabaseId,
    pub name: String,
    pub credentials: Arc<dyn Credentials>,
    /// How long one send may take. It does not bound the wait of a feed for the next commit.
    pub patience: Duration,
}

/// A database that a cell serves.
///
/// Submissions of one handle that meet are decided in the order in which they were made, and the others are in flight together.
/// Two handles of one database have no order between them.
pub struct HostedDatabase {
    connections: Arc<Connections>,
    config: HostedConfig,
    /// The highest route generation that a node told. The router of the cell finds the pool, and no older route sends a
    /// call back to a pool that the database has left.
    told: Mutex<Option<u64>>,
    pipeline: Pipeline,
    idle: IdleFeeds,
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
        if feeds.len() >= IDLE_FEEDS { feeds.pop_front(); }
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
        Self { told: Mutex::default(), connections, config, pipeline: Pipeline::new(), idle: IdleFeeds(Mutex::default()) }
    }

    fn id_bytes(&self) -> Bytes { Bytes::copy_from_slice(&self.config.id.0) }

    fn now(&self) -> Tick { self.connections.effects.clock.now() }

    fn address<T>(&self, request: &mut Request<T>) {
        target_database(request, DatabaseTarget { database: self.config.id, told: *self.told.lock() });
    }

    /// Follows a database that has moved. Whether the call is sent again is for its caller to say.
    fn learn(&self, anomaly: &Anomaly) {
        let Some((_, generation)) = anomaly.moved_to() else { return };
        let mut told = self.told.lock();
        *told = (*told).max(Some(generation));
    }

    async fn admitted<T>(&self, message: T) -> Result<Request<T>, Anomaly> {
        let chain = self.config.credentials.chain().await?;
        let mut request = Request::new(message);
        credentials::admit(&mut request, chain.as_ref());
        self.address(&mut request);
        Ok(request)
    }

    async fn in_time<T>(&self, call: impl Future<Output = Result<T, Anomaly>>) -> Result<T, Anomaly> {
        tokio::select! {
            biased;
            answer = call => answer,
            () = self.connections.effects.clock.sleep(self.config.patience) => Err(answers::unanswered()),
        }
    }

    /// Waits before the next send, or gives the error back if there is none.
    async fn pause(&self, sends: &mut Sends, anomaly: Anomaly) -> Result<(), Anomaly> {
        let effects = &self.connections.effects;
        let Some(pause) = sends.pause(&anomaly, &*effects.entropy) else { return Err(anomaly) };
        effects.clock.sleep(pause).await;
        Ok(())
    }

    /// A call that has the same effect however often it is sent.
    async fn repeated<T, F>(&self, send: impl Fn() -> F) -> Result<T, Anomaly>
    where
        F: Future<Output = Result<T, Anomaly>>,
    {
        let mut sends = Sends::new();
        let mut effect = OutcomeEffect::NotApplied;
        loop {
            let anomaly = match send().await {
                Ok(answer) => return Ok(answer),
                Err(anomaly) => retry::after(effect, anomaly),
            };
            self.learn(&anomaly);
            if !retry::may_repeat(&anomaly) { return Err(anomaly); }
            effect = anomaly.effect();
            self.pause(&mut sends, anomaly).await?;
        }
    }

    async fn read_once(&self, asked: &ReadRequest, message: &proto::ReadRequest, lane: Lane) -> Result<ReadPage, Anomaly> {
        self.in_time(async {
            let mut request = self.admitted(message.clone()).await?;
            if message.unwitnessed {
                request.metadata_mut().insert(REQUIRE_HEADER, MetadataValue::from_static(UNWITNESSED_READ_FEATURE));
            }
            let mut replies = self.connections.call(lane).read(request).await.map_err(answers::failed)?.into_inner();
            let reply = only(&mut replies).await?;
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::read_reply::Outcome::Page(page) => answers::page(self.config.id, asked, &page),
                proto::read_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        }).await
    }

    async fn submit_once(&self, message: &proto::SubmitRequest) -> Result<Decision, SubmitError> {
        let request = self.admitted(stream::iter([message.clone()])).await.map_err(SubmitError::NotApplied)?;
        let decided = self.in_time(async {
            let mut client = self.connections.call(self.connections.turn());
            let mut replies = client.submit(request).await.map_err(answers::failed)?.into_inner();
            loop {
                let reply = replies.message().await.map_err(answers::failed)?.ok_or_else(malformed)?;
                // The head has the decision, and the log does not have it yet.
                if matches!(reply.outcome, Some(proto::submit_reply::Outcome::Decided(_))) { continue; }
                return Ok(answers::decision(self.config.id, &reply));
            }
        }).await;
        match decided {
            Ok(decision) => decision,
            Err(anomaly) if anomaly.effect() == OutcomeEffect::NotApplied => Err(SubmitError::NotApplied(anomaly)),
            Err(anomaly) => Err(SubmitError::Unknown(anomaly)),
        }
    }

    /// Opens a feed that is registered at the cursor of `follow`, or says what ended it before that.
    async fn open_feed(&self, follow: &Follow) -> Result<LiveFeed, Result<Feed, Ended>> {
        let opened = self.in_time(async {
            let chain = self.config.credentials.chain().await?;
            let client = self.connections.feed();
            let mut feed = LiveFeed::open(client, self.config.id, follow, chain, |request| self.address(request), &self.config.name).await?;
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
            Err(anomaly) if retry::may_repeat(&anomaly) => Err(Err(Ended::Broken(anomaly))),
            Err(anomaly) => Err(Err(Ended::Failed(anomaly))),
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
}

/// How a feed ended without an answer.
enum Ended {
    /// Another feed at the same cursor can go on.
    Broken(Anomaly),
    Failed(Anomaly),
}

/// The one reply of a call, once the call has ended well.
async fn only<T>(replies: &mut Streaming<T>) -> Result<T, Anomaly> {
    let reply = replies.message().await.map_err(answers::failed)?.ok_or_else(malformed)?;
    if replies.message().await.map_err(answers::failed)?.is_some() { return Err(malformed()); }
    Ok(reply)
}

#[async_trait]
impl Database for HostedDatabase {
    fn id(&self) -> DatabaseId { self.config.id }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> {
        require_log(self.config.id, request)?;
        let message = typed::submit_to_wire(request, self.config.id, &self.config.name, None, None).map_err(|status| {
            SubmitError::NotApplied(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), status.message()))
        })?;
        let _place = self.pipeline.turn(Footprint::of(request)).await;
        let (mut sends, mut told) = (Sends::new(), Told::default());
        loop {
            let error = match told.hear(self.submit_once(&message).await) {
                Next::Return(answer) => return answer,
                Next::SendAgain(error) => error,
            };
            self.learn(error.anomaly());
            let effects = &self.connections.effects;
            let Some(pause) = sends.pause(error.anomaly(), &*effects.entropy) else { return Err(error) };
            effects.clock.sleep(pause).await;
        }
    }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        let at = match request.at {
            ReadAt::Head => typed::ReadAt::Head,
            ReadAt::Exact(version) => typed::ReadAt::Exact(version.0),
            ReadAt::AtLeast(version) => typed::ReadAt::AtLeast(version.0),
        };
        let message = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::of(Some(self.id_bytes()))), selector: at.to_wire(),
            queries: request.asks.iter().map(answers::query).collect::<Result<_, _>>()?, database: self.config.name.clone(),
            max_page_bytes: request.max_page_bytes, record_answers: request.record, unwitnessed: !request.record, ..Default::default()
        };
        // Only an answer that cannot change is asked for twice, and only by a read that writes nothing.
        let twice = matches!(request.at, ReadAt::Exact(_)) && !request.record;
        self.repeated(|| async {
            let lane = self.connections.turn();
            if !twice { return self.read_once(request, &message, lane).await; }
            self.connections.hedges.ask(&*self.connections.effects.clock, |copy| {
                self.read_once(request, &message, if copy == Copied::First { lane } else { lane.beside() })
            }).await
        }).await
    }

    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut sends = Sends::new();
        let mut idle = self.idle.take(follow);
        loop {
            let opened = match idle.take() {
                Some(feed) => Ok(feed),
                None => self.open_feed(follow).await,
            };
            let told = match opened {
                Ok(feed) => {
                    let started = self.now();
                    let told = self.hear(feed).await;
                    if self.now().saturating_duration_since(started) >= FEED_STOOD { sends = Sends::new(); }
                    told
                }
                Err(told) => told,
            };
            let anomaly = match told {
                Ok(feed) => return Ok(feed),
                Err(Ended::Failed(anomaly)) => return Err(anomaly),
                Err(Ended::Broken(anomaly)) => anomaly,
            };
            self.learn(&anomaly);
            self.pause(&mut sends, anomaly).await?;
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

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        let message = proto::RaiseFloorRequest {
            database_id: self.id_bytes(), database: self.config.name.clone(), writer_epoch: None, floor: Some(floor.0),
        };
        self.repeated(|| self.in_time(async {
            let request = self.admitted(message.clone()).await?;
            let mut client = self.connections.call(self.connections.turn());
            let reply = client.raise_floor(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(self.config.id, &reply.database_id)?;
            match reply.outcome.ok_or_else(malformed)? {
                proto::raise_floor_reply::Outcome::Raised(raised) => self.raised(floor, &raised),
                proto::raise_floor_reply::Outcome::Refusal(refusal) => Err(status::refused(&refusal)),
            }
        })).await
    }
}

impl HostedDatabase {
    fn raised(&self, asked: Version, raised: &proto::RaisedFloor) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        let RaisedFloor { floor, clamp } =
            rtdb_adapter_api::evidence::floors::admit_raise(&self.config.id.0, asked.0, raised).map_err(|_| malformed())?;
        let system_time = Timestamp(floor.time_micros.ok_or_else(malformed)?);
        Ok(RaisedFloor { floor: TimedCut { basis: Cut::new(floor.database, floor.position), system_time }, clamp })
    }
}
