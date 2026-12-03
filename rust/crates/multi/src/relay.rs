//! The node's end of the peer protocol: it answers the ingress preamble, operator requests and the control process's
//! lifecycle acts, and
//! after `Accept` splices the connection onto the node's own pgwire or Flight SQL listener.
//!
//! A pgwire splice rewrites only the startup message: `database` becomes the incarnation's catalog name, and when
//! ingress vouched for a principal, `user` becomes that principal and the startup carries a one-time nonce in the
//! listener's capability parameter. The nonce is registered in this process only and consumed by the first startup that
//! names it; what makes the principal believable is the ingress certificate on the channel it came over (P6).

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rtdb_identity::Certified;
use rtdb_pgwire::{CAPABILITY_PARAMETER, CapabilityVerifier, VerifiedCapability};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::agent::Agent;
use crate::peer::{self, Answer, Handler, Inc, Protocol, Request, Splice, Transport, Verdict, catalog_name};

const VOUCH_WITHIN: Duration = Duration::from_secs(30);
const MAXIMUM_STARTUP_BYTES: usize = 10_000;
const PROTOCOL_3: i32 = 196608;

/// Principals ingress vouched for, each good for one startup on one database.
#[derive(Default)]
pub struct Vouches { pending: Mutex<HashMap<String, (String, VerifiedCapability, Instant)>> }

impl Vouches {
    fn register(&self, database: &str, principal: String, read_only: bool) -> String {
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let mut pending = self.pending.lock();
        pending.retain(|_, (.., at)| at.elapsed() < VOUCH_WITHIN);
        pending.insert(nonce.clone(), (database.to_owned(), VerifiedCapability { principal, read_only }, Instant::now()));
        nonce
    }
}

impl CapabilityVerifier for Vouches {
    fn verify(&self, token: &str, database: &str) -> Result<VerifiedCapability> {
        let refused = || Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/vouch", "No vouched session matches this startup");
        let (named, verified, at) = self.pending.lock().remove(token).ok_or_else(refused)?;
        if named != database || at.elapsed() >= VOUCH_WITHIN { return Err(refused()); }
        Ok(verified)
    }
}

/// Where the node's own listeners are, for splices.
#[derive(Clone, Debug)]
pub struct Listeners { pub pgwire: SocketAddr, pub flight_sql: Option<SocketAddr> }

pub struct NodeHandler {
    pub agent: Arc<Agent>,
    pub listeners: Listeners,
    pub vouches: Arc<Vouches>,
}

#[async_trait::async_trait]
impl Handler for NodeHandler {
    async fn handle(&self, peer: Certified, request: Request, mut stream: Box<dyn Transport>) {
        let answer = match request {
            Request::Connect { inc, splice } => {
                // A3: only a holder accepts a connect; anything else sends ingress on to activation.
                match self.agent.use_holding(inc) {
                    Some((in_use, epoch)) => return self.splice(stream, inc, splice, epoch, in_use).await,
                    None => Answer::Verdict(Verdict::Redirect { to: None }),
                }
            }
            Request::Activate { inc, splice } => match self.agent.activate_verdict(inc).await {
                Ok(Verdict::Accept { .. }) => match (splice, self.agent.use_holding(inc)) {
                    (Some(splice), Some((in_use, epoch))) => return self.splice(stream, inc, splice, epoch, in_use).await,
                    (None, Some((_, epoch))) => Answer::Verdict(Verdict::Accept { epoch }),
                    // Released between the activation and the splice.
                    (_, None) => Answer::Verdict(Verdict::Redirect { to: None }),
                },
                Ok(verdict) => Answer::Verdict(verdict),
                Err(error) => {
                    tracing::debug!(target: "rtdb_multi::activate", %inc, peer = %peer.node, code = %error.code, "Activation failed");
                    Answer::Verdict(Verdict::Redirect { to: None })
                }
            },
            Request::Release { inc, to } => done(self.agent.release(inc, to).await),
            // Only a node of this pool hands a database over; the activation itself re-reads the head.
            Request::Takeover { inc } if peer.scope.pool() == Some(self.agent.pool().as_str()) => {
                match self.agent.take_over(inc).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Takeover { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a node of this pool hands a database over",
            )),
            // As a takeover: only a node of this pool claims a handoff here; the claim itself re-reads the head.
            Request::ClaimHandoff { inc, handed, last_writer } if peer.scope.pool() == Some(self.agent.pool().as_str()) => {
                let (handed, last_writer) = (rtdb_journal_logkeeper::log::HeadVersion(handed), rtdb_journal_logkeeper::log::WriterKey(last_writer));
                match self.agent.claim_handoff(inc, handed, last_writer).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::ClaimHandoff { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a node of this pool claims a handoff",
            )),
            Request::Drain => {
                let agent = Arc::clone(&self.agent);
                tokio::spawn(async move { let _ = agent.drain().await; });
                Answer::Done
            }
            // The act runs on this node's own pool; a request for another pool's database answers `Elsewhere`.
            Request::Act(act) => match crate::cell::wire::run(self.agent.cell(), act).await {
                Ok(acted) => Answer::Acted(acted),
                Err(error) => Answer::refused(&error),
            },
            Request::Admin(_) | Request::Lifecycle(_) => Answer::refused(&Anomaly::new(
                AnomalyCategory::Unsupported, "rtdb.multi/not-control", "Admin and lifecycle requests go to the control process, not a node",
            )),
        };
        let _ = peer::write_frame(&mut stream, &answer).await;
    }
}

impl NodeHandler {
    async fn splice(&self, mut stream: Box<dyn Transport>, inc: Inc, splice: Splice, epoch: u64, in_use: crate::agent::InUse) {
        let target = match splice.protocol {
            Protocol::Pgwire => Some(self.listeners.pgwire),
            Protocol::FlightSql => self.listeners.flight_sql,
        };
        let Some(target) = target else {
            let _ = peer::write_frame(&mut stream, &Answer::Verdict(Verdict::Redirect { to: None })).await;
            return;
        };
        let Ok(mut local) = TcpStream::connect(target).await else {
            let _ = peer::write_frame(&mut stream, &Answer::Verdict(Verdict::Redirect { to: None })).await;
            return;
        };
        let _ = local.set_nodelay(true);
        if peer::write_frame(&mut stream, &Answer::Verdict(Verdict::Accept { epoch })).await.is_err() { return; }
        if splice.protocol == Protocol::Pgwire {
            let vouched = splice.vouched.map(|vouched| (vouched.principal, vouched.read_only));
            let Ok(startup) = self.rewrite_startup(&mut stream, inc, vouched).await else { return };
            if local.write_all(&startup).await.is_err() { return; }
        }
        let _ = tokio::io::copy_bidirectional(&mut stream, &mut local).await;
        drop(in_use);
    }

    /// Reads the client's startup through the splice and points it at the incarnation, vouching if asked.
    async fn rewrite_startup(&self, stream: &mut Box<dyn Transport>, inc: Inc, vouched: Option<(String, bool)>) -> Result<Vec<u8>> {
        let length = stream.read_i32().await.map_err(peer::io)?;
        let length = usize::try_from(length).ok().filter(|length| (8..=MAXIMUM_STARTUP_BYTES).contains(length))
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/startup", "Startup message length is out of range"))?;
        let mut body = vec![0; length - 4];
        stream.read_exact(&mut body).await.map_err(peer::io)?;
        if i32::from_be_bytes(body[..4].try_into().expect("four bytes")) != PROTOCOL_3 {
            return Err(Anomaly::incorrect("rtdb.multi/startup", "A spliced session must start with protocol 3"));
        }
        let mut parameters = BTreeMap::new();
        let mut fields = body[4..].split(|byte| *byte == 0).map(|field| String::from_utf8_lossy(field).into_owned());
        while let (Some(key), Some(value)) = (fields.next(), fields.next()) {
            if key.is_empty() { break; }
            parameters.insert(key, value);
        }
        parameters.remove(CAPABILITY_PARAMETER);
        let database = catalog_name(inc);
        parameters.insert("database".into(), database.clone());
        if let Some((principal, read_only)) = vouched {
            parameters.insert("user".into(), principal.clone());
            parameters.insert(CAPABILITY_PARAMETER.into(), self.vouches.register(&database, principal, read_only));
        }
        Ok(crate::ingress::encode_startup(&parameters))
    }
}

fn done(result: Result<()>) -> Answer {
    match result {
        Ok(()) => Answer::Done,
        Err(error) => Answer::refused(&error),
    }
}
