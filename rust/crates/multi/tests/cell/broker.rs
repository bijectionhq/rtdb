use std::{collections::BTreeMap, io, net::SocketAddr, sync::Arc, time::Duration};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Point {
    Manifest(String),
    CheckpointCapture(String),
    StoreReply(String),
    StopRenewing(String),
    Heartbeat { owner: String, sequence: u64 },
    RenewalsStopped(String),
    DirectoryClaim { deployment: String, holder: String },
    DirectoryRenewal { member: String, expires_at_ms: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub(super) enum Decision { Deliver, Drop }

#[derive(Default)]
pub(super) struct Broker {
    armed: Mutex<BTreeMap<Point, oneshot::Sender<Paused>>>,
}

pub(super) struct Ticket {
    point: Point,
    paused: oneshot::Receiver<Paused>,
}

pub(super) struct Paused {
    pub payload: Value,
    decide: oneshot::Sender<Decision>,
    consumed: oneshot::Receiver<()>,
}

impl Ticket {
    pub async fn reached(self) -> Paused {
        tokio::time::timeout(Duration::from_secs(15), self.paused).await
            .unwrap_or_else(|_| panic!("timed out waiting for {:?}", self.point))
            .unwrap_or_else(|_| panic!("{:?} ended before reaching its gate", self.point))
    }
}

impl Paused {
    pub async fn expect_abandoned(self) {
        let Self { decide, consumed, .. } = self;
        assert!(tokio::time::timeout(Duration::from_secs(15), consumed).await
            .expect("a provider did not abandon its pending reply").is_err());
        assert!(decide.is_closed());
    }

    pub async fn complete(self, decision: Decision) -> bool {
        if self.decide.send(decision).is_err() { return false; }
        tokio::time::timeout(Duration::from_secs(15), self.consumed).await
            .expect("a provider did not consume its scheduled reply").is_ok()
    }
}

impl Broker {
    pub fn arm(&self, point: Point) -> Ticket {
        let (ready, paused) = oneshot::channel();
        assert!(self.armed.lock().insert(point.clone(), ready).is_none(), "duplicate gate for {point:?}");
        Ticket { point, paused }
    }

    async fn decision(&self, point: Point, payload: Value) -> (Decision, Option<oneshot::Sender<()>>) {
        let armed = self.armed.lock().remove(&point);
        let Some(armed) = armed else { return (Decision::Deliver, None); };
        let (decide, decision) = oneshot::channel();
        let (ack, consumed) = oneshot::channel();
        if armed.send(Paused { payload, decide, consumed }).is_err() { return (Decision::Deliver, None); }
        (decision.await.unwrap_or(Decision::Deliver), Some(ack))
    }

    pub async fn release_provider(&self, point: Point, payload: Value) -> Decision {
        let (decision, ack) = self.decision(point, payload).await;
        if let Some(ack) = ack { let _ = ack.send(()); }
        decision
    }

    pub async fn serve(self: Arc<Self>, listener: TcpListener, stop: CancellationToken) {
        let mut peers = JoinSet::<io::Result<()>>::new();
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                Some(result) = peers.join_next(), if !peers.is_empty() => {
                    if let Err(error) = result.unwrap() {
                        assert!(matches!(error.kind(), io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe | io::ErrorKind::UnexpectedEof), "{error}");
                    }
                }
                accepted = listener.accept() => {
                    let (peer, _) = accepted.unwrap();
                    let broker = self.clone();
                    peers.spawn(async move { broker.serve_peer(peer).await });
                }
            }
        }
    }

    async fn serve_peer(&self, stream: TcpStream) -> io::Result<()> {
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        if stream.read_line(&mut line).await? == 0 { return Ok(()); }
        let Observation { point, payload } = serde_json::from_str(&line)?;
        let (decision, ack) = tokio::select! {
            biased;
            early = stream.read_u8() => return match early {
                Ok(_) => Err(io::Error::other("provider acknowledged before receiving a decision")),
                Err(error) => Err(error),
            },
            decision = self.decision(point, payload) => decision,
        };
        stream.write_all(&[decision as u8]).await?;
        if stream.read_u8().await? != 1 { return Err(io::Error::other("invalid completion acknowledgement")); }
        if let Some(ack) = ack { let _ = ack.send(()); }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Observation { point: Point, payload: Value }

pub(super) async fn report(address: SocketAddr, point: Point, payload: Value) -> io::Result<Decision> {
    let mut stream = TcpStream::connect(address).await?;
    let mut request = serde_json::to_vec(&Observation { point, payload })?;
    request.push(b'\n');
    stream.write_all(&request).await?;
    let decision = match stream.read_u8().await? {
        n if n == Decision::Deliver as u8 => Decision::Deliver,
        n if n == Decision::Drop as u8 => Decision::Drop,
        _ => return Err(io::Error::other("unknown completion decision")),
    };
    stream.write_all(&[1]).await?;
    Ok(decision)
}

#[tokio::test]
async fn hosted_broker_waits_for_the_selected_reply_and_its_consumption() {
    let broker = Arc::new(Broker::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(broker.clone().serve(listener, stop.clone()));
    let selected = Point::Manifest("holder".into());
    let ticket = broker.arm(selected.clone());
    let reporting = tokio::spawn(report(addr, selected, Value::from("durable")));
    let paused = ticket.reached().await;
    assert_eq!(paused.payload, Value::from("durable"));
    assert!(!reporting.is_finished());
    let unselected = report(addr, Point::Manifest("other".into()), Value::Null).await.unwrap();
    assert_eq!(unselected, Decision::Deliver);
    assert!(paused.complete(Decision::Drop).await);
    assert_eq!(reporting.await.unwrap().unwrap(), Decision::Drop);
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn hosted_broker_abandons_a_disconnected_provider_before_releasing_it() {
    let broker = Arc::new(Broker::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(broker.clone().serve(listener, stop.clone()));
    let point = Point::StoreReply("holder".into());
    let ticket = broker.arm(point.clone());
    let mut socket = TcpStream::connect(addr).await.unwrap();
    let mut observation = serde_json::to_vec(&Observation { point, payload: Value::Null }).unwrap();
    observation.push(b'\n');
    socket.write_all(&observation).await.unwrap();
    let paused = ticket.reached().await;
    drop(socket);
    paused.expect_abandoned().await;
    stop.cancel();
    server.await.unwrap();
}
