use std::{collections::BTreeSet, future::Future, pin::pin, task::{Context, Poll, Waker}};

use rtdb_client_api::archive::{ArchiveHandle, ReplicationCursor};
use rtdb_history::archive::{Relation, SourceTip};
use rtdb_trust::capability::PoolSigner;
use rtdb_typed::replication::observation::{Captured, HostedCapture, Observation, encode, from_wire};
use rtdb_value::{coord::{Cut, TimedCut, Version}, error::UnavailableKind, timestamp::Timestamp};

use super::*;

const DATABASE: [u8; 16] = [7; 16];
const UNIT: [u8; 32] = [5; 32];

fn wait<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("nothing here waits"),
    }
}

fn cursor() -> ReplicationCursor {
    let tip = SourceTip {
        writer: [1; 32], database: DATABASE, incarnation: Some([2; 16]), ancestry: [3; 32], dependencies: BTreeSet::from([UNIT]),
        relations: vec![Relation { table: "app.notes".into(), place: vec![5] }], position: 9, timestamp_us: 90, digest: [4; 32],
    };
    from_wire(&encode(&tip).unwrap()).unwrap()
}

type Tampering = fn(&mut proto::ObserveTransitionsRequest, &mut proto::ObserveTransitionsReply);

/// A cell that signs what it is told to, and a custodian that reads the reply as an answer to `asks`.
struct Cell {
    writer: [u8; 32],
    says: DatabaseId,
    pool: &'static str,
    tampers: Tampering,
}

impl Default for Cell {
    fn default() -> Self { Self { writer: [1; 32], says: DatabaseId(DATABASE), pool: "pool", tampers: |_, _| {} } }
}

#[async_trait]
impl ArchiveSource for Cell {
    async fn capture(&self, request: ArchiveRequest, deliver: Delivery<'_>) -> Result<(), ArchiveError> {
        let signer = PoolSigner::new(1, &[7; 32]);
        let mut sent = proto::ObserveTransitionsRequest {
            database: "notes".into(), database_id: DATABASE.to_vec().into(), writer_epoch: Some(3),
            selection: provider::encode(&request)?.into(), nonce: vec![6; 32].into(),
        };
        let head = TimedCut { basis: Cut::new(DATABASE, 16), system_time: Timestamp(160) };
        let answered = HostedCapture {
            writer: self.writer, incarnation: [2; 16], closure_revision: [8; 32],
            capture: Captured { head, observation: Observation::Reconciled { position: 16, closed: BTreeSet::from([UNIT]) } },
        };
        let mut reply = proto::ObserveTransitionsReply { observation: encode(&answered).unwrap().into(), ..Default::default() };
        answer::seal_transitions(&mut reply, &sent, answer::Origin { cell: "cell", pool: self.pool }, &signer).unwrap();
        (self.tampers)(&mut sent, &mut reply);
        let custodian = StatingPool { cell: "cell".into(), pool: "pool".into(), signer: signer.slot() };
        deliver(custodian.read(self.says, &request, &sent, &reply)?);
        Ok(())
    }
}

fn erased(cell: Cell) -> Result<(Version, BTreeSet<[u8; 32]>), ArchiveError> {
    wait(ArchiveHandle::new(Arc::new(cell)).erased(&cursor(), |at, units| (at, units)))
}

#[test]
fn a_custodian_reads_only_what_its_pool_signed_for_this_request() {
    assert_eq!(erased(Cell::default()), Ok((Version(16), BTreeSet::from([UNIT]))));
    let tampering: [Tampering; 4] = [
        |_, reply| reply.observation = vec![b'{'; 8].into(),
        |_, reply| reply.seal.clear(),
        |sent, _| sent.nonce = vec![9; 32].into(),
        |sent, _| sent.writer_epoch = Some(4),
    ];
    for tampers in tampering {
        assert_eq!(erased(Cell { tampers, ..Cell::default() }), Err(ArchiveError::Corrupt));
    }
    assert_eq!(erased(Cell { pool: "elsewhere", ..Cell::default() }), Err(ArchiveError::Corrupt));
}

#[test]
fn a_signed_answer_of_another_database_or_writer_moves_no_copy() {
    assert_eq!(erased(Cell { says: DatabaseId([8; 16]), ..Cell::default() }), Err(ArchiveError::Corrupt));
    assert_eq!(erased(Cell { writer: [9; 32], ..Cell::default() }), Err(ArchiveError::SourceChanged));
}

#[test]
fn a_refusal_of_the_cell_says_what_the_custodian_can_do() {
    let told = |kind: Kind| refused(&Anomaly::from_code(kind.code(), "told"));
    assert_eq!(told(Kind::Busy(BusyKind::ErasureBehind)), ArchiveError::ClosurePending);
    assert_eq!(told(Kind::Busy(BusyKind::ResourceExhausted)), ArchiveError::TooLarge);
    assert_eq!(told(Kind::Conflict(ConflictKind::WriterEpochStale)), ArchiveError::SourceChanged);
    assert_eq!(told(Kind::Conflict(ConflictKind::Suspended)), ArchiveError::Unavailable);
    assert_eq!(told(Kind::Route(RouteRefusal::NoWriter)), ArchiveError::Unavailable);
    assert_eq!(told(Kind::Unavailable(UnavailableKind::Unavailable)), ArchiveError::Unavailable);
}
