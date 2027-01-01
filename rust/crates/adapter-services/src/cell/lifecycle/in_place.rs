//! One order that takes a serving database back to one of its versions.
//!
//! It stops the writer, compares the head that stopped with the one that the caller judged, restores, and lets the database serve
//! again. Each step is an order of the desk under a key made from the caller's, so a repeat goes on where the last attempt was
//! cut short and a finished one is answered from the receipts of its steps. No caller has to know the steps.
//!
//! Whatever the restore was refused for, the suspension is lifted before the caller hears of it. So the database is restored, or
//! serves as before. It stays suspended only behind an answer that leaves the order open, and a repeat ends that.

use bytes::Bytes;
use rtdb_cell_registers::records::{Db, RestoreBasis, RestoreStatement, ScopeRef};
use rtdb_storage_encoding::coord::TerminalCut;
use sha2::{Digest, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod in_place_w40_step;

use super::{Done, Ordered, Request};
use crate::protocol::decode::{admin::{DecodedDatabaseRestore, DecodedDatabaseSuspend}, cell::{DecodedRestore, DecodedResume}};
use crate::protocol::proto::{self, Reason};
use crate::protocol::{Outcome as Reply, lifecycle::unavailable, status::Refused};

/// How often one attempt follows the head. Only an erase moves the head of a suspended database.
const HEADS_FOLLOWED: usize = 8;

/// Gives the steps of a restore to the desk, for one caller.
#[async_trait::async_trait]
pub(super) trait Orders: Send + Sync {
    async fn order(&self, step: Request) -> Ordered<Done>;

    /// Where the database is served now.
    async fn serving(&self, database: Db) -> Reply<proto::ServingScope>;
}

/// The suspension that an attempt began, or that the first attempt of the same order did.
struct Stopped<'a> {
    order: &'a DecodedDatabaseRestore,
    scope: ScopeRef,
    retry_key: Bytes,
    fence: TerminalCut,
    head_version: u64,
}

/// What became of the suspension.
enum Lifted {
    Resumed(proto::ServingScope),
    /// It stood no more. A restore ended it, or somebody else did.
    Over,
}

/// What the answer to one resume says of the next.
enum Lifting {
    Done(Lifted),
    /// Another head stands, under which the suspension can be lifted.
    Follow(TerminalCut),
    Unknown,
}

/// The answer names the scope that serves the database afterwards as the successor.
pub(super) async fn restore(orders: &dyn Orders, order: &DecodedDatabaseRestore) -> Ordered<proto::RestoreDone> {
    let stopped = Stopped::begin(orders, order).await?;
    if !stopped.is_at(order.expected_head) {
        stopped.lift(orders).await?;
        return Err(Refused::settled(stopped.moved()));
    }
    match orders.order(Request::Restore(stopped.restore())).await {
        Ok(Done::Restored(done)) => stopped.restored(orders, done).await,
        Ok(_) => Err(Refused::open(unavailable())),
        Err(refused) => Err(stopped.refused(orders, refused).await?),
    }
}

impl<'a> Stopped<'a> {
    async fn begin(orders: &dyn Orders, order: &'a DecodedDatabaseRestore) -> Ordered<Self> {
        let retry_key = step_key(order, b"suspend", None);
        let Done::Suspended(receipt) = orders.order(Request::SuspendDatabase(DecodedDatabaseSuspend { writer_epoch: None, database: order.database, retry_key: retry_key.clone() })).await? else {
            return Err(Refused::open(unavailable()));
        };
        let reference = receipt.scope.as_ref().and_then(|scope| scope.r#ref.as_ref()).ok_or_else(|| Refused::open(unavailable()))?;
        if !in_place_w40_step::suspension_bound(reference.database_id.as_ref() == order.database.0.as_bytes(), receipt.retry_key == retry_key) {
            return Err(Refused::open(unavailable()));
        }
        let scope = ScopeRef { database_id: order.database, writer_epoch: reference.writer_epoch };
        let fence = receipt.fence_cut.as_ref().filter(|cut| cut.database_id == reference.database_id)
            .and_then(cut).ok_or_else(|| Refused::open(unavailable()))?;
        Ok(Self { order, scope, retry_key, fence, head_version: receipt.fence_head_version })
    }

    fn is_at(&self, judged: Option<TerminalCut>) -> bool {
        in_place_w40_step::restore_matches(head(self.fence), judged.map(head))
    }

    fn moved(&self) -> Reason {
        let head = proto::Cut {
            database_id: Bytes::copy_from_slice(self.scope.database_id.0.as_bytes()),
            position: Some(self.fence.position), time_micros: self.fence.time_micros,
        };
        Reason::HeadMoved(proto::HeadMoved { head: Some(head), head_version: self.head_version, held: None })
    }

    fn restore(&self) -> DecodedRestore {
        let scope = self.scope;
        DecodedRestore {
            scope,
            target: self.order.target,
            retry_key: self.order.retry_key.clone(),
            statement: RestoreStatement {
                restored: scope.database_id,
                basis: RestoreBasis::Suspension { writer_epoch: scope.writer_epoch, retry_key: self.retry_key.to_vec(), fence: self.fence },
            },
            mode: Some(proto::LifecycleMode::Order),
        }
    }

    /// A restore to the head undoes nothing and leaves the suspension.
    async fn restored(&self, orders: &dyn Orders, mut done: proto::RestoreDone) -> Ordered<proto::RestoreDone> {
        if done.restored.is_none() {
            done.successor = Some(match self.lift(orders).await? {
                Lifted::Resumed(scope) => scope,
                Lifted::Over => orders.serving(self.scope.database_id).await.map_err(Refused::open)?,
            });
        }
        Ok(done)
    }

    /// What the caller hears of a refused restore, once the suspension is lifted.
    async fn refused(&self, orders: &dyn Orders, refused: Refused) -> Ordered<Refused> {
        let resumed = matches!(self.lift(orders).await?, Lifted::Resumed(_));
        Ok(if resumed {
            Refused::settled(refused.reason().clone())
        } else {
            refused
        })
    }

    fn resume(&self, head: TerminalCut) -> DecodedResume {
        DecodedResume {
            scope: self.scope, retry_key: step_key(self.order, b"resume", Some(head)),
            suspension_retry_key: self.retry_key.clone(), expected: head,
        }
    }

    async fn lift(&self, orders: &dyn Orders) -> Ordered<Lifted> {
        let mut head = self.fence;
        for _ in 0..HEADS_FOLLOWED {
            match lifting(head, orders.order(Request::Resume(self.resume(head))).await)? {
                Lifting::Done(lifted) => return Ok(lifted),
                Lifting::Follow(stands) => head = stands,
                Lifting::Unknown => break,
            }
        }
        Err(Refused::open(unavailable()))
    }
}

fn head(cut: TerminalCut) -> in_place_w40_step::Head { (cut.position, cut.time_micros) }

/// What the answer to the resume under the head `asked` says.
fn lifting(asked: TerminalCut, answer: Ordered<Done>) -> Ordered<Lifting> {
    let refused = match answer {
        Ok(Done::Resumed(proto::ResumptionReceipt { successor: Some(scope), .. })) => return Ok(Lifting::Done(Lifted::Resumed(scope))),
        Ok(_) => return Ok(Lifting::Unknown),
        Err(refused) => refused,
    };
    lift_refusal(asked, refused.reason())
}

fn lift_refusal(asked: TerminalCut, reason: &Reason) -> Ordered<Lifting> {
    match reason {
        Reason::HeadMoved(moved) => Ok(follow(asked, moved.head.as_ref().and_then(cut))),
        Reason::Gone(_) | Reason::WriterEpochStale(_) | Reason::Suspended(_) => Ok(Lifting::Done(Lifted::Over)),
        reason => Err(Refused::open(reason.clone())),
    }
}

fn follow(asked: TerminalCut, stands: Option<TerminalCut>) -> Lifting {
    in_place_w40_step::followed(head(asked), stands.map(head))
        .map_or(Lifting::Unknown, |(position, time_micros)| Lifting::Follow(TerminalCut { position, time_micros }))
}

fn cut(told: &proto::Cut) -> Option<TerminalCut> {
    Some(TerminalCut { position: told.position?, time_micros: told.time_micros })
}

/// The key of one step. It keeps the time of the caller's key, by which the desk ages it, and covers all that the order says, so
/// another order under the same key never goes on from the steps of this one.
fn step_key(order: &DecodedDatabaseRestore, step: &[u8], head: Option<TerminalCut>) -> Bytes {
    let mut digest = Sha256::new();
    let mut field = |bytes: &[u8]| {
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(bytes);
    };
    field(b"rtdb/restore-in-place/v1");
    field(step);
    field(order.database.0.as_bytes());
    field(&order.retry_key);
    for cut in [Some(order.target), order.expected_head, head] {
        field(&cut.map_or_else(Vec::new, |cut| cut.position.to_be_bytes().to_vec()));
        field(&cut.and_then(|cut| cut.time_micros).map_or_else(Vec::new, |time| time.to_be_bytes().to_vec()));
    }
    let made_at = in_place_w40_step::retry_prefix(order.retry_key.get(..8), &[]);
    [made_at, digest.finalize().as_ref()].concat().into()
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use parking_lot::Mutex;

    use super::*;
    use crate::protocol::proto::Empty;

    const DB: Db = Db(uuid::Uuid::from_u128(7));

    /// Answers the steps from a list, and keeps them.
    #[derive(Default)]
    struct Scripted { answers: Mutex<VecDeque<Ordered<Done>>>, steps: Mutex<Vec<Request>> }

    #[async_trait::async_trait]
    impl Orders for Scripted {
        async fn order(&self, step: Request) -> Ordered<Done> {
            let mut answer = self.answers.lock().pop_front().expect("the test answers every step");
            if let (Request::SuspendDatabase(order), Ok(Done::Suspended(receipt))) = (&step, &mut answer) {
                receipt.retry_key = order.retry_key.clone();
            }
            self.steps.lock().push(step);
            answer
        }

        async fn serving(&self, _: Db) -> Reply<proto::ServingScope> { Ok(scope(9)) }
    }

    fn scope(writer_epoch: u64) -> proto::ServingScope {
        proto::ServingScope::placed(proto::ScopeRef { database_id: Bytes::copy_from_slice(DB.0.as_bytes()), writer_epoch }, "p", "c")
    }

    fn at(position: u64) -> TerminalCut { TerminalCut { position, time_micros: Some(5) } }

    fn wire(position: u64) -> proto::Cut {
        proto::Cut { database_id: Bytes::copy_from_slice(DB.0.as_bytes()), position: Some(position), time_micros: Some(5) }
    }

    fn order() -> DecodedDatabaseRestore {
        DecodedDatabaseRestore {
            database: DB, target: at(4), expected_head: None,
            retry_key: Bytes::from([1u64.to_be_bytes(), [2; 8]].concat()),
        }
    }

    fn suspended(position: u64) -> Ordered<Done> {
        Ok(Done::Suspended(proto::SuspensionReceipt { scope: Some(scope(3)), fence_cut: Some(wire(position)), fence_head_version: 6, ..Default::default() }))
    }

    fn resumed() -> Ordered<Done> { Ok(Done::Resumed(proto::ResumptionReceipt { successor: Some(scope(4)), ..Default::default() })) }

    fn restored(rewound: bool) -> Ordered<Done> {
        Ok(Done::Restored(proto::RestoreDone {
            restored: rewound.then(Default::default), successor: Some(scope(3)), ..Default::default()
        }))
    }

    fn head_moved(position: u64) -> Ordered<Done> {
        Err(Refused::settled(Reason::HeadMoved(proto::HeadMoved { head: Some(wire(position)), ..Default::default() })))
    }

    async fn run(order: &DecodedDatabaseRestore, answers: impl IntoIterator<Item = Ordered<Done>>) -> (Ordered<proto::RestoreDone>, Vec<Request>) {
        let orders = Scripted { answers: Mutex::new(answers.into_iter().collect()), steps: Mutex::default() };
        let told = restore(&orders, order).await;
        assert!(orders.answers.lock().is_empty(), "every answer is asked for");
        (told, orders.steps.into_inner())
    }

    #[tokio::test]
    async fn a_restore_runs_under_the_suspension_that_it_began_and_a_repeat_gives_the_same_orders() {
        let (told, steps) = run(&order(), [suspended(12), restored(true)]).await;
        assert_eq!(told.unwrap().successor, Some(scope(3)));
        let [Request::SuspendDatabase(suspend), Request::Restore(restore)] = &steps[..] else { panic!("{steps:?}") };
        assert_eq!((restore.target, &restore.retry_key), (at(4), &order().retry_key));
        assert_eq!(restore.statement.basis, RestoreBasis::Suspension { writer_epoch: 3, retry_key: suspend.retry_key.to_vec(), fence: at(12) });
        assert_eq!(run(&order(), [suspended(12), restored(true)]).await.1, steps);
    }

    #[tokio::test]
    async fn a_database_that_never_had_a_writer_is_restored_under_the_epoch_0_and_serves_again() {
        let Ok(Done::Suspended(told)) = suspended(4) else { panic!() };
        let unwritten = Ok(Done::Suspended(proto::SuspensionReceipt { scope: Some(scope(0)), ..told }));
        let (told, steps) = run(&order(), [unwritten, restored(false), resumed()]).await;
        assert_eq!(told.unwrap().successor, Some(scope(4)));
        let [_, Request::Restore(restore), Request::Resume(resume)] = &steps[..] else { panic!("{steps:?}") };
        assert_eq!((restore.scope.writer_epoch, resume.scope.writer_epoch), (0, 0));
        assert!(matches!(restore.statement.basis, RestoreBasis::Suspension { writer_epoch: 0, .. }));
    }

    #[tokio::test]
    async fn a_foreign_suspension_or_fence_cannot_authorize_a_restore() {
        let foreign = Bytes::from(vec![8; 16]);
        let Ok(Done::Suspended(mut receipt)) = suspended(12) else { panic!() };
        let mut wrong_cut = receipt.clone();
        wrong_cut.fence_cut.as_mut().unwrap().database_id = foreign.clone();
        receipt.scope.as_mut().unwrap().r#ref.as_mut().unwrap().database_id = foreign;
        let unscoped = proto::SuspensionReceipt { scope: None, ..wrong_cut.clone() };
        for invalid in [receipt, wrong_cut, unscoped] {
            let (told, steps) = run(&order(), [Ok(Done::Suspended(invalid))]).await;
            assert_eq!(told, Err(Refused::open(unavailable())));
            assert!(matches!(&steps[..], [Request::SuspendDatabase(_)]));
        }
    }

    #[tokio::test]
    async fn a_head_that_the_caller_did_not_judge_is_left_as_it_is() {
        let judged = DecodedDatabaseRestore { expected_head: Some(at(11)), ..order() };
        let (told, steps) = run(&judged, [suspended(12), resumed()]).await;
        assert!(matches!(told.unwrap_err().reason(), Reason::HeadMoved(moved) if moved.head == Some(wire(12)) && moved.head_version == 6));
        assert!(matches!(&steps[..], [Request::SuspendDatabase(_), Request::Resume(_)]), "{steps:?}");
        let untimed = DecodedDatabaseRestore { expected_head: Some(TerminalCut { position: 12, time_micros: None }), ..order() };
        assert!(run(&untimed, [suspended(12), restored(true)]).await.0.is_ok());
    }

    #[tokio::test]
    async fn a_restore_to_the_head_serves_again_and_follows_the_erases_until_then() {
        let (told, steps) = run(&order(), [suspended(4), restored(false), head_moved(5), resumed()]).await;
        assert_eq!(told.unwrap().successor, Some(scope(4)));
        let [_, _, Request::Resume(first), Request::Resume(second)] = &steps[..] else { panic!("{steps:?}") };
        assert_eq!((first.expected, second.expected), (at(4), at(5)));
        assert_ne!(first.retry_key, second.retry_key);
        let gone = Err(Refused::settled(Reason::Gone(Default::default())));
        assert_eq!(run(&order(), [suspended(4), restored(false), gone]).await.0.unwrap().successor, Some(scope(9)));
        assert_eq!(run(&order(), [suspended(4), restored(false), head_moved(4)]).await.0, Err(Refused::open(unavailable())));
    }

    #[tokio::test]
    async fn a_database_that_does_not_stop_is_not_restored() {
        let refused = Refused::settled(Reason::Forbidden(Empty {}));
        assert_eq!(run(&order(), [Err(refused.clone())]).await, (Err(refused), vec![Request::SuspendDatabase(DecodedDatabaseSuspend {
            writer_epoch: None, database: order().database, retry_key: step_key(&order(), b"suspend", None),
        })]));
    }

    #[test]
    fn a_step_key_covers_the_whole_order_and_keeps_its_time() {
        let key = |order: &DecodedDatabaseRestore| step_key(order, b"suspend", None);
        let first = key(&order());
        assert_eq!((first.len(), &first[..8]), (40, &1u64.to_be_bytes()[..]));
        let others = [
            DecodedDatabaseRestore { database: Db(uuid::Uuid::from_u128(8)), ..order() },
            DecodedDatabaseRestore { target: at(5), ..order() }, DecodedDatabaseRestore { expected_head: Some(at(4)), ..order() },
            DecodedDatabaseRestore { target: TerminalCut { position: 4, time_micros: None }, ..order() },
        ];
        for other in &others { assert_ne!(key(other), first); }
        assert_ne!(step_key(&order(), b"resume", None), first);
    }
}
