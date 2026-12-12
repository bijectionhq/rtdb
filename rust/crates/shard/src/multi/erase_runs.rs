//! Receipt waiters for one live scoped erase at a coordinator (R87 E1).

use std::{collections::{BTreeMap, btree_map::Entry}, sync::{Arc, Mutex}, task::{Context, Poll}};

use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::{anchors::scoped_plan, transact::{GuardedWrite, Receipt}};
use rtdb_value::{error::Result, labels::DecisionVisibility, timestamp::Timestamp};
use tokio::sync::oneshot;

use crate::{ErasePlan, ShardRequest};

type Sender = oneshot::Sender<Result<Receipt>>;

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Authority {
    Plain,
    Restricted(DecisionVisibility),
    Granted(Timestamp),
}

impl From<&ShardRequest> for Authority {
    fn from(request: &ShardRequest) -> Self {
        match request {
            ShardRequest::Plain(_) => Self::Plain,
            ShardRequest::Restricted { visibility, .. } => Self::Restricted(visibility.clone()),
            ShardRequest::Granted { expiry, .. } => Self::Granted(*expiry),
        }
    }
}

pub(crate) fn scoped_run(coordinator: ShardId, request: &GuardedWrite) -> Option<ErasePlan> {
    let (_, submit) = request.adapter_submit()?;
    (!submit.erased_anchor_keys().ok()?.is_empty()).then(|| ErasePlan {
        coordinator, plan: scoped_plan(&request.key),
    })
}

#[derive(Default)]
pub(crate) struct EraseRuns {
    runs: Mutex<BTreeMap<ErasePlan, Run>>,
}

struct Run {
    accepting: bool,
    original: GuardedWrite,
    authority: Authority,
    request_identity: ([u8; 32], Option<[u8; 32]>, Option<[u8; 32]>),
    reply: Sender,
    waiters: Vec<(GuardedWrite, Sender)>,
}

pub(crate) enum Admission {
    Start(RunLeader),
    Join,
    Separate(Sender),
}

impl EraseRuns {
    pub(crate) fn admit(
        self: &Arc<Self>, key: ErasePlan, request: &GuardedWrite, authority: Authority, reply: Sender,
    ) -> Admission {
        let Ok(body) = request.logical_sha256() else { return Admission::Separate(reply) };
        let request_identity = (body, request.request_digest, request.receipt_namespace(None));
        let mut runs = self.runs.lock().unwrap_or_else(|error| error.into_inner());
        match runs.entry(key) {
            Entry::Occupied(mut entry) if entry.get().accepting && entry.get().authority == authority && entry.get().request_identity == request_identity => {
                entry.get_mut().waiters.push((request.clone(), reply));
                Admission::Join
            }
            Entry::Occupied(_) => Admission::Separate(reply),
            Entry::Vacant(entry) => {
                entry.insert(Run { accepting: true, original: request.clone(), authority, request_identity, reply, waiters: Vec::new() });
                Admission::Start(RunLeader { key, runs: Arc::clone(self), ended: false })
            }
        }
    }
}

pub(crate) struct RunLeader {
    key: ErasePlan,
    runs: Arc<EraseRuns>,
    ended: bool,
}

impl RunLeader {
    pub(crate) fn finish(mut self, result: Result<Receipt>) {
        self.end(result);
    }

    fn end(&mut self, result: Result<Receipt>) {
        let run = self.runs.runs.lock().unwrap_or_else(|error| error.into_inner()).remove(&self.key);
        self.ended = true;
        if let Some(run) = run {
            for (request, reply) in run.waiters {
                let answer = match &result {
                    Ok(receipt) => receipt.replay_for(&run.original, &request),
                    Err(error) => Err(error.clone()),
                };
                drop(reply.send(answer));
            }
            drop(run.reply.send(result));
        }
    }
}

impl crate::owner::reply::TrackedReply for RunLeader {
    fn is_closed(&self) -> bool {
        let mut runs = self.runs.runs.lock().unwrap_or_else(|error| error.into_inner());
        runs.get_mut(&self.key).is_none_or(|run| {
            let closed = run.reply.is_closed() && run.waiters.iter().all(|(_, reply)| reply.is_closed());
            run.accepting &= !closed;
            closed
        })
    }

    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut runs = self.runs.runs.lock().unwrap_or_else(|error| error.into_inner());
        let Some(run) = runs.get_mut(&self.key) else { return Poll::Ready(()) };
        let mut closed = run.reply.poll_closed(cx).is_ready();
        for (_, reply) in &mut run.waiters {
            closed &= reply.poll_closed(cx).is_ready();
        }
        run.accepting &= !closed;
        if closed { Poll::Ready(()) } else { Poll::Pending }
    }

    fn send(self: Box<Self>, answer: Result<Receipt>) {
        (*self).finish(answer);
    }
}

impl Drop for RunLeader {
    fn drop(&mut self) {
        if !self.ended {
            self.end(Err(rtdb_writer::writer::pipeline_closed()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::Anomaly;

    fn request() -> GuardedWrite {
        GuardedWrite::adapter([4; 32], rtdb_typed::submit::Submit {
            database_id: [1; 32], retry_key: vec![1; 16], guards: Vec::new(), ops: Vec::new(), alternative: None, within: None,
        })
    }

    #[tokio::test]
    async fn scoped_retries_join_only_the_equally_authorized_live_run() {
        let runs = Arc::new(EraseRuns::default());
        let key = ErasePlan { coordinator: ShardId(1), plan: [7; 32] };
        let request = request();
        let (first, original) = oneshot::channel();
        let Admission::Start(leader) = runs.admit(key, &request, Authority::Plain, first) else { panic!("first caller leads"); };
        let (second, retry) = oneshot::channel();
        assert!(matches!(runs.admit(key, &request, Authority::Plain, second), Admission::Join));
        let (restricted, _) = oneshot::channel();
        assert!(matches!(runs.admit(key, &request, Authority::Granted(Timestamp(33)), restricted), Admission::Separate(_)));

        let mut conflicting = request.clone();
        conflicting.request_digest = Some([9; 32]);
        let (different, _) = oneshot::channel();
        assert!(matches!(runs.admit(key, &conflicting, Authority::Plain, different), Admission::Separate(_)));

        let error = Anomaly::from_code(crate::errors::RESTORING, "The database entered restore");
        leader.finish(Err(error.clone()));
        assert_eq!(original.await.unwrap().unwrap_err().code, error.code);
        assert_eq!(retry.await.unwrap().unwrap_err().code, error.code);
        let (next, _) = oneshot::channel();
        assert!(matches!(runs.admit(key, &request, Authority::Plain, next), Admission::Start(_)));
    }
    #[tokio::test]
    async fn cancellation_waits_for_the_last_joiner_and_seals_the_run() {
        use crate::owner::reply::TrackedReply;

        let runs = Arc::new(EraseRuns::default());
        let key = ErasePlan { coordinator: ShardId(1), plan: [7; 32] };
        let request = request();
        let (first, original) = oneshot::channel();
        let Admission::Start(mut leader) = runs.admit(key, &request, Authority::Plain, first) else { panic!("first caller leads"); };
        let (second, retry) = oneshot::channel();
        assert!(matches!(runs.admit(key, &request, Authority::Plain, second), Admission::Join));
        drop(original);
        let wait = futures::future::poll_fn(|cx| leader.poll_closed(cx));
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());
        drop(retry);
        wait.await;
        let (later, _answer) = oneshot::channel();
        assert!(matches!(runs.admit(key, &request, Authority::Plain, later), Admission::Separate(_)));
    }

}
