use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_query_scan::{FragmentDepth, FragmentDispatch, FragmentReply, ScanFragment, ScanFragmenter};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use tokio::task::JoinHandle;

pub struct ScanDispatch(pub Arc<dyn ScanFragmenter>);

#[async_trait]
impl ScanFragmenter for ScanDispatch {
    fn depth(&self, database: &str, table: &TableRef, bytes: u64) -> Option<FragmentDepth> {
        self.0.depth(database, table, bytes)
    }

    async fn dispatch(&self, fragment: &ScanFragment) -> Result<Option<Vec<u8>>> {
        self.0.dispatch(fragment).await
    }

    async fn dispatch_reply(&self, fragment: &ScanFragment, memory: &Arc<MemoryBudget>) -> Result<Option<FragmentReply>> {
        self.0.dispatch_reply(fragment, memory).await
    }

    fn start(&self, work: FragmentDispatch) -> FragmentDispatch {
        start(work)
    }
}

fn start(work: FragmentDispatch) -> FragmentDispatch {
    let dispatch = Dispatch(tokio::spawn(work));
    Box::pin(dispatch.answer())
}

struct Dispatch(JoinHandle<Result<Option<FragmentReply>>>);

impl Dispatch {
    async fn answer(mut self) -> Result<Option<FragmentReply>> {
        (&mut self.0).await.map_err(|error| {
            Anomaly::from_code(crate::errors::FRAGMENT_DISPATCH, format!("A fragment dispatch did not complete: {}", rtdb_effects::task_stopped(&error)))
        })?
    }
}

impl Drop for Dispatch {
    fn drop(&mut self) { self.0.abort(); }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn dropping_the_fragment_answer_stops_in_flight_work() {
        let (started, running) = oneshot::channel();
        let (held, released) = oneshot::channel::<()>();
        let response = start(Box::pin(async move {
            let _held = held;
            started.send(()).unwrap();
            std::future::pending().await
        }));
        running.await.unwrap();
        drop(response);
        assert!(released.await.is_err());
    }
}
