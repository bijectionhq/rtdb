//! Authenticated router directory reads on PeerPort.

use std::{future::Future, sync::Arc};
use rtdb_grpc::admission::Admitted;
use rtdb_value::ending::{Stop, WriteState};
use tonic::{Response, Status};

use crate::cell::heads::route::{BoundHeads, NodeHeads};
use crate::protocol::{RefusalEffect, release::UnaryAnswer, status::{cancelled_status, status_from_anomaly, status_from_external, unsupported_status}};

pub const MAX_MESSAGE_BYTES: usize = crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES;

#[derive(Clone, Default)]
pub struct CellRoutes {
    pub heads: Option<Arc<NodeHeads>>,
}

#[derive(Clone)]
pub struct Observations(CellRoutes);

async fn run<T>(admitted: &Admitted, work: impl Future<Output = T>, effect: RefusalEffect) -> Result<T, Status> {
    admitted.cancellation().run_until_cancelled(work).await.ok_or_else(|| cancelled_status(effect))
}

impl Observations {
    pub fn new(routes: CellRoutes) -> Self { Self(routes) }

    fn refusal(_: &str, status: Status) -> Status { status_from_external(status, RefusalEffect::NotApplied) }

    fn stopped(stop: Stop, write: WriteState) -> Status {
        status_from_anomaly(rtdb_grpc::status::stopped(stop, write), RefusalEffect::NotApplied)
    }

    fn directory(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Result<BoundHeads, Status> {
        let route = self.0.heads.as_ref()
            .ok_or_else(|| unsupported_status("cell.directory", "Cell directory reads are not served on this listener"))?;
        Ok(route.bind(Arc::clone(admitted.principal()), writer_epoch))
    }

    fn response<T>(&self, answer: UnaryAnswer<T>) -> Result<Response<T>, Status> {
        Ok(Response::new(answer.into_reply()))
    }
}

mod peer;
pub use peer::{PeerDirectory, PeerDirectoryVerbs};
