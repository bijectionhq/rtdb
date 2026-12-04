use rtdb_keys::storage::IoRegion;
use rtdb_ordered_index::{DecodeScheduler, DecodeWork, OrderedIndexRuntime};
use rtdb_types::Anomaly;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio_util::task::AbortOnDropHandle;

pub(super) const RUNTIME: OrderedIndexRuntime = OrderedIndexRuntime { decoder: &TokioDecode };

struct TokioDecode;

impl DecodeScheduler for TokioDecode {
    fn decode(&self, work: DecodeWork) -> DecodeWork {
        match Handle::try_current() {
            Ok(runtime) if runtime.runtime_flavor() == RuntimeFlavor::MultiThread => {
                let task = AbortOnDropHandle::new(runtime.spawn(IoRegion::inherit_reading(work)));
                Box::pin(async move {
                    task.await.map_err(|error| Anomaly::fault(
                        "rtdb.ordered-index/format", format!("Ordered index page decode task failed: {error}"),
                    ))?
                })
            }
            _ => work,
        }
    }
}
