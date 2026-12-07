use rtdb_unit_store::IoRegion;
use parking_lot::Mutex;
use rtdb_ordered_index::{
    CacheSynchronization, DecodeScheduler, DecodeWork, ExclusiveState, ExclusiveValue,
    MemoLoad, MemoSlot, MemoValue, OrderedIndexRuntime,
};
use rtdb_value::error::Anomaly;
use tokio::{runtime::{Handle, RuntimeFlavor}, sync::OnceCell};
use tokio_util::task::AbortOnDropHandle;

pub(super) const RUNTIME: OrderedIndexRuntime = OrderedIndexRuntime {
    decoder: &TokioDecode,
    caches: &TokioCaches,
};

struct TokioDecode;

impl DecodeScheduler for TokioDecode {
    fn decode(&self, work: DecodeWork) -> DecodeWork {
        match Handle::try_current() {
            Ok(runtime) if runtime.runtime_flavor() == RuntimeFlavor::MultiThread => {
                let task = AbortOnDropHandle::new(runtime.spawn(
                    rtdb_unit_store::delivery::PlaintextView::inherit(IoRegion::inherit_reading(work)),
                ));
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

struct TokioCaches;

impl CacheSynchronization for TokioCaches {
    fn exclusive(&self, value: Box<ExclusiveValue>) -> Box<dyn ExclusiveState> {
        Box::new(Locked(Mutex::new(value)))
    }

    fn once(&self) -> Box<dyn MemoSlot> {
        Box::new(Slot(OnceCell::new()))
    }
}

struct Locked(Mutex<Box<ExclusiveValue>>);

impl ExclusiveState for Locked {
    fn with(&self, action: &mut dyn FnMut(&mut ExclusiveValue)) { action(self.0.lock().as_mut()); }
}

struct Slot(OnceCell<MemoValue>);

impl MemoSlot for Slot {
    fn get_or_try_init<'a>(&'a self, load: MemoLoad<'a>) -> MemoLoad<'a> {
        Box::pin(async move { self.0.get_or_try_init(|| load).await.cloned() })
    }
}
