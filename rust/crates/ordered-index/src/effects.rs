use std::{any::Any, future::Future, marker::PhantomData, sync::Arc};

use futures::future::BoxFuture;
use rtdb_value::error::Result;

use super::tree::DecodedPage;

pub type DecodeWork = BoxFuture<'static, Result<DecodedPage>>;

pub trait DecodeScheduler: Send + Sync {
    fn decode(&self, work: DecodeWork) -> DecodeWork;
}

#[derive(Clone, Copy)]
pub struct OrderedIndexRuntime {
    pub decoder: &'static dyn DecodeScheduler,
    pub caches: &'static dyn CacheSynchronization,
}

pub type ExclusiveValue = dyn Any + Send;
pub type MemoValue = Arc<dyn Any + Send + Sync>;
pub type MemoLoad<'a> = BoxFuture<'a, Result<MemoValue>>;

pub trait CacheSynchronization: Send + Sync {
    fn exclusive(&self, value: Box<ExclusiveValue>) -> Box<dyn ExclusiveState>;
    fn once(&self) -> Box<dyn MemoSlot>;
}

pub trait ExclusiveState: Send + Sync {
    /// Calls the operation once while it has exclusive access to the supplied state.
    fn with(&self, action: &mut dyn FnMut(&mut ExclusiveValue));
}

pub trait MemoSlot: Send + Sync {
    /// Shares a successful value with other readers. Failed or cancelled loads leave the slot available for retry.
    fn get_or_try_init<'a>(&'a self, load: MemoLoad<'a>) -> MemoLoad<'a>;
}

pub(super) struct Exclusive<T> {
    state: Box<dyn ExclusiveState>,
    value: PhantomData<fn() -> T>,
}

impl<T: Any + Send> Exclusive<T> {
    pub fn new(caches: &dyn CacheSynchronization, value: T) -> Self {
        Self { state: caches.exclusive(Box::new(value)), value: PhantomData }
    }

    pub fn with<R>(&self, action: impl FnOnce(&mut T) -> R) -> R {
        let mut action = Some(action);
        let mut result = None;
        self.state.with(&mut |state| {
            let state = state.downcast_mut::<T>().expect("exclusive state keeps its original type");
            result = Some(action.take().expect("exclusive state calls its operation once")(state));
        });
        result.expect("exclusive state ran the operation")
    }
}

pub(super) struct Memo<T> {
    slot: Box<dyn MemoSlot>,
    value: PhantomData<fn() -> T>,
}

impl<T: Any + Send + Sync> Memo<T> {
    pub fn new(caches: &dyn CacheSynchronization) -> Self {
        Self { slot: caches.once(), value: PhantomData }
    }

    pub async fn get_or_try_init(&self, load: impl Future<Output = Result<T>> + Send) -> Result<Arc<T>> {
        let load = Box::pin(async move { Ok(Arc::new(load.await?) as MemoValue) });
        let value = self.slot.get_or_try_init(load).await?;
        Ok(value.downcast::<T>().ok().expect("memo slot keeps its original type"))
    }
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;

    pub(crate) const RUNTIME: OrderedIndexRuntime = OrderedIndexRuntime {
        decoder: &InlineDecode,
        caches: &TestCaches,
    };

    struct InlineDecode;

    impl DecodeScheduler for InlineDecode {
        fn decode(&self, work: DecodeWork) -> DecodeWork { work }
    }

    struct TestCaches;

    impl CacheSynchronization for TestCaches {
        fn exclusive(&self, value: Box<ExclusiveValue>) -> Box<dyn ExclusiveState> {
            Box::new(parking_lot::Mutex::new(value))
        }

        fn once(&self) -> Box<dyn MemoSlot> {
            Box::new(tokio::sync::OnceCell::new())
        }
    }

    impl ExclusiveState for parking_lot::Mutex<Box<ExclusiveValue>> {
        fn with(&self, action: &mut dyn FnMut(&mut ExclusiveValue)) { action(self.lock().as_mut()); }
    }

    impl MemoSlot for tokio::sync::OnceCell<MemoValue> {
        fn get_or_try_init<'a>(&'a self, load: MemoLoad<'a>) -> MemoLoad<'a> {
            Box::pin(async move { tokio::sync::OnceCell::get_or_try_init(self, || load).await.cloned() })
        }
    }
}
