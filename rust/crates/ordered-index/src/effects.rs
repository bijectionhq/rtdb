use futures::future::BoxFuture;
use rtdb_types::Result;

use super::tree::DecodedPage;

pub type DecodeWork = BoxFuture<'static, Result<DecodedPage>>;

pub trait DecodeScheduler: Send + Sync {
    fn decode(&self, work: DecodeWork) -> DecodeWork;
}

#[derive(Clone, Copy)]
pub struct OrderedIndexRuntime {
    pub decoder: &'static dyn DecodeScheduler,
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;

    pub(crate) const RUNTIME: OrderedIndexRuntime = OrderedIndexRuntime { decoder: &InlineDecode };

    struct InlineDecode;

    impl DecodeScheduler for InlineDecode {
        fn decode(&self, work: DecodeWork) -> DecodeWork { work }
    }
}
