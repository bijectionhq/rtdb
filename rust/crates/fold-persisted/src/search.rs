//! Live search state and the delta exchanged with its builder.

use std::sync::Arc;

#[derive(Clone)]
pub struct PreparedSearchDelta<B> {
    pub encoded: bytes::Bytes,
    pub batch: B,
}

pub enum SearchDelta<B> {
    Prepared(PreparedSearchDelta<B>),
    Replayed(bytes::Bytes),
}

#[derive(Clone)]
pub struct ServingSearch(Arc<dyn std::any::Any + Send + Sync>);

impl ServingSearch {
    pub fn new(index: impl std::any::Any + Send + Sync) -> Self { Self(Arc::new(index)) }
    pub fn get<T: std::any::Any>(&self) -> Option<&T> { self.0.downcast_ref() }
}

impl std::fmt::Debug for ServingSearch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServingSearch").finish_non_exhaustive()
    }
}
