use std::sync::Arc;
use uuid::Uuid;

/// Ownership tag distinguishing anonymous vs authenticated callers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallerOwner {
    Anonymous,
    Authenticated(Uuid),
}

/// Authenticated caller identity without post-login provenance flags (Pass N N-7d).
pub struct Caller<P> {
    pub owner: CallerOwner,
    pub principal: Arc<P>,
    pub mac: Option<[u8; 32]>,
}
