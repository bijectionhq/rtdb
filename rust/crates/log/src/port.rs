//! The one way from RTDB to a backend that changes a log (X-23).
//!
//! The backend is private to this module. What only reads takes it from [`Port::reading`]. A birth, a takeover, an adoption,
//! a trim and every end of a log take it from [`Port::changing`], which asks for the certificate of a pool's member. An append
//! and a park need the writer that a takeover or an adoption gave.
use std::sync::Arc;

use logkeeper::LogBackend;

use crate::{MutationError, StorageRefusal, adapter_step::{self, Standing}};

#[derive(Clone)]
pub(crate) struct Port {
    backend: Arc<dyn LogBackend>,
    standing: Standing,
}

impl Port {
    pub(crate) fn new(backend: Arc<dyn LogBackend>, standing: Standing) -> Self { Self { backend, standing } }

    /// For requests that change nothing.
    pub(crate) fn reading(&self) -> &dyn LogBackend { self.backend.as_ref() }

    /// For requests that change a log. The refusal is definite, since nothing was sent.
    pub(crate) fn changing(&self) -> Result<&dyn LogBackend, MutationError> {
        if !adapter_step::may_change(self.standing) { return Err(MutationError::Refused(StorageRefusal::Unauthorized)); }
        Ok(self.backend.as_ref())
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn downgrade(&self) -> std::sync::Weak<dyn LogBackend> { Arc::downgrade(&self.backend) }
}
