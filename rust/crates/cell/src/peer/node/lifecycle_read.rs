//! The read authority that the peer handler mints for the lifecycle acts.
//!
//! This is a leaf of `peer::node`, so the acts that consume the authority depend on nothing else of the handler.

/// Read authority for exactly one admitted peer operation. The request travels inside the
/// authority, so a consumer can neither spend another operation's admission nor change its target.
pub(crate) struct HostLifecycleRead<T> {
    request: T,
}

impl<T> HostLifecycleRead<T> {
    /// Only `peer::node` can mint the authority, and it does so after it has checked the standing of the peer.
    pub(super) fn admitted(request: T) -> Self {
        Self { request }
    }

    pub(crate) fn into_request(self) -> T { self.request }
}
