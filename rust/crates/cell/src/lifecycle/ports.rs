//! Narrow lifecycle port tokens shared between peer admission and lifecycle execution.

/// Read authority for exactly one admitted peer operation. The request travels inside the
/// authority so a terminal seal cannot spend a fence recovery's admission or change its target.
pub(crate) struct HostLifecycleRead<T> {
    request: T,
}

impl<T> HostLifecycleRead<T> {
    pub(crate) fn admitted(request: T) -> Self {
        Self { request }
    }

    pub(crate) fn into_request(self) -> T { self.request }
}
