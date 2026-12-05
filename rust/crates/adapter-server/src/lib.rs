//! Flight adapter protocol and its database routes.

pub mod heads;
pub mod lifecycle;
pub mod protocol;

mod adapter;

pub use adapter::{AdapterServer,
    AdapterCall, AdapterIngress, AdapterEraseRoute, AdapterHandoffHook, AdapterHandoffRoute, AdapterHeadsRoute, AdapterHoldRoute, AdapterLifecycleRoute, AdapterRead,
    AdapterChangesRoute, AdapterRoute, AdapterSubmitRoute, HandedOff, NodeChanges, NodeErase, NodeHandoff, NodeHold, NodeRead, NodeSubmit, RequestOrigin, WriterTarget,
};
