//! Flight adapter protocol and its database routes.

pub mod heads;
pub mod lifecycle;
pub mod protocol;

mod adapter;

pub use adapter::{AdapterServer,
    AdapterIngress, AdapterEraseRoute, AdapterHandoffHook, AdapterHandoffRoute, AdapterHeadsRoute, AdapterHoldRoute, AdapterLifecycleRoute, AdapterRead, AdapterReadCall,
    AdapterChangesRoute, AdapterRoute, AdapterSubmitRoute, AdapterWriteCall, ErasePreflight, HandedOff, NodeChanges, NodeErase, NodeHandoff, NodeHold, NodeRead, NodeSubmit, RequestOrigin, WriterPurpose, WriterTarget,
};
