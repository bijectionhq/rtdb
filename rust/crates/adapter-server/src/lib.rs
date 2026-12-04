//! Flight adapter protocol and its database routes.

pub mod protocol;

mod adapter;

pub use adapter::{AdapterServer,
    AdapterCall, AdapterEraseRoute, AdapterHandoffHook, AdapterHandoffRoute, AdapterHeadsRoute, AdapterHoldRoute, AdapterLifecycleRoute, AdapterRead, AdapterReadDelivery,
    AdapterChangesRoute, AdapterRoute, AdapterSubmitRoute, HandedOff, NodeChanges, NodeErase, NodeHandoff, NodeHold, NodeRead, NodeSubmit,
};
