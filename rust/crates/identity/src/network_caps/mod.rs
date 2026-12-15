//! Network capabilities for certificate-authenticated cell peer protocols.

use std::sync::Arc;

use rtdb_net::Network;
use rtdb_value::error::Result;

mod cell;
mod gossip;
mod members;

pub use cell::{CellAdmission, CellChannel, ControlOperator, RelayPeer, RelaySession};

pub use gossip::{GOSSIP_ALPN, GossipChannel, GossipDial, GossipDialer, GossipListener, GossipServing, GossipTarget};
pub use members::{
    Cache, CachePeer, CachePorts, Job, JobClient, JobServer, MemberAcceptor, MemberChannel, MemberContext,
    MemberDialer, MemberProtocol, MemberRoute, NamedMember, serve_member_routes,
};

/// A process role's closed description of the network uses it requires.
pub trait Role: sealed::Role {
    type Ports;
    type Context;
}

mod sealed {
    use super::*;

    pub trait Role {
        fn issue(
            self,
            network: &Arc<dyn Network>,
            context: &<Self as super::Role>::Context,
        ) -> Result<<Self as super::Role>::Ports>
        where
            Self: super::Role;
    }
}

pub fn bind<R: Role>(
    settings: R,
    network: &Arc<dyn Network>,
    context: &R::Context,
) -> Result<R::Ports> {
    sealed::Role::issue(settings, network, context)
}
