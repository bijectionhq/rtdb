//! HTTP/2 dispatch for the adapter listener. Handlers supply request policy and admitted routes.
#![forbid(unsafe_code)]

use rtdb_grpc_transport::router::{GrpcPathRouter, RoutedService};

pub mod codec;
pub mod dispatch;

/// One Rtdb service, one Admin service and the authenticated peer directory.
pub struct AdapterServer<S> {
    pub rtdb: S,
    pub directory: S,
    pub admin: S,
}

impl<S: RoutedService> AdapterServer<S> {
    pub fn register(self, router: &mut GrpcPathRouter<S>) {
        for service in [self.rtdb, self.directory, self.admin] {
            router.register(service);
        }
    }
}
