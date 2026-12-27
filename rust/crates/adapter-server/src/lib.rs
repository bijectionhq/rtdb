//! HTTP/2 dispatch for the adapter listener. Handlers supply request policy and admitted routes.
#![forbid(unsafe_code)]

use rtdb_grpc::{admission::AdmittedService, router::GrpcPathRouter};

pub mod codec;
pub mod dispatch;

/// One Rtdb service, one Admin service and the authenticated peer directory.
pub struct AdapterServer {
    pub rtdb: AdmittedService,
    pub directory: AdmittedService,
    pub admin: AdmittedService,
}

impl AdapterServer {
    pub fn register(self, router: &mut GrpcPathRouter) {
        for service in [self.rtdb, self.directory, self.admin] {
            router.register_admitted(service);
        }
    }
}
