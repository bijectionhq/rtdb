//! HTTP/2 dispatch for the adapter listener. Handlers supply request policy and admitted routes.
#![forbid(unsafe_code)]

use rtdb_grpc::{admission::AdmittedService, router::GrpcPathRouter};

pub mod codec;
pub mod dispatch;

/// The data and cell APIs each have a companion peer service.
/// Install all five admitted surfaces together on the shared listener.
pub struct AdapterServer {
    pub family: AdmittedService,
    pub data: AdmittedService,
    pub directory: AdmittedService,
    pub cell: AdmittedService,
    pub admin: AdmittedService,
}

impl AdapterServer {
    pub fn register(self, router: &mut GrpcPathRouter) {
        for service in [self.family, self.data, self.directory, self.cell, self.admin] {
            router.register_admitted(service);
        }
    }
}
