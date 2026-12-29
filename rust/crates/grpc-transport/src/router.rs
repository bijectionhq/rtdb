//! A listener chooses the service type it permits on its routes.

use std::collections::BTreeMap;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod path_step;

pub trait RoutedService {
    fn name(&self) -> &'static str;
}

#[derive(Clone)]
pub struct GrpcPathRouter<S> {
    services: BTreeMap<&'static str, S>,
}

impl<S> Default for GrpcPathRouter<S> {
    fn default() -> Self { Self { services: BTreeMap::new() } }
}

impl<S: RoutedService> GrpcPathRouter<S> {
    pub fn register(&mut self, service: S) {
        let name = service.name();
        assert!(self.services.insert(name, service).is_none(), "duplicate gRPC service {name}");
    }

    pub fn route(&self, path: &str) -> Option<&S> {
        let end = path_step::service_end(path.as_bytes())?;
        self.services.get(path.get(1..end)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Service;

    impl RoutedService for Service {
        fn name(&self) -> &'static str { "test.Rows" }
    }

    #[test]
    fn only_a_complete_service_segment_selects_a_route() {
        let mut router = GrpcPathRouter::default();
        router.register(Service);
        assert!(router.route("/test.Rows/Read").is_some());
        for path in ["test.Rows/Read", "/test.Rows", "/test.RowsExtra/Read", "/other/test.Rows/Read"] {
            assert!(router.route(path).is_none());
        }
    }
}
