//! Only a suspension being established or already parked closes the database to ordinary commits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ServiceCut<T> {
    Serving,
    Suspending { cut: T },
    Suspended { fence: T },
    Resuming,
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn closure<T>(service: ServiceCut<T>) -> Option<T> {
    match service {
        ServiceCut::Suspending { cut } => Some(cut),
        ServiceCut::Suspended { fence } => Some(fence),
        ServiceCut::Serving | ServiceCut::Resuming | ServiceCut::Ended => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closure(service)))]
pub(super) fn closing_cut<T>(service: ServiceCut<T>) -> Option<T> {
    match service {
        ServiceCut::Serving | ServiceCut::Resuming | ServiceCut::Ended => None,
        ServiceCut::Suspending { cut } => Some(cut),
        ServiceCut::Suspended { fence } => Some(fence),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{ServiceCut, closing_cut};

    #[test]
    fn only_a_pending_or_parked_suspension_has_a_closing_cut() {
        assert_eq!(closing_cut(ServiceCut::Suspending { cut: (7, 11) }), Some((7, 11)));
        assert_eq!(closing_cut(ServiceCut::Suspended { fence: (7, 13) }), Some((7, 13)));
        assert_eq!(closing_cut::<u64>(ServiceCut::Serving), None);
        assert_eq!(closing_cut::<u64>(ServiceCut::Resuming), None);
        assert_eq!(closing_cut::<u64>(ServiceCut::Ended), None);
    }
}
