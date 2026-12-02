use rtdb_tx::transact::{ClosureRoute, EpochCloseRetirementRequest, OriginalEpochClose};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CustodyCarrierAuthority, DerivativeKeyDisposition, DerivativeRetirementMode};

mod page;
use page::page_end;

const INVENTORY_DOMAIN: &[u8] = b"rtdb/v1/epoch-route-derivative-inventory\0";
const DISPOSITION_DOMAIN: &[u8] = b"rtdb/v1/epoch-route-derivative-disposition\0";

/// One observation on a derivative route from the immutable Original roster.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochDerivativePageRequest {
    pub authority: CustodyCarrierAuthority,
    pub close: EpochCloseRetirementRequest,
    pub policy_sha256: [u8; 32],
    pub routes_sha256: [u8; 32],
    pub route: ClosureRoute,
    pub after_reader_key: Option<[u8; 32]>,
}

/// The inventory seal is over all enrolled generation pairs in strict
/// reader-key order. The provider obtains it from the frozen registry,
/// independently of the paged terminals. Even an empty route needs a seal.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochDerivativePage {
    pub request: EpochDerivativePageRequest,
    pub generation_count: u64,
    pub inventory_sha256: [u8; 32],
    pub keys: Vec<DerivativeKeyDisposition>,
    pub exhausted: bool,
}

/// Readback contains one commitment for the verified inventory and one for
/// the matching terminals. Its size does not grow with the route histories.
#[derive(Serialize)]
pub struct EpochDerivativeRetirement {
    close: EpochCloseRetirementRequest,
    policy_sha256: [u8; 32],
    routes_sha256: [u8; 32],
    inventory_sha256: [u8; 32],
    disposition_sha256: [u8; 32],
}

pub(super) struct EpochRetirement {
    close: EpochCloseRetirementRequest,
    policy: [u8; 32],
    routes: [u8; 32],
    next_route: usize,
    inventory: Sha256,
    disposition: Sha256,
}

impl EpochRetirement {
    pub(super) fn new(original: &OriginalEpochClose) -> Self {
        let routes = original.routes_sha256();
        let mut inventory = Sha256::new();
        inventory.update(b"rtdb/v1/epoch-derivative-inventory\0");
        inventory.update(routes);
        let mut disposition = Sha256::new();
        disposition.update(b"rtdb/v1/epoch-derivative-disposition\0");
        disposition.update(routes);
        Self {
            close: original.request().clone(),
            policy: original.policy_sha256(),
            routes,
            next_route: 0,
            inventory,
            disposition,
        }
    }

    pub(super) fn record(
        &mut self,
        original: &OriginalEpochClose,
        route: CompletedRoute,
    ) -> Option<()> {
        if original.routes().get(self.next_route) != Some(&route.route) {
            return None;
        }
        self.next_route += 1;
        self.inventory.update(route.generation_count.to_be_bytes());
        self.inventory.update(route.inventory_sha256);
        self.disposition
            .update(route.generation_count.to_be_bytes());
        self.disposition.update(route.inventory_sha256);
        self.disposition.update(route.disposition_sha256);
        Some(())
    }

    pub(super) fn finish(self, original: &OriginalEpochClose) -> Option<EpochDerivativeRetirement> {
        if &self.close != original.request()
            || self.policy != original.policy_sha256()
            || self.routes != original.routes_sha256()
            || self.next_route != original.routes().len()
        {
            return None;
        }
        Some(EpochDerivativeRetirement {
            close: self.close,
            policy_sha256: self.policy,
            routes_sha256: self.routes,
            inventory_sha256: self.inventory.finalize().into(),
            disposition_sha256: self.disposition.finalize().into(),
        })
    }
}

pub(super) struct CompletedRoute {
    route: ClosureRoute,
    generation_count: u64,
    inventory_sha256: [u8; 32],
    disposition_sha256: [u8; 32],
}

pub(super) enum RouteAdvance {
    More,
    Completed(CompletedRoute),
}

pub(super) struct RouteRetirement {
    request: EpochDerivativePageRequest,
    closed_ns: u64,
    hold_cutoff_ns: u64,
    seen: u64,
    seal: Option<(u64, [u8; 32])>,
    inventory: Sha256,
    disposition: Sha256,
}

impl RouteRetirement {
    pub(super) fn new(
        authority: CustodyCarrierAuthority,
        original: &OriginalEpochClose,
        route: ClosureRoute,
    ) -> Option<Self> {
        let close = original.request().clone();
        let closed_ns = u64::try_from(close.close_micros).ok()?.checked_mul(1_000)?;
        let request = EpochDerivativePageRequest {
            authority,
            close,
            policy_sha256: original.policy_sha256(),
            routes_sha256: original.routes_sha256(),
            route,
            after_reader_key: None,
        };
        Some(Self::start(request, closed_ns, original.hold_cutoff_ns()))
    }

    fn start(request: EpochDerivativePageRequest, closed_ns: u64, hold_cutoff_ns: u64) -> Self {
        let mut inventory = Sha256::new();
        inventory.update(INVENTORY_DOMAIN);
        let mut disposition = Sha256::new();
        disposition.update(DISPOSITION_DOMAIN);
        Self {
            request,
            closed_ns,
            hold_cutoff_ns,
            seen: 0,
            seal: None,
            inventory,
            disposition,
        }
    }

    pub(super) fn request(&self) -> &EpochDerivativePageRequest {
        &self.request
    }

    pub(super) fn advance(&mut self, page: EpochDerivativePage) -> Option<RouteAdvance> {
        let seal = (page.generation_count, page.inventory_sha256);
        if page.request != self.request
            || seal.1 == [0; 32]
            || self.seal.is_some_and(|prior| prior != seal)
        {
            return None;
        }
        let end = page_end(
            self.seen,
            u64::try_from(page.keys.len()).ok()?,
            seal.0,
            page.exhausted,
        )?;
        for key in page.keys {
            let next = key.generation.reader_key_sha256;
            if self
                .request
                .after_reader_key
                .is_some_and(|prior| next <= prior)
                || !key.confirms(
                    self.closed_ns,
                    self.hold_cutoff_ns,
                    self.request.close.retire_ns,
                )
            {
                return None;
            }
            let publication = key.generation.publication_sha256;
            self.inventory.update(next);
            self.inventory.update(publication);
            self.disposition.update(next);
            self.disposition.update(publication);
            self.disposition.update(key.excluded_at_ns.to_be_bytes());
            self.disposition.update(key.destroyed_at_ns.to_be_bytes());
            self.disposition.update(key.exclusion_sha256);
            self.disposition.update(key.destruction_sha256);
            match key.mode {
                DerivativeRetirementMode::Rebuilt { survivor_sha256 } => {
                    self.disposition.update([0]);
                    self.disposition.update(survivor_sha256);
                }
                DerivativeRetirementMode::RetiredPending => self.disposition.update([1]),
            }
            self.request.after_reader_key = Some(next);
        }
        self.seal = Some(seal);
        self.seen = end;
        if !page.exhausted {
            return Some(RouteAdvance::More);
        }
        let inventory_sha256: [u8; 32] = self.inventory.clone().finalize().into();
        if inventory_sha256 != seal.1 {
            return None;
        }
        Some(RouteAdvance::Completed(CompletedRoute {
            route: self.request.route,
            generation_count: end,
            inventory_sha256,
            disposition_sha256: self.disposition.clone().finalize().into(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serving::custody_release::DerivativeGeneration;

    fn scan() -> RouteRetirement {
        let route = ClosureRoute {
            partition: [1; 16],
            world: [0; 16],
            relation: [2; 16],
        };
        let authority = CustodyCarrierAuthority {
            incarnation: [3; 16],
            source_history: [4; 32],
            installation: [5; 16],
            registry: [6; 32],
            original_writer: [7; 32],
        };
        let close = EpochCloseRetirementRequest {
            original: authority.incarnation,
            source: route,
            family_token: [8; 32],
            epoch: 0,
            close_micros: 10,
            close_version: 11,
            close_ordinal: 1 << 63,
            hold_window_micros: 3,
            at: 12,
            retire_ns: 15_000,
        };
        RouteRetirement::start(
            EpochDerivativePageRequest {
                authority,
                close,
                policy_sha256: [9; 32],
                routes_sha256: [10; 32],
                route,
                after_reader_key: None,
            },
            10_000,
            13_000,
        )
    }

    fn key(i: u8) -> DerivativeKeyDisposition {
        DerivativeKeyDisposition {
            generation: DerivativeGeneration {
                publication_sha256: [i + 2; 32],
                reader_key_sha256: [i; 32],
            },
            mode: DerivativeRetirementMode::RetiredPending,
            excluded_at_ns: 14_000,
            destroyed_at_ns: 15_000,
            exclusion_sha256: [11; 32],
            destruction_sha256: [12; 32],
        }
    }

    fn page(
        scan: &RouteRetirement,
        all: &[u8],
        keys: Vec<DerivativeKeyDisposition>,
        exhausted: bool,
    ) -> EpochDerivativePage {
        let mut inventory = Sha256::new();
        inventory.update(INVENTORY_DOMAIN);
        for &i in all {
            let generation = key(i).generation;
            inventory.update(generation.reader_key_sha256);
            inventory.update(generation.publication_sha256);
        }
        EpochDerivativePage {
            request: scan.request.clone(),
            keys,
            exhausted,
            generation_count: all.len() as u64,
            inventory_sha256: inventory.finalize().into(),
        }
    }

    #[test]
    fn route_retirement_requires_the_complete_sealed_inventory_across_pages() {
        let mut scan = scan();
        assert!(matches!(
            scan.advance(page(&scan, &[1, 2], vec![key(1)], false)),
            Some(RouteAdvance::More)
        ));
        assert_eq!(scan.request.after_reader_key, Some([1; 32]));
        assert!(matches!(
            scan.advance(page(&scan, &[1, 2], vec![key(2)], true)),
            Some(RouteAdvance::Completed(_))
        ));
    }

    #[test]
    fn route_retirement_rejects_repeated_substituted_and_early_terminals() {
        for replacement in [
            key(1),
            key(3),
            DerivativeKeyDisposition {
                destroyed_at_ns: 14_999,
                ..key(2)
            },
        ] {
            let mut scan = scan();
            assert!(matches!(
                scan.advance(page(&scan, &[1, 2], vec![key(1)], false)),
                Some(RouteAdvance::More)
            ));
            assert!(
                scan.advance(page(&scan, &[1, 2], vec![replacement], true))
                    .is_none()
            );
        }
    }

    #[test]
    fn route_retirement_rejects_a_truncated_inventory_or_another_close() {
        let mut scan = scan();
        assert!(
            scan.advance(page(&scan, &[1, 2], vec![key(1)], true))
                .is_none()
        );
        let mut changed = page(&scan, &[1], vec![key(1)], true);
        changed.request.close.at += 1;
        assert!(scan.advance(changed).is_none());
        assert!(matches!(
            scan.advance(page(&scan, &[], vec![], true)),
            Some(RouteAdvance::Completed(_))
        ));
    }
}
