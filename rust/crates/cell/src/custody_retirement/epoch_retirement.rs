use std::{mem::size_of, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_tx::transact::{ClosureRoute, EpochCloseRetirementRequest, EpochRetirementProfile, FactCloseRetirementRequest};
use super::{AuthenticatedEpochClose, EpochRetirementProposal, NativeCoverage, RetirementRoutes};
use rtdb_value::{error::Result, position::WireBasis as Basis};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{CustodyCarrierAuthority, DerivativeKeyDisposition, OriginalCarrierObservations};

pub(super) mod page;
use page::{admits_retirement_inventory, completes_epoch_route_roster, confirms_retirement_page, page_end};
mod retired_cut;
use retired_cut::{retired_cut_covers, retirement_presenter_cut_matches, successor_close_covers};

pub(super) fn has_retirement_presenter(authority: CustodyCarrierAuthority, written: &[u8; Basis::WIDTH]) -> bool {
    Basis::from_bytes(written).is_ok_and(|basis| {
        retirement_presenter_cut_matches(basis.database_id() == authority.database_id, basis.position())
    })
}

const INVENTORY_DOMAIN: &[u8] = b"rtdb/v1/epoch-route-derivative-inventory\0";
const DISPOSITION_DOMAIN: &[u8] = b"rtdb/v1/epoch-route-derivative-disposition\0";

/// One observation on a derivative route from the immutable Original roster.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochDerivativePageRequest {
    pub authority: CustodyCarrierAuthority,
    pub presenter_written: [u8; Basis::WIDTH],
    pub close: EpochCloseRetirementRequest,
    pub policy_sha256: [u8; 32],
    pub routes_sha256: [u8; 32],
    pub route: ClosureRoute,
    pub after_reader_key: Option<[u8; 32]>,
}

impl EpochDerivativePageRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        self.authority == authority && has_retirement_presenter(authority, &self.presenter_written)
    }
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

impl EpochDerivativePage {
    fn reserve_retention(&self, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
        memory.reserve(self.keys.capacity().saturating_mul(size_of::<DerivativeKeyDisposition>()))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredEpochSource {
    pub original: [u8; 16],
    pub election: EpochSourceElection,
    pub confirmed_version: u64,
    pub source: EpochSourceRetirement,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochSourceElection {
    pub capture: [u8; 16],
    pub successor: [u8; 16],
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochSourceRetirement {
    pub through: EpochSourceCut,
    pub handoff: [u8; 32],
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpochSourceCut {
    pub offset: i64,
    pub ordered_at: u64,
}

impl RetiredEpochSource {
    fn has_election(&self, presenter: [u8; 16]) -> bool {
        self.original != [0; 16] && presenter != [0; 16] && presenter != self.original
            && self.election.capture != [0; 16] && self.election.successor != [0; 16]
            && self.election.successor != self.original && self.source.handoff != [0; 32]
            && self.source.through.offset > 0 && self.source.through.ordered_at > 0
    }

    pub fn describes_retirement(&self, presenter: [u8; 16], close: &EpochRetirementProposal) -> bool {
        self.describes(presenter, &close.0)
    }

    pub fn describes_retirement_predecessor(&self, presenter: [u8; 16], close: &EpochRetirementProposal) -> bool {
        self.describes_predecessor_of(presenter, &close.0)
    }

    fn describes(&self, presenter: [u8; 16], close: &EpochCloseRetirementRequest) -> bool {
        self.has_election(presenter)
            && retired_cut_covers(close.original == self.original, close.close_version, close.at, self.confirmed_version)
    }

    pub(super) fn describes_fact(&self, presenter: [u8; 16], close: &FactCloseRetirementRequest) -> bool {
        self.has_election(presenter)
            && retired_cut_covers(close.original == self.original, close.first_version, close.at, self.confirmed_version)
    }

    fn describes_predecessor_of(&self, presenter: [u8; 16], close: &EpochCloseRetirementRequest) -> bool {
        self.has_election(presenter) && successor_close_covers(
            close.original == presenter, self.original != presenter, close.close_version, close.at, self.confirmed_version,
        )
    }
}

/// One signed provider challenge scoped to the current presenter and the
/// Original's elected retirement. The signer authenticates the lineage
/// from the presenter and obtains the requested Original route's census.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredEpochDerivativePageRequest {
    pub retired: RetiredEpochSource,
    pub page: EpochDerivativePageRequest,
}

impl RetiredEpochDerivativePageRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        self.page.matches_presenter(authority) && self.retired.describes(authority.database_id, &self.page.close)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "store", rename_all = "snake_case", deny_unknown_fields)]
pub enum PredecessorClosingStore {
    Live,
    Retired { source: RetiredEpochSource },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorEpochInventoryRequest {
    pub authority: CustodyCarrierAuthority,
    pub predecessor: RetiredEpochSource,
    pub closing: PredecessorClosingStore,
    pub presenter_written: [u8; Basis::WIDTH],
    pub close: EpochCloseRetirementRequest,
    pub policy_sha256: [u8; 32],
    pub closing_routes_sha256: [u8; 32],
}

impl PredecessorEpochInventoryRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        let closing = match self.closing {
            PredecessorClosingStore::Live => self.close.original == authority.database_id,
            PredecessorClosingStore::Retired { source } => source.describes(authority.database_id, &self.close),
        };
        self.authority == authority && closing && self.predecessor.original != authority.database_id
            && self.predecessor.describes_predecessor_of(self.close.original, &self.close)
            && has_retirement_presenter(authority, &self.presenter_written)
    }
}

/// The enrolled signer resolves the exact source rendition and its complete
/// route roster from the predecessor's sealed inventory.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorEpochInventory {
    pub request: PredecessorEpochInventoryRequest,
    pub source: ClosureRoute,
    pub routes: Vec<ClosureRoute>,
}

impl PredecessorEpochInventory {
    fn routes_commitment(&self) -> Option<[u8; 32]> {
        if self.source.world != [0; 16] || self.routes.len() > 256
            || self.routes.windows(2).any(|pair| pair[0] >= pair[1])
            || self.routes.binary_search(&self.source).is_err()
        {
            return None;
        }
        let bytes = serde_json::to_vec(&(
            self.request.predecessor, self.request.closing, &self.request.close, self.request.policy_sha256,
            self.request.closing_routes_sha256, self.source, &self.routes,
        )).ok()?;
        let mut digest = Sha256::new();
        digest.update(b"rtdb/v1/predecessor-epoch-route-inventory\0");
        digest.update(bytes);
        Some(digest.finalize().into())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorEpochDerivativePageRequest {
    pub scope: PredecessorEpochInventoryRequest,
    pub predecessor_source: ClosureRoute,
    pub page: EpochDerivativePageRequest,
}

impl PredecessorEpochDerivativePageRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        self.scope.matches_presenter(authority) && self.page.matches_presenter(authority)
            && self.page.presenter_written == self.scope.presenter_written && self.page.close == self.scope.close
            && self.page.policy_sha256 == self.scope.policy_sha256 && self.predecessor_source.world == [0; 16]
    }
}

#[derive(Serialize)]
pub struct PredecessorEpochDerivativeRetirement {
    pub predecessor: RetiredEpochSource,
    pub closing: PredecessorClosingStore,
    pub presenter: [u8; 16],
    pub closing_routes_sha256: [u8; 32],
    pub predecessor_source: ClosureRoute,
    pub epoch: EpochDerivativeRetirement,
}

pub enum EpochEvidenceSource {
    Live,
    Retired(RetiredEpochSource),
    Predecessor { scope: Box<PredecessorEpochInventoryRequest>, source: ClosureRoute },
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
    native_coverage: Option<rtdb_tx::transact::NativeClosureCoverage>,
}

#[derive(Serialize)]
pub struct RetiredEpochDerivativeRetirement {
    pub retired: RetiredEpochSource,
    pub presenter: [u8; 16],
    pub epoch: EpochDerivativeRetirement,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum EpochRetirementReceipt {
    Original(EpochDerivativeRetirement),
    Retired(RetiredEpochDerivativeRetirement),
    Predecessor(PredecessorEpochDerivativeRetirement),
}

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum EpochRetirementFrame {
    Page {
        route: ClosureRoute,
        keys: Vec<DerivativeKeyDisposition>,
        exhausted: bool,
        #[serde(skip)]
        _backing: Arc<MemoryReservation>,
    },
    Retired { receipt: EpochRetirementReceipt },
    Pending,
}

impl EpochEvidenceSource {
    pub fn receipt(&self, presenter: [u8; 16], epoch: EpochDerivativeRetirement) -> EpochRetirementReceipt {
        match self {
            Self::Live => EpochRetirementReceipt::Original(epoch),
            Self::Retired(retired) => EpochRetirementReceipt::Retired(RetiredEpochDerivativeRetirement {
                retired: *retired, presenter, epoch,
            }),
            Self::Predecessor { scope, source } => EpochRetirementReceipt::Predecessor(PredecessorEpochDerivativeRetirement {
                predecessor: scope.predecessor, closing: scope.closing, presenter,
                closing_routes_sha256: scope.closing_routes_sha256, predecessor_source: *source, epoch,
            }),
        }
    }
}

pub struct EpochRetirement {
    close: EpochCloseRetirementRequest,
    policy: [u8; 32],
    routes: [u8; 32],
    roster: Vec<ClosureRoute>,
    hold_cutoff_ns: u64,
    next_route: usize,
    active: Option<RouteRetirement>,
    inventory: Sha256,
    disposition: Sha256,
    all_rebuilt: bool,
}

impl EpochDerivativeRetirement {
    pub fn set_native_coverage(&mut self, coverage: Option<NativeCoverage>) {
        self.native_coverage = coverage.map(|coverage| coverage.0);
    }
}

impl EpochRetirement {
    pub fn all_rebuilt(&self) -> bool { self.all_rebuilt }

    pub fn new(original: &AuthenticatedEpochClose) -> Self {
        let original = &original.0;
        Self::from_profile(original.request().clone(), original.routes().to_vec(), EpochRetirementProfile {
            policy_sha256: original.policy_sha256(),
            routes_sha256: original.routes_sha256(),
            hold_cutoff_ns: original.hold_cutoff_ns(),
        })
    }

    pub fn open_retired(close: EpochRetirementProposal, routes: RetirementRoutes) -> Option<Self> {
        Self::for_retired(close.0, routes.0)
    }

    fn for_retired(close: EpochCloseRetirementRequest, routes: Vec<ClosureRoute>) -> Option<Self> {
        let profile = close.describe_retirement(&routes)?;
        Some(Self::from_profile(close, routes, profile))
    }

    pub async fn for_predecessor(
        self, closing: PredecessorClosingStore, predecessor: RetiredEpochSource,
        authority: CustodyCarrierAuthority, writer: Basis,
        observations: &dyn OriginalCarrierObservations, cancellation: &CancellationToken,
    ) -> Result<Option<(Self, EpochEvidenceSource)>> {
        let scope = PredecessorEpochInventoryRequest {
            authority, predecessor, closing, presenter_written: writer.to_bytes(), close: self.close,
            policy_sha256: self.policy, closing_routes_sha256: self.routes,
        };
        if !scope.matches_presenter(authority) {
            return Ok(None);
        }
        let Some(inventory) = observations.predecessor_epoch_inventory(&scope, cancellation).await? else {
            return Ok(None);
        };
        if inventory.request != scope {
            return Ok(None);
        }
        let Some(routes_sha256) = inventory.routes_commitment() else { return Ok(None) };
        let retirement = Self::from_profile(scope.close.clone(), inventory.routes, EpochRetirementProfile {
            policy_sha256: scope.policy_sha256, routes_sha256, hold_cutoff_ns: self.hold_cutoff_ns,
        });
        Ok(Some((retirement, EpochEvidenceSource::Predecessor { scope: Box::new(scope), source: inventory.source })))
    }

    fn from_profile(close: EpochCloseRetirementRequest, roster: Vec<ClosureRoute>, profile: EpochRetirementProfile) -> Self {
        let routes = profile.routes_sha256;
        let mut inventory = Sha256::new();
        inventory.update(b"rtdb/v1/epoch-derivative-inventory\0");
        inventory.update(routes);
        let mut disposition = Sha256::new();
        disposition.update(b"rtdb/v1/epoch-derivative-disposition\0");
        disposition.update(routes);
        Self {
            close,
            policy: profile.policy_sha256,
            routes,
            roster,
            hold_cutoff_ns: profile.hold_cutoff_ns,
            next_route: 0,
            active: None,
            inventory,
            disposition,
            all_rebuilt: true,
        }
    }

    fn record(&mut self, route: CompletedRoute) -> Option<()> {
        if self.roster.get(self.next_route) != Some(&route.route) {
            return None;
        }
        self.next_route += 1;
        self.inventory.update(route.generation_count.to_be_bytes());
        self.inventory.update(route.inventory_sha256);
        self.disposition
            .update(route.generation_count.to_be_bytes());
        self.disposition.update(route.inventory_sha256);
        self.disposition.update(route.disposition_sha256);
        self.all_rebuilt &= route.all_rebuilt;
        Some(())
    }

    pub fn is_complete(&self) -> bool {
        completes_epoch_route_roster(self.active.is_some(), self.next_route, self.roster.len())
    }

    pub fn finish(self) -> Option<EpochDerivativeRetirement> {
        if !self.is_complete() {
            return None;
        }
        Some(EpochDerivativeRetirement {
            close: self.close,
            policy_sha256: self.policy,
            routes_sha256: self.routes,
            inventory_sha256: self.inventory.finalize().into(),
            disposition_sha256: self.disposition.finalize().into(),
            native_coverage: None,
        })
    }

    pub async fn next_page(
        &mut self, authority: CustodyCarrierAuthority, writer: Basis, observations: &dyn OriginalCarrierObservations,
        source: &EpochEvidenceSource, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Option<EpochRetirementFrame>> {
        let written = writer.to_bytes();
        let Some(&route) = self.roster.get(self.next_route).filter(|_| has_retirement_presenter(authority, &written)) else {
            return Ok(None);
        };
        let Some(closed_ns) = u64::try_from(self.close.close_micros).ok().and_then(|at| at.checked_mul(1_000)) else {
            return Ok(None);
        };
        let scan = self.active.get_or_insert_with(|| RouteRetirement::start(EpochDerivativePageRequest {
            authority, presenter_written: written, close: self.close.clone(), policy_sha256: self.policy, routes_sha256: self.routes,
            route, after_reader_key: None,
        }, closed_ns, self.hold_cutoff_ns));
        let page = match source {
            EpochEvidenceSource::Live => observations.epoch_close_derivative_retirement_page(&scan.request, cancellation).await?,
            EpochEvidenceSource::Retired(retired) => observations.retired_epoch_close_derivative_retirement_page(
                &RetiredEpochDerivativePageRequest { retired: *retired, page: scan.request.clone() }, cancellation,
            ).await?,
            EpochEvidenceSource::Predecessor { scope, source } => observations.predecessor_epoch_derivative_page(
                &PredecessorEpochDerivativePageRequest { scope: (**scope).clone(), predecessor_source: *source, page: scan.request.clone() }, cancellation,
            ).await?,
        };
        let Some(page) = page else { return Ok(None) };
        let backing = page.reserve_retention(memory)?;
        match scan.advance(&page) {
            Some(RouteAdvance::More) => {},
            Some(RouteAdvance::Completed(completed)) => {
                self.active = None;
                if self.record(completed).is_none() {
                    return Ok(None);
                }
            },
            None => return Ok(None),
        }
        Ok(Some(EpochRetirementFrame::Page {
            route, keys: page.keys, exhausted: page.exhausted, _backing: backing,
        }))
    }
}

struct CompletedRoute {
    route: ClosureRoute,
    generation_count: u64,
    inventory_sha256: [u8; 32],
    disposition_sha256: [u8; 32],
    all_rebuilt: bool,
}

enum RouteAdvance {
    More,
    Completed(CompletedRoute),
}

struct RouteRetirement {
    request: EpochDerivativePageRequest,
    closed_ns: u64,
    hold_cutoff_ns: u64,
    seen: u64,
    seal: Option<(u64, [u8; 32])>,
    inventory: Sha256,
    disposition: Sha256,
    all_rebuilt: bool,
}

impl RouteRetirement {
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
            all_rebuilt: true,
        }
    }

    fn advance(&mut self, page: &EpochDerivativePage) -> Option<RouteAdvance> {
        let seal = (page.generation_count, page.inventory_sha256);
        if !confirms_retirement_page(page.request == self.request, seal.1 != [0; 32], self.seal.is_none_or(|prior| prior == seal)) {
            return None;
        }
        let end = page_end(
            self.seen,
            u64::try_from(page.keys.len()).ok()?,
            seal.0,
            page.exhausted,
        )?;
        let mut after = self.request.after_reader_key;
        let mut inventory = self.inventory.clone();
        let mut disposition = self.disposition.clone();
        for key in &page.keys {
            let next = key.generation.reader_key_sha256;
            if after.is_some_and(|prior| next <= prior)
                || !key.confirms(
                    self.closed_ns,
                    self.hold_cutoff_ns,
                    self.request.close.retire_ns,
                )
            {
                return None;
            }
            let publication = key.generation.publication_sha256;
            inventory.update(next);
            inventory.update(publication);
            disposition.update(next);
            disposition.update(publication);
            key.commit_terminal(&mut disposition);
            after = Some(next);
        }
        let observed: Option<[u8; 32]> = page.exhausted.then(|| inventory.clone().finalize().into());
        if !admits_retirement_inventory(page.exhausted, observed == Some(seal.1)) {
            return None;
        }
        self.request.after_reader_key = after;
        self.inventory = inventory;
        self.disposition = disposition;
        self.seal = Some(seal);
        self.seen = end;
        self.all_rebuilt &= page.keys.iter().all(DerivativeKeyDisposition::has_survivor);
        let Some(inventory_sha256) = observed else {
            return Some(RouteAdvance::More);
        };
        Some(RouteAdvance::Completed(CompletedRoute {
            route: self.request.route,
            generation_count: end,
            inventory_sha256,
            disposition_sha256: self.disposition.clone().finalize().into(),
            all_rebuilt: self.all_rebuilt,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::custody_retirement::{DerivativeGeneration, DerivativeRetirementMode};

    fn scan() -> RouteRetirement {
        let route = ClosureRoute {
            partition: [1; 16],
            world: [0; 16],
            relation: [2; 16],
        };
        let authority = CustodyCarrierAuthority {
            database_id: [3; 16],
            source_history: [4; 32],
            installation: [5; 16],
            registry: [6; 32],
            original_writer: [7; 32],
        };
        let close = EpochCloseRetirementRequest {
            original: authority.database_id,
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
                presenter_written: Basis::new(authority.database_id, 1).to_bytes(),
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
            scan.advance(&page(&scan, &[1, 2], vec![key(1)], false)),
            Some(RouteAdvance::More)
        ));
        assert_eq!(scan.request.after_reader_key, Some([1; 32]));
        assert!(matches!(
            scan.advance(&page(&scan, &[1, 2], vec![key(2)], true)),
            Some(RouteAdvance::Completed(_))
        ));
    }

    #[test]
    fn epoch_stream_finishes_only_after_the_last_completed_route() {
        let mut first = scan();
        let route = first.request.route;
        let next = ClosureRoute { relation: [3; 16], ..route };
        let close = first.request.close.clone();
        let mut census = EpochRetirement::for_retired(close.clone(), vec![route, next]).unwrap();
        assert!(!census.is_complete());
        let Some(RouteAdvance::Completed(receipt)) = first.advance(&page(&first, &[1], vec![key(1)], true)) else {
            panic!("expected a terminal on the first route");
        };
        assert!(census.record(receipt).is_some());
        assert!(!census.is_complete());
        let mut last = scan();
        last.request.route = next;
        let Some(RouteAdvance::Completed(receipt)) = last.advance(&page(&last, &[], vec![], true)) else {
            panic!("expected an authenticated empty route");
        };
        assert!(census.record(receipt).is_some());
        let receipt = census.finish().unwrap();
        assert_ne!(receipt.inventory_sha256, [0; 32]);
        let frame = EpochRetirementFrame::Page {
            route: next, keys: Vec::new(), exhausted: true,
            _backing: MemoryBudget::new(1).reserve(0).unwrap(),
        };
        let frame = serde_json::to_value(frame).unwrap();
        assert_eq!(frame["state"], "page");
        assert_eq!(frame["exhausted"], true);
        assert_eq!(frame["route"], serde_json::to_value(next).unwrap());
    }

    #[test]
    fn epoch_page_retains_its_request_memory_until_the_frame_drops() {
        let scan = scan();
        let route = scan.request.route;
        let mut keys = Vec::with_capacity(2);
        keys.push(key(1));
        let page = page(&scan, &[1], keys, true);
        let bytes = page.keys.capacity() * size_of::<DerivativeKeyDisposition>();
        let tight = MemoryBudget::new(bytes - 1);
        assert!(page.reserve_retention(&tight).is_err());
        assert_eq!(tight.used_bytes(), 0);

        let memory = MemoryBudget::new(bytes);
        let backing = page.reserve_retention(&memory).unwrap();
        let frame = EpochRetirementFrame::Page {
            route, keys: page.keys, exhausted: page.exhausted, _backing: backing,
        };
        let wire = serde_json::to_value(&frame).unwrap();
        assert_eq!(wire.as_object().unwrap().len(), 4);
        assert_eq!(memory.used_bytes(), bytes);
        assert!(memory.reserve(1).is_err());
        drop(frame);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn retired_census_uses_the_exact_original_cut_and_every_declared_route() {
        let scan = scan();
        let close = scan.request.close.clone();
        let presenter = [20; 16];
        let retired = RetiredEpochSource {
            original: close.original,
            election: EpochSourceElection { capture: [21; 16], successor: [22; 16] },
            confirmed_version: close.at,
            source: EpochSourceRetirement {
                through: EpochSourceCut { offset: 1, ordered_at: 20_000 },
                handoff: [23; 32],
            },
        };
        assert!(retired.describes(presenter, &close));
        assert!(!retired.describes(close.original, &close));
        assert!(!retired.describes(presenter, &EpochCloseRetirementRequest { at: close.at - 1, ..close.clone() }));
        assert!(!retired.describes(presenter, &EpochCloseRetirementRequest { original: [24; 16], ..close.clone() }));
        assert!(!retired.describes(presenter, &EpochCloseRetirementRequest { close_version: close.at + 1, ..close.clone() }));

        let primary = close.source;
        let derivative = ClosureRoute { relation: [24; 16], ..primary };
        assert!(EpochRetirement::for_retired(close.clone(), vec![derivative]).is_none());
        assert!(EpochRetirement::for_retired(close.clone(), vec![primary, primary]).is_none());
        let completed = |route| CompletedRoute {
            route, generation_count: 0, inventory_sha256: [25; 32], disposition_sha256: [26; 32], all_rebuilt: route == primary,
        };
        let mut partial = EpochRetirement::for_retired(close.clone(), vec![primary, derivative]).unwrap();
        assert!(partial.record(completed(derivative)).is_none());
        assert!(partial.record(completed(primary)).is_some());
        assert!(partial.finish().is_none());
        let mut complete = EpochRetirement::for_retired(close, vec![primary, derivative]).unwrap();
        assert!(complete.record(completed(primary)).is_some());
        assert!(complete.record(completed(derivative)).is_some());
        assert!(!complete.all_rebuilt);
        assert!(complete.finish().is_some());
    }

    #[test]
    fn predecessor_census_binds_a_later_close_and_its_own_route_roster() {
        let page = scan().request;
        let authority = page.authority;
        let retired = RetiredEpochSource {
            original: [20; 16],
            election: EpochSourceElection { capture: [21; 16], successor: authority.database_id },
            confirmed_version: 2,
            source: EpochSourceRetirement {
                through: EpochSourceCut { offset: 1, ordered_at: 20_000 }, handoff: [22; 32],
            },
        };
        let request = PredecessorEpochInventoryRequest {
            authority, predecessor: retired, closing: PredecessorClosingStore::Live,
            presenter_written: Basis::new(authority.database_id, 1).to_bytes(), close: page.close.clone(),
            policy_sha256: page.policy_sha256, closing_routes_sha256: page.routes_sha256,
        };
        assert!(request.matches_presenter(authority));
        let current = CustodyCarrierAuthority { database_id: [26; 16], ..authority };
        let closing = RetiredEpochSource {
            original: authority.database_id,
            election: EpochSourceElection { capture: [27; 16], successor: current.database_id },
            confirmed_version: request.close.at,
            ..retired
        };
        let restored = PredecessorEpochInventoryRequest {
            authority: current, closing: PredecessorClosingStore::Retired { source: closing },
            presenter_written: Basis::new(current.database_id, 1).to_bytes(), ..request.clone()
        };
        assert!(restored.matches_presenter(current));
        assert!(!PredecessorEpochInventoryRequest {
            closing: PredecessorClosingStore::Retired { source: retired }, ..restored.clone()
        }.matches_presenter(current));
        assert!(!PredecessorEpochInventoryRequest {
            predecessor: closing, ..restored
        }.matches_presenter(current));
        assert!(!retired.describes(authority.database_id, &page.close));
        assert!(!RetiredEpochSource { confirmed_version: 0, ..retired }.describes_predecessor_of(authority.database_id, &page.close));
        let foreign = EpochCloseRetirementRequest { original: [23; 16], ..page.close.clone() };
        assert!(!retired.describes_predecessor_of(authority.database_id, &foreign));
        assert!(!PredecessorEpochInventoryRequest {
            presenter_written: Basis::new(retired.original, 1).to_bytes(), ..request.clone()
        }.matches_presenter(authority));

        let source = ClosureRoute { relation: [24; 16], ..page.close.source };
        let derived = ClosureRoute { relation: [25; 16], ..source };
        let mut inventory = PredecessorEpochInventory { request, source, routes: vec![source, derived] };
        let exact = inventory.routes_commitment().unwrap();
        inventory.routes.remove(0);
        assert!(inventory.routes_commitment().is_none());
        inventory.routes.insert(0, source);
        inventory.request.predecessor.confirmed_version += 1;
        assert_ne!(inventory.routes_commitment(), Some(exact));
        inventory.request.predecessor.confirmed_version -= 1;
        inventory.request.presenter_written = Basis::new(authority.database_id, 5).to_bytes();
        assert_eq!(inventory.routes_commitment(), Some(exact));
        inventory.request.close.epoch += 1;
        assert_ne!(inventory.routes_commitment(), Some(exact));
        let held = PredecessorEpochDerivativePageRequest {
            scope: inventory.request, predecessor_source: source, page,
        };
        assert!(!held.matches_presenter(authority));
    }

    #[test]
    fn epoch_page_requires_the_exact_writer_basis() {
        let mut held = scan();
        let authority = held.request.authority;
        assert!(held.request.matches_presenter(authority));
        let mut foreign = page(&held, &[1], vec![key(1)], true);
        foreign.request.presenter_written = Basis::new(authority.database_id, 2).to_bytes();
        assert!(foreign.request.matches_presenter(authority));
        assert!(held.advance(&foreign).is_none());

        let request = EpochDerivativePageRequest {
            presenter_written: Basis::new([36; 16], 1).to_bytes(), ..held.request
        };
        assert!(!request.matches_presenter(authority));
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
                scan.advance(&page(&scan, &[1, 2], vec![key(1)], false)),
                Some(RouteAdvance::More)
            ));
            assert!(
                scan.advance(&page(&scan, &[1, 2], vec![replacement], true))
                    .is_none()
            );
            assert_eq!(scan.request.after_reader_key, Some([1; 32]));
            assert!(matches!(
                scan.advance(&page(&scan, &[1, 2], vec![key(2)], true)),
                Some(RouteAdvance::Completed(_))
            ));
        }
    }

    #[test]
    fn route_retirement_rejects_a_truncated_inventory_or_another_close() {
        let mut scan = scan();
        assert!(
            scan.advance(&page(&scan, &[1, 2], vec![key(1)], true))
                .is_none()
        );
        let mut changed = page(&scan, &[1], vec![key(1)], true);
        changed.request.close.at += 1;
        assert!(scan.advance(&changed).is_none());
        assert!(matches!(
            scan.advance(&page(&scan, &[], vec![], true)),
            Some(RouteAdvance::Completed(_))
        ));
    }
}
