use std::{mem::size_of, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_tx::transact::{ClosureRoute, FactCloseRetirementRequest, NativeClosureCoverage, OriginalFactClose};
use super::{AuthenticatedFactClose, NativeCoverage};
use rtdb_value::{error::Result, position::WireBasis as Basis};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CustodyCarrierAuthority, RetiredEpochSource};
use super::epoch_retirement::{
    has_retirement_presenter,
    page::{admits_retirement_inventory, advances_retirement_reader_key, completes_retirement_census, confirms_retirement_page, page_end},
};

const INVENTORY_DOMAIN: &[u8] = b"rtdb/v1/fact-derivative-inventory-by-reader-key\0";
const DISPOSITION_DOMAIN: &[u8] = b"rtdb/v1/fact-derivative-disposition-by-reader-key\0";

/// Fingerprints from the sealed publication record and its enrolled custody key.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeGeneration {
    pub publication_sha256: [u8; 32],
    pub reader_key_sha256: [u8; 32],
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum DerivativeRetirementMode {
    Rebuilt { survivor_sha256: [u8; 32] },
    RetiredPending,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeKeyDisposition {
    pub generation: DerivativeGeneration,
    pub mode: DerivativeRetirementMode,
    pub excluded_at_ns: u64,
    pub destroyed_at_ns: u64,
    pub exclusion_sha256: [u8; 32],
    pub destruction_sha256: [u8; 32],
}

/// Physical evidence sources are separate from the Store presenting their receipts.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FactRetirementSource {
    Original,
    Retired { retired: RetiredEpochSource, hold_window_micros: i64 },
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredFactCloseRequest {
    pub retired: RetiredEpochSource,
    pub close: FactCloseRetirementRequest,
    pub hold_window_micros: i64,
    pub policy_sha256: [u8; 32],
    pub routes: Vec<ClosureRoute>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactDerivativePageRequest {
    pub authority: CustodyCarrierAuthority,
    pub presenter_written: [u8; Basis::WIDTH],
    pub source: FactRetirementSource,
    pub close: FactCloseRetirementRequest,
    pub policy_sha256: [u8; 32],
    pub routes: Vec<ClosureRoute>,
    pub routes_sha256: [u8; 32],
    pub after_reader_key: Option<[u8; 32]>,
}

impl FactDerivativePageRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        let observes_original = match self.source {
            FactRetirementSource::Original => self.close.original == authority.database_id,
            FactRetirementSource::Retired { retired, hold_window_micros } =>
                retired.describes_fact(authority.database_id, &self.close)
                    && self.close.hold_cutoff_ns(hold_window_micros).is_some(),
        };
        observes_original && self.authority == authority && self.policy_sha256 != [0; 32]
            && self.routes.len() <= 256 && self.routes.windows(2).all(|pair| pair[0] < pair[1])
            && self.routes.binary_search(&self.close.source).is_ok()
            && self.routes_sha256 == OriginalFactClose::route_commitment(&self.routes)
            && has_retirement_presenter(authority, &self.presenter_written)
    }
}

/// The independently sealed inventory covers every generation in reader-key order.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactDerivativePage {
    pub request: FactDerivativePageRequest,
    pub generation_count: u64,
    pub inventory_sha256: [u8; 32],
    pub keys: Vec<DerivativeKeyDisposition>,
    pub exhausted: bool,
}

impl FactDerivativePage {
    pub fn reserve_retention(&self, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
        memory.reserve(self.keys.capacity().saturating_mul(size_of::<DerivativeKeyDisposition>()))
    }
}

#[derive(Serialize)]
pub struct FactDerivativeRetirement {
    presenter: [u8; 16],
    source: FactRetirementSource,
    close: FactCloseRetirementRequest,
    policy_sha256: [u8; 32],
    routes_sha256: [u8; 32],
    generation_count: u64,
    inventory_sha256: [u8; 32],
    disposition_sha256: [u8; 32],
    native_coverage: Option<NativeClosureCoverage>,
}

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum FactRetirementFrame {
    Page {
        keys: Vec<DerivativeKeyDisposition>,
        #[serde(skip)]
        _backing: Arc<MemoryReservation>,
    },
    Retired { receipt: FactDerivativeRetirement },
    Pending,
}

pub struct FactRetirementScan {
    request: FactDerivativePageRequest,
    closed_ns: u64,
    hold_cutoff_ns: u64,
    seal: Option<(u64, [u8; 32])>,
    seen: u64,
    exhausted: bool,
    all_rebuilt: bool,
    inventory: Sha256,
    disposition: Sha256,
}

impl FactDerivativeRetirement {
    pub fn set_native_coverage(&mut self, coverage: Option<NativeCoverage>) {
        self.native_coverage = coverage.map(|coverage| coverage.0);
    }
}

impl FactRetirementScan {
    pub fn request(&self) -> &FactDerivativePageRequest { &self.request }
    pub fn is_exhausted(&self) -> bool { self.exhausted }
    pub fn all_rebuilt(&self) -> bool { self.all_rebuilt }

    fn new(request: FactDerivativePageRequest, closed_ns: u64, hold_cutoff_ns: u64) -> Self {
        let mut inventory = Sha256::new();
        inventory.update(INVENTORY_DOMAIN);
        let mut disposition = Sha256::new();
        disposition.update(DISPOSITION_DOMAIN);
        Self { request, closed_ns, hold_cutoff_ns, seal: None, seen: 0, exhausted: false, all_rebuilt: true,
            inventory, disposition }
    }

    pub fn for_original(original: &AuthenticatedFactClose, authority: CustodyCarrierAuthority, writer: Basis) -> Option<Self> {
        let original = &original.0;
        let close = original.request();
        let closed_ns = u64::try_from(close.first_micros).ok()?.checked_mul(1_000)?;
        let request = FactDerivativePageRequest {
            authority, presenter_written: writer.to_bytes(), source: FactRetirementSource::Original, close: close.clone(),
            policy_sha256: original.policy_sha256(), routes: original.routes().to_vec(),
            routes_sha256: original.routes_sha256(), after_reader_key: None,
        };
        request.matches_presenter(authority).then(|| Self::new(request, closed_ns, original.hold_cutoff_ns()))
    }

    pub fn for_retired(
        request: RetiredFactCloseRequest, authority: CustodyCarrierAuthority, writer: Basis,
    ) -> Option<Self> {
        let closed_ns = u64::try_from(request.close.first_micros).ok()?.checked_mul(1_000)?;
        let hold_cutoff_ns = request.close.hold_cutoff_ns(request.hold_window_micros)?;
        let routes_sha256 = OriginalFactClose::route_commitment(&request.routes);
        let request = FactDerivativePageRequest {
            authority, presenter_written: writer.to_bytes(),
            source: FactRetirementSource::Retired { retired: request.retired, hold_window_micros: request.hold_window_micros },
            close: request.close, policy_sha256: request.policy_sha256, routes: request.routes,
            routes_sha256, after_reader_key: None,
        };
        request.matches_presenter(authority).then(|| Self::new(request, closed_ns, hold_cutoff_ns))
    }

    pub fn advance(&mut self, page: &FactDerivativePage) -> Option<()> {
        let seal = (page.generation_count, page.inventory_sha256);
        if self.exhausted || !confirms_retirement_page(page.request == self.request, seal.1 != [0; 32], self.seal.is_none_or(|prior| prior == seal)) {
            return None;
        }
        let seen = page_end(self.seen, u64::try_from(page.keys.len()).ok()?, seal.0, page.exhausted)?;
        let mut after = self.request.after_reader_key;
        let mut inventory = self.inventory.clone();
        let mut disposition = self.disposition.clone();
        for terminal in &page.keys {
            let publication = terminal.generation.publication_sha256;
            let reader_key = terminal.generation.reader_key_sha256;
            let prior = after.as_ref().unwrap_or(&[0; 32]);
            if !advances_retirement_reader_key(prior, &reader_key)
                || !terminal.confirms(self.closed_ns, self.hold_cutoff_ns, self.request.close.retire_ns)
            {
                return None;
            }
            inventory.update(reader_key);
            inventory.update(publication);
            disposition.update(reader_key);
            disposition.update(publication);
            terminal.commit_terminal(&mut disposition);
            after = Some(reader_key);
        }
        let observed: Option<[u8; 32]> = page.exhausted.then(|| inventory.clone().finalize().into());
        if !admits_retirement_inventory(page.exhausted, observed == Some(seal.1)) {
            return None;
        }
        self.request.after_reader_key = after;
        self.inventory = inventory;
        self.disposition = disposition;
        self.seal = Some(seal);
        self.seen = seen;
        self.exhausted = page.exhausted;
        self.all_rebuilt &= page.keys.iter().all(DerivativeKeyDisposition::has_survivor);
        Some(())
    }

    pub fn finish(self) -> Option<FactDerivativeRetirement> {
        let (count, sealed) = self.seal?;
        let inventory_sha256: [u8; 32] = self.inventory.finalize().into();
        if !completes_retirement_census(self.exhausted, self.seen, count, inventory_sha256 == sealed) {
            return None;
        }
        Some(FactDerivativeRetirement {
            presenter: self.request.authority.database_id, source: self.request.source,
            close: self.request.close, policy_sha256: self.request.policy_sha256, routes_sha256: self.request.routes_sha256,
            generation_count: count, inventory_sha256, disposition_sha256: self.disposition.finalize().into(), native_coverage: None,
        })
    }
}

impl DerivativeKeyDisposition {
    pub(super) fn has_survivor(&self) -> bool {
        matches!(self.mode, DerivativeRetirementMode::Rebuilt { .. })
    }

    pub(super) fn commit_terminal(&self, digest: &mut Sha256) {
        digest.update(self.excluded_at_ns.to_be_bytes());
        digest.update(self.destroyed_at_ns.to_be_bytes());
        digest.update(self.exclusion_sha256);
        digest.update(self.destruction_sha256);
        match self.mode {
            DerivativeRetirementMode::Rebuilt { survivor_sha256 } => {
                digest.update([0]);
                digest.update(survivor_sha256);
            },
            DerivativeRetirementMode::RetiredPending => digest.update([1]),
        }
    }

    pub(super) fn confirms(&self, closed_ns: u64, hold_cutoff_ns: u64, retire_ns: u64) -> bool {
        ![
            self.generation.publication_sha256,
            self.generation.reader_key_sha256,
            self.exclusion_sha256,
            self.destruction_sha256,
        ]
        .contains(&[0; 32])
            && closed_ns <= self.excluded_at_ns
            && self.excluded_at_ns <= retire_ns
            && self.excluded_at_ns <= self.destroyed_at_ns
            && self.destroyed_at_ns >= hold_cutoff_ns
            && match self.mode {
                DerivativeRetirementMode::Rebuilt { survivor_sha256 } => {
                    survivor_sha256 != [0; 32]
                        && survivor_sha256 != self.generation.publication_sha256
                }
                DerivativeRetirementMode::RetiredPending => self.destroyed_at_ns >= retire_ns,
            }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_tx::transact::LogicalFactId;

    use super::*;

    fn scan() -> FactRetirementScan {
        let authority = CustodyCarrierAuthority {
            database_id: [1; 16], source_history: [2; 32], installation: [3; 16],
            registry: [4; 32], original_writer: [5; 32],
        };
        let close = FactCloseRetirementRequest {
            original: authority.database_id,
            source: ClosureRoute { partition: [6; 16], world: [0; 16], relation: [7; 16] },
            id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
            first_micros: 10, first_version: 2, first_ordinal: 1 << 63, at: 4, retire_ns: 20_000,
        };
        let routes = vec![close.source];
        let routes_sha256 = OriginalFactClose::route_commitment(&routes);
        FactRetirementScan::new(FactDerivativePageRequest {
            authority, presenter_written: Basis::new(authority.database_id, 1).to_bytes(), source: FactRetirementSource::Original, close,
            policy_sha256: [14; 32], routes, routes_sha256, after_reader_key: None,
        }, 10_000, 15_000)
    }

    #[test]
    fn retired_fact_pages_use_the_elected_original_and_current_presenter_separately() {
        use super::super::{EpochSourceCut, EpochSourceElection, EpochSourceRetirement};
        let template = scan();
        let authority = template.request.authority;
        let writer = Basis::new(authority.database_id, 1);
        let original = [9; 16];
        let retired = RetiredEpochSource {
            original, election: EpochSourceElection { capture: [10; 16], successor: authority.database_id },
            confirmed_version: 20, source: EpochSourceRetirement {
                through: EpochSourceCut { offset: 4, ordered_at: 30 }, handoff: [11; 32],
            },
        };
        let request = RetiredFactCloseRequest {
            retired, close: FactCloseRetirementRequest { original, at: 20, ..template.request.close },
            hold_window_micros: 5, policy_sha256: template.request.policy_sha256, routes: template.request.routes,
        };
        let mut valid = FactRetirementScan::for_retired(request.clone(), authority, writer).unwrap();
        let mut changed = page(&valid, &[1], vec![key(1)], true);
        let FactRetirementSource::Retired { retired, hold_window_micros } = &mut changed.request.source else { unreachable!() };
        retired.election.capture = [12; 16];
        *hold_window_micros = 4;
        assert!(valid.advance(&changed).is_none());
        valid.advance(&page(&valid, &[1], vec![key(1)], true)).unwrap();
        assert!(matches!(valid.finish().unwrap().source, FactRetirementSource::Retired { .. }));

        let foreign = RetiredFactCloseRequest {
            close: FactCloseRetirementRequest { at: writer.position(), ..request.close.clone() }, ..request.clone()
        };
        assert!(FactRetirementScan::for_retired(foreign, authority, writer).is_none());
        let foreign_writer = Basis::new(original, writer.position());
        assert!(FactRetirementScan::for_retired(request, authority, foreign_writer).is_none());
    }

    fn key(i: u8) -> DerivativeKeyDisposition {
        DerivativeKeyDisposition {
            generation: DerivativeGeneration { publication_sha256: [255 - i; 32], reader_key_sha256: [i + 1; 32] },
            mode: DerivativeRetirementMode::RetiredPending,
            excluded_at_ns: 10_000, destroyed_at_ns: 20_000,
            exclusion_sha256: [12; 32], destruction_sha256: [13; 32],
        }
    }

    fn page(scan: &FactRetirementScan, enrolled: &[u8], keys: Vec<DerivativeKeyDisposition>, exhausted: bool) -> FactDerivativePage {
        let mut hash = Sha256::new();
        hash.update(INVENTORY_DOMAIN);
        for &i in enrolled {
            hash.update([i + 1; 32]);
            hash.update([255 - i; 32]);
        }
        FactDerivativePage {
            request: scan.request.clone(), generation_count: enrolled.len() as u64,
            inventory_sha256: hash.finalize().into(), keys, exhausted,
        }
    }

    #[test]
    fn terminal_readback_requires_the_sealed_census_across_pages() {
        let mut held = scan();
        assert_eq!(held.advance(&page(&held, &[8, 10], vec![key(8)], false)), Some(()));
        assert_eq!(held.advance(&page(&held, &[8, 10], vec![key(10)], true)), Some(()));
        assert_eq!(held.finish().unwrap().generation_count, 2);

        let mut held = scan();
        assert!(held.advance(&page(&held, &[8, 10], vec![key(8)], true)).is_none());

        let mut held = scan();
        assert_eq!(held.advance(&page(&held, &[8, 10], vec![key(8)], false)), Some(()));
        assert!(held.advance(&page(&held, &[8, 11], vec![key(11)], true)).is_none());

        let mut held = scan();
        assert!(held.advance(&page(&held, &[8, 10], vec![key(8), key(11)], true)).is_none());
        assert_eq!(held.request.after_reader_key, None);
        assert_eq!(held.advance(&page(&held, &[8, 10], vec![key(8), key(10)], true)), Some(()));
        assert_eq!(held.finish().unwrap().generation_count, 2);
    }

    #[test]
    fn terminal_pages_refuse_a_different_writer_or_a_reused_reader_key() {
        let mut held = scan();
        let mut foreign = page(&held, &[8], vec![key(8)], true);
        foreign.request.presenter_written = Basis::new(held.request.authority.database_id, 2).to_bytes();
        assert!(held.advance(&foreign).is_none());
        let mut held = scan();
        assert_eq!(held.advance(&page(&held, &[8, 10], vec![key(8)], false)), Some(()));
        let mut second = key(10);
        second.generation.reader_key_sha256 = key(8).generation.reader_key_sha256;
        assert!(held.advance(&page(&held, &[8, 10], vec![second], true)).is_none());
    }

    #[test]
    fn empty_inventory_is_bound_to_the_empty_seal() {
        let mut held = scan();
        assert_eq!(held.advance(&page(&held, &[], vec![], true)), Some(()));
        assert_eq!(held.finish().unwrap().generation_count, 0);
        let mut held = scan();
        let mut forged = page(&held, &[], vec![], true);
        forged.inventory_sha256 = [15; 32];
        assert!(held.advance(&forged).is_none());
        assert!(held.finish().is_none());
    }

    #[test]
    fn fact_retirement_frame_owns_its_charge_through_delivery() {
        let scan = scan();
        let mut keys = Vec::with_capacity(2);
        keys.push(key(8));
        let page = page(&scan, &[8], keys, true);
        let bytes = page.keys.capacity() * size_of::<DerivativeKeyDisposition>();
        assert!(page.reserve_retention(&MemoryBudget::new(bytes - 1)).is_err());
        let memory = MemoryBudget::new(bytes);
        let backing = page.reserve_retention(&memory).unwrap();
        let frame = FactRetirementFrame::Page { keys: page.keys, _backing: backing };
        assert_eq!(memory.used_bytes(), bytes);
        let wire = serde_json::to_value(&frame).unwrap();
        assert_eq!(wire.as_object().unwrap().len(), 2);
        assert_eq!(wire["state"], "page");
        drop(frame);
        assert_eq!(memory.used_bytes(), 0);
    }
}
