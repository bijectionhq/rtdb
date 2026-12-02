use rtdb_tx::transact::{FactCloseRetirementRequest, OriginalFactClose};
use rtdb_types::{Result, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{BTreeSet, CustodyCarrierAuthority, OriginalCarrierObservations};
use super::epoch_retirement::{has_retirement_presenter, page::{confirms_retirement_page, page_end}};

const INVENTORY_DOMAIN: &[u8] = b"rtdb/v1/fact-derivative-inventory\0";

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

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactDerivativePageRequest {
    pub authority: CustodyCarrierAuthority,
    pub presenter_written: [u8; Basis::WIDTH],
    pub close: FactCloseRetirementRequest,
    pub policy_sha256: [u8; 32],
    pub after_publication: Option<[u8; 32]>,
}

impl FactDerivativePageRequest {
    pub fn matches_presenter(&self, authority: CustodyCarrierAuthority) -> bool {
        self.authority == authority && self.close.original == authority.incarnation
            && has_retirement_presenter(authority, &self.presenter_written)
    }
}

/// The independently sealed inventory covers every generation in publication order.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactDerivativePage {
    pub request: FactDerivativePageRequest,
    pub generation_count: u64,
    pub inventory_sha256: [u8; 32],
    pub keys: Vec<DerivativeKeyDisposition>,
    pub exhausted: bool,
}

#[derive(Serialize)]
pub struct FactDerivativeRetirement {
    close: FactCloseRetirementRequest,
    policy_sha256: [u8; 32],
    inventory_sha256: [u8; 32],
    keys: Vec<DerivativeKeyDisposition>,
}

struct FactRetirementScan {
    request: FactDerivativePageRequest,
    closed_ns: u64,
    hold_cutoff_ns: u64,
    seal: Option<(u64, [u8; 32])>,
    inventory: Sha256,
    keys: Vec<DerivativeKeyDisposition>,
    reader_keys: BTreeSet<[u8; 32]>,
}

impl FactRetirementScan {
    fn new(request: FactDerivativePageRequest, closed_ns: u64, hold_cutoff_ns: u64) -> Self {
        let mut inventory = Sha256::new();
        inventory.update(INVENTORY_DOMAIN);
        Self {
            request, closed_ns, hold_cutoff_ns, seal: None, inventory,
            keys: Vec::new(), reader_keys: BTreeSet::new(),
        }
    }

    fn advance(&mut self, page: FactDerivativePage) -> Option<bool> {
        let seal = (page.generation_count, page.inventory_sha256);
        if !confirms_retirement_page(page.request == self.request, seal.1 != [0; 32], self.seal.is_none_or(|prior| prior == seal)) {
            return None;
        }
        page_end(u64::try_from(self.keys.len()).ok()?, u64::try_from(page.keys.len()).ok()?, seal.0, page.exhausted)?;
        for terminal in page.keys {
            let publication = terminal.generation.publication_sha256;
            let reader_key = terminal.generation.reader_key_sha256;
            if self.request.after_publication.is_some_and(|prior| publication <= prior)
                || !terminal.confirms(self.closed_ns, self.hold_cutoff_ns, self.request.close.retire_ns)
                || !self.reader_keys.insert(reader_key)
            {
                return None;
            }
            self.inventory.update(publication);
            self.inventory.update(reader_key);
            self.keys.push(terminal);
            self.request.after_publication = Some(publication);
        }
        self.seal = Some(seal);
        Some(page.exhausted)
    }

    fn finish(self) -> Option<FactDerivativeRetirement> {
        let (count, sealed) = self.seal?;
        let inventory_sha256: [u8; 32] = self.inventory.finalize().into();
        if u64::try_from(self.keys.len()).ok()? != count || inventory_sha256 != sealed {
            return None;
        }
        Some(FactDerivativeRetirement {
            close: self.request.close, policy_sha256: self.request.policy_sha256, inventory_sha256, keys: self.keys,
        })
    }
}

impl FactDerivativeRetirement {
    pub(super) async fn collect(
        original: &OriginalFactClose, authority: CustodyCarrierAuthority, writer: Basis,
        observations: &dyn OriginalCarrierObservations, cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        let close = original.request();
        let Some(closed_ns) = u64::try_from(close.first_micros).ok().and_then(|micros| micros.checked_mul(1_000)) else {
            return Ok(None);
        };
        let request = FactDerivativePageRequest {
            authority, presenter_written: writer.to_bytes(), close: close.clone(),
            policy_sha256: original.policy_sha256(), after_publication: None,
        };
        if !request.matches_presenter(authority) {
            return Ok(None);
        }
        let mut scan = FactRetirementScan::new(request, closed_ns, original.hold_cutoff_ns());
        loop {
            let Some(page) = observations.fact_close_derivative_retirement_page(&scan.request, cancellation).await? else {
                return Ok(None);
            };
            match scan.advance(page) {
                Some(false) => {},
                Some(true) => return Ok(scan.finish()),
                None => return Ok(None),
            }
        }
    }
}

impl DerivativeKeyDisposition {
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
    use rtdb_tx::transact::{ClosureRoute, LogicalFactId};

    use super::*;

    fn scan() -> FactRetirementScan {
        let authority = CustodyCarrierAuthority {
            incarnation: [1; 16], source_history: [2; 32], installation: [3; 16],
            registry: [4; 32], original_writer: [5; 32],
        };
        let close = FactCloseRetirementRequest {
            original: authority.incarnation,
            source: ClosureRoute { partition: [6; 16], world: [0; 16], relation: [7; 16] },
            id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
            first_micros: 10, first_version: 2, first_ordinal: 1 << 63, at: 4, retire_ns: 20_000,
        };
        FactRetirementScan::new(FactDerivativePageRequest {
            authority, presenter_written: Basis::new(authority.incarnation, 1).to_bytes(), close,
            policy_sha256: [14; 32], after_publication: None,
        }, 10_000, 15_000)
    }

    fn key(i: u8) -> DerivativeKeyDisposition {
        DerivativeKeyDisposition {
            generation: DerivativeGeneration { publication_sha256: [i; 32], reader_key_sha256: [i + 1; 32] },
            mode: DerivativeRetirementMode::RetiredPending,
            excluded_at_ns: 10_000, destroyed_at_ns: 20_000,
            exclusion_sha256: [12; 32], destruction_sha256: [13; 32],
        }
    }

    fn page(scan: &FactRetirementScan, enrolled: &[u8], keys: Vec<DerivativeKeyDisposition>, exhausted: bool) -> FactDerivativePage {
        let mut hash = Sha256::new();
        hash.update(INVENTORY_DOMAIN);
        for &i in enrolled {
            hash.update([i; 32]);
            hash.update([i + 1; 32]);
        }
        FactDerivativePage {
            request: scan.request.clone(), generation_count: enrolled.len() as u64,
            inventory_sha256: hash.finalize().into(), keys, exhausted,
        }
    }

    #[test]
    fn terminal_readback_requires_the_sealed_census_across_pages() {
        let mut held = scan();
        assert_eq!(held.advance(page(&held, &[8, 10], vec![key(8)], false)), Some(false));
        assert_eq!(held.advance(page(&held, &[8, 10], vec![key(10)], true)), Some(true));
        assert_eq!(held.finish().unwrap().keys.len(), 2);

        let mut held = scan();
        assert!(held.advance(page(&held, &[8, 10], vec![key(8)], true)).is_none());

        let mut held = scan();
        assert_eq!(held.advance(page(&held, &[8, 10], vec![key(8)], false)), Some(false));
        assert!(held.advance(page(&held, &[8, 11], vec![key(11)], true)).is_none());

        let mut held = scan();
        assert_eq!(held.advance(page(&held, &[8, 10], vec![key(8), key(11)], true)), Some(true));
        assert!(held.finish().is_none());
    }

    #[test]
    fn terminal_pages_refuse_a_different_writer_or_a_reused_reader_key() {
        let mut held = scan();
        let mut foreign = page(&held, &[8], vec![key(8)], true);
        foreign.request.presenter_written = Basis::new(held.request.authority.incarnation, 2).to_bytes();
        assert!(held.advance(foreign).is_none());
        let mut held = scan();
        let mut second = key(10);
        second.generation.reader_key_sha256 = key(8).generation.reader_key_sha256;
        assert!(held.advance(page(&held, &[8, 10], vec![key(8), second], true)).is_none());
    }

    #[test]
    fn empty_inventory_is_bound_to_the_empty_seal() {
        let mut held = scan();
        assert_eq!(held.advance(page(&held, &[], vec![], true)), Some(true));
        assert!(held.finish().unwrap().keys.is_empty());
        let mut held = scan();
        let mut forged = page(&held, &[], vec![], true);
        forged.inventory_sha256 = [15; 32];
        assert_eq!(held.advance(forged), Some(true));
        assert!(held.finish().is_none());
    }
}
