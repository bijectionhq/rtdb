use rtdb_tx::transact::{EpochCloseRetirementRequest, FactCloseRetirementRequest, OriginalEpochClose, OriginalFactClose};
use serde::Serialize;

use super::{BTreeSet, CustodyCarrierAuthority};

/// Fingerprints from the sealed publication record and its enrolled custody key.
#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DerivativeGeneration {
    pub publication_sha256: [u8; 32],
    pub reader_key_sha256: [u8; 32],
}

pub struct OriginalDerivativeInventory<Close = FactCloseRetirementRequest> {
    pub authority: CustodyCarrierAuthority,
    pub close: Close,
    pub policy_sha256: [u8; 32],
    pub inventory_sha256: [u8; 32],
    pub generations: Vec<DerivativeGeneration>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum DerivativeRetirementMode {
    Rebuilt { survivor_sha256: [u8; 32] },
    RetiredPending,
}

#[derive(Serialize)]
pub struct DerivativeKeyDisposition {
    pub generation: DerivativeGeneration,
    pub mode: DerivativeRetirementMode,
    pub excluded_at_ns: u64,
    pub destroyed_at_ns: u64,
    pub exclusion_sha256: [u8; 32],
    pub destruction_sha256: [u8; 32],
}

pub struct OriginalDerivativeDisposition<Close = FactCloseRetirementRequest> {
    pub authority: CustodyCarrierAuthority,
    pub close: Close,
    pub policy_sha256: [u8; 32],
    pub inventory_sha256: [u8; 32],
    pub keys: Vec<DerivativeKeyDisposition>,
}

pub struct OriginalDerivativeRetirement<Close = FactCloseRetirementRequest> {
    pub inventory: OriginalDerivativeInventory<Close>,
    pub disposition: OriginalDerivativeDisposition<Close>,
}

pub type FactDerivativeRetirement = DerivativeRetirement<FactCloseRetirementRequest>;
pub type EpochDerivativeRetirement = DerivativeRetirement<EpochCloseRetirementRequest>;

#[derive(Serialize)]
pub struct DerivativeRetirement<Close> {
    close: Close,
    policy_sha256: [u8; 32],
    inventory_sha256: [u8; 32],
    keys: Vec<DerivativeKeyDisposition>,
}

impl OriginalDerivativeRetirement<FactCloseRetirementRequest> {
    pub(super) fn confirm(
        self,
        authority: CustodyCarrierAuthority,
        original: &OriginalFactClose,
    ) -> Option<FactDerivativeRetirement> {
        let close = original.request();
        self.confirm_at(authority, close, original.policy_sha256(),
            close.first_micros, original.hold_cutoff_ns(), close.retire_ns)
    }
}

impl OriginalDerivativeRetirement<EpochCloseRetirementRequest> {
    pub(super) fn confirm_epoch(
        self,
        authority: CustodyCarrierAuthority,
        original: &OriginalEpochClose,
    ) -> Option<EpochDerivativeRetirement> {
        let close = original.request();
        self.confirm_at(authority, close, original.policy_sha256(),
            close.close_micros, original.hold_cutoff_ns(), close.retire_ns)
    }
}

impl<Close: PartialEq> OriginalDerivativeRetirement<Close> {
    fn confirm_at(
        self, authority: CustodyCarrierAuthority, close: &Close, policy_sha256: [u8; 32],
        closed_micros: i64, hold_cutoff_ns: u64, retire_ns: u64,
    ) -> Option<DerivativeRetirement<Close>> {
        let Self { inventory, disposition } = self;
        if inventory.authority != authority || &inventory.close != close || inventory.policy_sha256 != policy_sha256 {
            return None;
        }
        disposition.confirm(inventory, closed_micros, hold_cutoff_ns, retire_ns)
    }
}

impl<Close: PartialEq> OriginalDerivativeDisposition<Close> {
    fn confirm(
        self,
        inventory: OriginalDerivativeInventory<Close>,
        closed_micros: i64, hold_cutoff_ns: u64, retire_ns: u64,
    ) -> Option<DerivativeRetirement<Close>> {
        if self.authority != inventory.authority
            || self.close != inventory.close
            || self.policy_sha256 != inventory.policy_sha256
            || self.inventory_sha256 != inventory.inventory_sha256
            || self.inventory_sha256 == [0; 32]
            || self.keys.len() != inventory.generations.len()
            || inventory
                .generations
                .windows(2)
                .any(|pair| pair[0].publication_sha256 >= pair[1].publication_sha256)
        {
            return None;
        }
        let closed_ns = u64::try_from(closed_micros).ok()?.checked_mul(1_000)?;
        let mut reader_keys = BTreeSet::new();
        for (enrolled, terminal) in inventory.generations.into_iter().zip(&self.keys) {
            if terminal.generation != enrolled
                || !reader_keys.insert(enrolled.reader_key_sha256)
                || !terminal.confirms(closed_ns, hold_cutoff_ns, retire_ns)
            {
                return None;
            }
        }
        Some(DerivativeRetirement {
            close: self.close,
            policy_sha256: self.policy_sha256,
            inventory_sha256: self.inventory_sha256,
            keys: self.keys,
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_tx::transact::{ClosureRoute, LogicalFactId};

    use super::*;

    fn observation() -> (OriginalDerivativeInventory, OriginalDerivativeDisposition) {
        let authority = CustodyCarrierAuthority {
            incarnation: [1; 16],
            source_history: [2; 32],
            installation: [3; 16],
            registry: [4; 32],
            original_writer: [5; 32],
        };
        let close = FactCloseRetirementRequest {
            original: authority.incarnation,
            source: ClosureRoute {
                partition: [6; 16],
                world: [0; 16],
                relation: [7; 16],
            },
            id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
            first_micros: 10,
            first_version: 2,
            first_ordinal: 1 << 63,
            at: 4,
            retire_ns: 20_000,
        };
        let generations = vec![
            DerivativeGeneration {
                publication_sha256: [8; 32],
                reader_key_sha256: [9; 32],
            },
            DerivativeGeneration {
                publication_sha256: [10; 32],
                reader_key_sha256: [11; 32],
            },
        ];
        let keys = generations
            .iter()
            .map(|&generation| DerivativeKeyDisposition {
                generation,
                mode: DerivativeRetirementMode::RetiredPending,
                excluded_at_ns: 10_000,
                destroyed_at_ns: 20_000,
                exclusion_sha256: [12; 32],
                destruction_sha256: [13; 32],
            })
            .collect();
        (
            OriginalDerivativeInventory {
                authority,
                close: close.clone(),
                policy_sha256: [14; 32],
                inventory_sha256: [15; 32],
                generations,
            },
            OriginalDerivativeDisposition {
                authority,
                close,
                policy_sha256: [14; 32],
                inventory_sha256: [15; 32],
                keys,
            },
        )
    }

    #[test]
    fn terminal_readback_requires_every_enrolled_key_at_the_exact_original_cut_and_deadline() {
        let (inventory, terminal) = observation();
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_some());

        let (inventory, mut terminal) = observation();
        terminal.keys.pop();
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());

        let (inventory, mut terminal) = observation();
        terminal.keys[1].generation.reader_key_sha256 = [16; 32];
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());

        let (inventory, mut terminal) = observation();
        terminal.authority.registry = [16; 32];
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());

        let (inventory, mut terminal) = observation();
        terminal.close.at -= 1;
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());

        let (inventory, mut terminal) = observation();
        terminal.inventory_sha256 = [16; 32];
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());

        let (inventory, mut terminal) = observation();
        terminal.keys[1].destroyed_at_ns -= 1;
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());

        let (inventory, mut terminal) = observation();
        terminal.keys[1].exclusion_sha256 = [0; 32];
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());
    }

    #[test]
    fn a_confirmed_empty_inventory_still_requires_its_exact_commitment() {
        let (mut inventory, mut terminal) = observation();
        inventory.generations.clear();
        terminal.keys.clear();
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_some());

        let (mut inventory, mut terminal) = observation();
        inventory.generations.clear();
        terminal.keys.clear();
        inventory.inventory_sha256 = [0; 32];
        terminal.inventory_sha256 = [0; 32];
        assert!(terminal.confirm(inventory, 10, 15_000, 20_000).is_none());
    }
}

impl DerivativeKeyDisposition {
    fn confirms(&self, closed_ns: u64, hold_cutoff_ns: u64, retire_ns: u64) -> bool {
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
