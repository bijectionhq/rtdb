use std::collections::BTreeMap;

use ring::digest::{Context, SHA256};
use rtdb_db::ReleasedHolding;
use rtdb_directory::{MemberId, WriterHandoffPin};
use rtdb_stream_journal::Lsn;
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    admin::HolderObservation,
    holder_handoff_evidence::{HoldingHandoff, HoldingMove},
};

use super::{
    journal::refused,
    protocol::{Fence, Selection},
};

const PAGE_SIZE: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CensusOrder {
    pub operation: Uuid,
    pub count: usize,
    pub digest: [u8; 32],
}

impl CensusOrder {
    pub fn from_holdings(operation: Uuid, holdings: &[HolderObservation]) -> Self {
        Self {
            operation,
            count: holdings.len(),
            digest: census_digest(holdings),
        }
    }

    pub fn pages(&self, holdings: &[HolderObservation]) -> impl Iterator<Item = CensusPage> {
        let operation = self.operation;
        holdings
            .chunks(PAGE_SIZE)
            .enumerate()
            .map(move |(index, entries)| CensusPage {
                operation,
                start: index * PAGE_SIZE,
                entries: entries.to_vec(),
            })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CensusPage {
    pub operation: Uuid,
    pub start: usize,
    pub entries: Vec<HolderObservation>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompletedHolding {
    pub placement: HoldingMove,
    pub release: ReleasedHolding,
    pub pin: WriterHandoffPin,
}

impl CompletedHolding {
    pub(crate) fn scope_matches(&self) -> bool {
        self.placement.operation == self.pin.operation
            && self.placement.source == self.pin.source
            && self.placement.source_epoch == self.pin.source_epoch
            && self.pin.source != self.pin.target
            && self
                .pin
                .source_epoch
                .checked_add(2)
                .is_some_and(|first| self.pin.target_epoch >= first)
            && self.release.hold == self.pin.hold
            && self.release.hold == self.placement.hold()
            && self.release.cut.valid()
    }

    pub(super) fn from_handoff(
        selection: &Selection,
        original: &HolderObservation,
        handoff: HoldingHandoff,
    ) -> Result<Self> {
        let placement = HoldingMove::new(
            selection.request.operation,
            original,
            &MemberId(selection.request.successor.incarnation.to_string()),
        )?;
        if handoff.holding != placement
            || handoff.successor.authority != original.authority
            || handoff.successor.incarnation != original.incarnation
            || handoff.successor.holder != placement.target
            || original.epoch.checked_add(2) != Some(handoff.successor.epoch)
        {
            return Err(refused());
        }
        let pin = placement.pin()?;
        Ok(Self {
            placement,
            release: handoff.release,
            pin,
        })
    }
}

#[derive(Clone)]
pub(super) struct Occupied {
    pub order: CensusOrder,
    holdings: Vec<HolderObservation>,
    moved: BTreeMap<Uuid, (Lsn, CompletedHolding)>,
    recovered: BTreeMap<Uuid, (Lsn, CompletedHolding)>,
}

impl Occupied {
    pub fn new(order: CensusOrder) -> Self {
        Self {
            order,
            holdings: Vec::new(),
            moved: BTreeMap::new(),
            recovered: BTreeMap::new(),
        }
    }

    pub fn admit_page(&self, selection: &Selection, page: &CensusPage) -> Result<bool> {
        let end = page
            .start
            .checked_add(page.entries.len())
            .ok_or_else(refused)?;
        if page.operation != self.order.operation
            || page.entries.len() != self.order.count.saturating_sub(page.start).min(PAGE_SIZE)
            || page.entries.is_empty()
            || !page.start.is_multiple_of(PAGE_SIZE)
        {
            return Err(refused());
        }
        if page.start < self.holdings.len() {
            return (self.holdings.get(page.start..end) == Some(page.entries.as_slice()))
                .then_some(false)
                .ok_or_else(refused);
        }
        if page.start != self.holdings.len() {
            return Err(refused());
        }
        let expected = MemberId(selection.request.victim.incarnation.to_string());
        let mut previous = self.holdings.last().map(|holding| holding.authority);
        for holding in &page.entries {
            if holding.authority.is_nil()
                || holding.incarnation == 0
                || holding.epoch == 0
                || holding.epoch.checked_add(2).is_none()
                || holding.holder != expected
                || previous.is_some_and(|earlier| earlier >= holding.authority)
            {
                return Err(refused());
            }
            previous = Some(holding.authority);
        }
        if end == self.order.count
            && fingerprint(
                b"rtdb.writer-placement.census.v1\0",
                self.holdings.iter().chain(&page.entries),
                self.order.count,
            ) != self.order.digest
        {
            return Err(refused());
        }
        Ok(true)
    }

    pub fn add_page(&mut self, page: CensusPage) {
        self.holdings.extend(page.entries);
    }

    pub fn complete(&self) -> Result<&[HolderObservation]> {
        if self.holdings.len() != self.order.count
            || (self.order.count == 0 && self.order.digest != census_digest(&[]))
        {
            return Err(refused());
        }
        Ok(&self.holdings)
    }

    pub fn admit_move(
        &self,
        selection: &Selection,
        proof: &CompletedHolding,
        application: Uuid,
    ) -> Result<bool> {
        let census = self.complete()?;
        let installation = proof.placement.installation;
        let index = census
            .binary_search_by_key(&installation, |holding| holding.authority)
            .map_err(|_| refused())?;
        let expected = HoldingMove::new(
            selection.request.operation,
            &census[index],
            &MemberId(selection.request.successor.incarnation.to_string()),
        )?;
        if expected != proof.placement
            || proof.pin != expected.pin()?
            || !proof.scope_matches()
            || proof.release.writer_epoch.0 == 0
            || proof.release.cut.journal != application
            || !proof.release.cut.valid()
        {
            return Err(refused());
        }
        match self.moved.get(&installation) {
            Some((_, previous)) if previous == proof => Ok(false),
            Some(_) => Err(refused()),
            None => Ok(true),
        }
    }

    pub fn add_move(&mut self, at: Lsn, proof: CompletedHolding) {
        self.moved.insert(proof.placement.installation, (at, proof));
    }

    pub fn moved(&self, installation: Uuid) -> Option<&CompletedHolding> {
        self.moved.get(&installation).map(|(_, proof)| proof)
    }

    pub fn proofs(&self) -> impl Iterator<Item = &(Lsn, CompletedHolding)> {
        self.moved
            .iter()
            .map(|(id, original)| self.recovered.get(id).unwrap_or(original))
    }

    pub fn original_position(&self, installation: Uuid) -> Option<Lsn> {
        self.moved.get(&installation).map(|(at, _)| *at)
    }

    pub fn current(&self, installation: Uuid) -> Option<&CompletedHolding> {
        self.recovered
            .get(&installation)
            .map(|(_, proof)| proof)
            .or_else(|| self.moved(installation))
    }

    pub fn recontinue(&self, proof: &CompletedHolding, target: &MemberId) -> Result<bool> {
        let previous = self
            .current(proof.placement.installation)
            .ok_or_else(refused)?;
        if previous == proof {
            return Ok(false);
        }
        if !proof.scope_matches()
            || previous.placement != proof.placement
            || previous.release != proof.release
            || proof.pin.target != *target
            || proof.pin.target == previous.pin.target
            || proof.pin.target_epoch <= previous.pin.target_epoch
        {
            return Err(refused());
        }
        Ok(true)
    }

    pub fn add_recovered(&mut self, at: Lsn, proof: CompletedHolding) {
        self.recovered
            .insert(proof.placement.installation, (at, proof));
    }

    pub fn fence(&self, selection: &Selection) -> Result<Fence> {
        let count = self.moved.len();
        if count != self.complete()?.len() {
            return Err(refused());
        }
        let proofs = self.moved.values().map(|(_, proof)| proof);
        Ok(Fence {
            reservation: selection.id,
            recipient: selection.request.victim.clone(),
            decision_prefix: fingerprint(
                b"rtdb.writer-placement.occupied-decisions.v1\0",
                proofs
                    .clone()
                    .map(|proof| (&proof.placement, proof.release.writer_epoch)),
                count,
            ),
            data_prefix: fingerprint(
                b"rtdb.writer-placement.occupied-data.v1\0",
                proofs
                    .clone()
                    .map(|proof| (proof.placement.installation, proof.release.cut)),
                count,
            ),
            duties: fingerprint(
                b"rtdb.writer-placement.occupied-duties.v1\0",
                proofs.map(|proof| (proof.placement.installation, proof.release.hold)),
                count,
            ),
        })
    }
}

fn census_digest(census: &[HolderObservation]) -> [u8; 32] {
    fingerprint(
        b"rtdb.writer-placement.census.v1\0",
        census.iter(),
        census.len(),
    )
}

fn fingerprint<T: Serialize>(
    domain: &[u8],
    entries: impl Iterator<Item = T>,
    count: usize,
) -> [u8; 32] {
    let mut digest = Context::new(&SHA256);
    digest.update(domain);
    digest.update(&(count as u64).to_be_bytes());
    for entry in entries {
        let bytes = serde_json::to_vec(&entry).expect("a typed writer placement serializes");
        digest.update(&(bytes.len() as u64).to_be_bytes());
        digest.update(&bytes);
    }
    digest
        .finish()
        .as_ref()
        .try_into()
        .expect("SHA-256 contains 32 bytes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer_retirement::protocol::{Node, Request};
    use rtdb_stream_journal::Epoch;

    #[test]
    fn occupied_writer_census_cannot_omit_or_reorder_a_holding() {
        let node = |i| Node {
            task_arn: format!("task{i}"),
            node: Uuid::from_u128(i),
            incarnation: Uuid::from_u128(i + 10),
        };
        let victim = node(1);
        let operation = Uuid::new_v4();
        let selection = Selection {
            request: Request {
                operation,
                authority: Uuid::new_v4(),
                service_arn: "test".into(),
                victim: victim.clone(),
                successor: node(2),
            },
            id: Uuid::new_v4(),
            membership_revision: 3,
            victims: vec![victim.clone()],
            desired_before: 3,
            minimum_serving_nodes: 2,
            tolerated_zone_losses: 1,
        };
        let holdings = (1..=65)
            .map(|id| HolderObservation {
                authority: Uuid::from_u128(id),
                incarnation: 1,
                epoch: 5,
                holder: MemberId(victim.incarnation.to_string()),
                engine_version: "0".into(),
                directory_version: 12,
                member_version: 3,
                observed_at_ms: 10,
                lease_expires_at_ms: 100,
            })
            .collect::<Vec<_>>();
        let order = CensusOrder::from_holdings(operation, &holdings);
        let mut pages = order.pages(&holdings);
        let first = pages.next().unwrap();
        let second = pages.next().unwrap();
        assert!(pages.next().is_none());
        let mut occupied = Occupied::new(order.clone());
        assert!(occupied.admit_page(&selection, &second).is_err());
        assert!(occupied.admit_page(&selection, &first).unwrap());
        occupied.add_page(first.clone());
        assert!(!occupied.admit_page(&selection, &first).unwrap());
        assert!(occupied.complete().is_err());
        assert!(occupied.fence(&selection).is_err());
        let mut changed = second.clone();
        changed.entries[0].epoch += 1;
        assert!(occupied.admit_page(&selection, &changed).is_err());
        assert!(occupied.admit_page(&selection, &second).unwrap());
        occupied.add_page(second);
        assert_eq!(occupied.complete().unwrap(), holdings);
        let original = &holdings[0];
        let placement = HoldingMove::new(
            operation,
            original,
            &MemberId(selection.request.successor.incarnation.to_string()),
        )
        .unwrap();
        let proof = CompletedHolding {
            pin: placement.pin().unwrap(),
            release: ReleasedHolding {
                hold: placement.hold(),
                writer_epoch: Epoch(1),
                cut: serde_json::from_value(serde_json::json!({
                    "journal": Uuid::new_v4(),
                    "stream": "00000000000000000000000000000001",
                    "through": 7,
                    "root": "11".repeat(32),
                }))
                .unwrap(),
            },
            placement,
        };
        assert!(
            occupied
                .admit_move(&selection, &proof, Uuid::new_v4())
                .is_err()
        );
        assert!(
            occupied
                .admit_move(&selection, &proof, proof.release.cut.journal)
                .unwrap()
        );
        occupied.add_move(Lsn(4), proof.clone());
        assert!(
            !occupied
                .admit_move(&selection, &proof, proof.release.cut.journal)
                .unwrap()
        );
        let replacement = MemberId(Uuid::new_v4().to_string());
        let mut recovered = proof.clone();
        recovered.pin.target = replacement.clone();
        assert!(occupied.recontinue(&recovered, &replacement).is_err());
        recovered.pin.target_epoch += 1;
        assert!(occupied.recontinue(&recovered, &replacement).unwrap());
        occupied.add_recovered(Lsn(5), recovered.clone());
        assert_eq!(occupied.original_position(original.authority), Some(Lsn(4)));
        assert_eq!(occupied.current(original.authority), Some(&recovered));
        assert_eq!(occupied.proofs().next(), Some(&(Lsn(5), recovered)));
        assert!(occupied.fence(&selection).is_err());
    }
}
