//! Canonical evidence for derived constraint effects in held replay.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_types::{Anomaly, EntityId, Interval, Result};
use sha2::{Digest, Sha256};

pub(super) enum ConstraintMember<'a> {
    Removed,
    Occupancy { valid: Interval, occupant: Option<&'a EntityId> },
    Count(i64),
}

#[derive(Default)]
pub(super) struct ConstraintMembers {
    events: BTreeSet<[u8; 32]>,
    reservations: Vec<Arc<MemoryReservation>>,
}

impl ConstraintMembers {
    pub(super) fn insert(
        &mut self,
        id: &EntityId,
        member: ConstraintMember<'_>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        let EntityId::String(id) = id else {
            return Err(invalid());
        };
        let mut event = Sha256::new();
        event.update(b"rtdb.hosted.constraint-member.v1\0");
        frame(&mut event, id.as_bytes());
        match member {
            ConstraintMember::Removed => event.update([0]),
            ConstraintMember::Occupancy { valid, occupant } => {
                event.update([3]);
                event.update(valid.lower().0.to_be_bytes());
                event.update(valid.upper().0.to_be_bytes());
                match occupant {
                    None => event.update([0]),
                    Some(EntityId::String(occupant)) => {
                        event.update([1]);
                        frame(&mut event, occupant.as_bytes());
                    },
                    Some(EntityId::Binary(occupant)) => {
                        event.update([2]);
                        frame(&mut event, occupant);
                    },
                    Some(_) => return Err(invalid()),
                }
            },
            ConstraintMember::Count(count) => {
                event.update([2]);
                event.update(count.to_be_bytes());
            }
        }
        self.reservations.push(memory.reserve(128)?);
        if !self.events.insert(event.finalize().into()) {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) fn finish(self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.hosted.constraint-members.v1\0");
        for event in self.events {
            digest.update(event);
        }
        digest.finalize().into()
    }
}

fn frame(image: &mut Sha256, value: &[u8]) {
    image.update((value.len() as u64).to_be_bytes());
    image.update(value);
}

fn invalid() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.hosted/constraint-proof",
        "A copied constraint member is outside its exact native identity",
    )
}
