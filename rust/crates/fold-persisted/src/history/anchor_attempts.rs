use std::collections::BTreeMap;

use prost::Message as _;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{error::{Anomaly, Result}, schema::{Schema, SchemaId}};

use rtdb_format::log_record::shard::FreezeAttempt;
use crate::{errors::ANCHOR_INVALID, proto, schemas::{ANCHOR_ATTEMPTS_ID, ANCHOR_ATTEMPTS_NAME}};

/// Attempt identities by ordinal in one placed record. A present row with no ID
/// explicitly qualifies a clear of a pre-admission freeze.
pub struct AnchorAttempts(pub BTreeMap<u32, Option<FreezeAttempt>>);

impl AnchorAttempts {
    pub fn is_admitted(head: &super::DbHead) -> bool {
        head.admitted_schemas().schemas().any(|(family, id)| family == Self::NAME && id == Self::ID)
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(ANCHOR_INVALID, "An anchor attempts section has invalid or duplicate entries")
}

impl Schema for AnchorAttempts {
    const NAME: &'static str = ANCHOR_ATTEMPTS_NAME;
    const ID: SchemaId = ANCHOR_ATTEMPTS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        use proto::anchor_attempts::{Attempt, Entry};
        if self.0.is_empty() {
            return Err(invalid());
        }

        Ok(proto::AnchorAttempts { entries: self.0.iter().map(|(&effect, attempt)| Entry {
            effect: Some(effect),
            attempt: attempt.map(|attempt| Attempt {
                coordinator: Some(attempt.coordinator.0),
                epoch: Some(attempt.epoch),
                h: Some(attempt.h),
            }),
        }).collect() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::AnchorAttempts::decode(bytes).map_err(|_| invalid())?;
        let mut entries = BTreeMap::new();
        let mut previous = None;
        for entry in message.entries {
            let effect = entry.effect.ok_or_else(invalid)?;
            if previous.is_some_and(|old| old >= effect) {
                return Err(invalid());
            }
            let attempt = entry.attempt.map(|attempt| -> Result<_> {
                Ok(FreezeAttempt {
                    coordinator: ShardId(attempt.coordinator.ok_or_else(invalid)?),
                    epoch: attempt.epoch.ok_or_else(invalid)?,
                    h: attempt.h.ok_or_else(invalid)?,
                })
            }).transpose()?;
            entries.insert(effect, attempt);
            previous = Some(effect);
        }
        if entries.is_empty() {
            return Err(invalid());
        }
        Ok(Self(entries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{catalog::roots::host_inventory, history::{AnchorAttempt, AnchorChange, DbHead}};
    use rtdb_value::unit_digest::UnitAnchorKey;

    #[test]
    fn an_attempt_bearing_birth_root_repeats_its_admission() -> Result<()> {
        let head = DbHead::genesis([1; 16]);
        assert!(head.inherited_birth_admission()?.is_none());
        let inventory = host_inventory();
        let admission = head.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: 2, h: 3 };
        let open = head.fold_anchor(&UnitAnchorKey::of(b"birth freeze")?, &AnchorChange::Erasing {
            plan: [7; 32], since_micros: 4, attempt: AnchorAttempt::Known(attempt),
        })?;
        assert!(open.inherited_birth_admission().is_err());
        let admitted = open.admit_schemas(admission, &inventory)?;
        assert_eq!(admitted.inherited_birth_admission()?.unwrap().schemas().collect::<Vec<_>>(),
            [(AnchorAttempts::NAME, AnchorAttempts::ID)]);
        Ok(())
    }
}
