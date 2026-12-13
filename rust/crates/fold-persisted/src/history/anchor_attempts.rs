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
