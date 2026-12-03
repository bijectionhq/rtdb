
use rtdb_crypt::{DestructionGrant, condemned_generation, stored_frame_digest};

use crate::DatabaseKeys;
use rtdb_types::{
    Anomaly, Result,
    kernel::{Digest, KeyName, ObjectName},
};

/// A generation change at the LSN of the `RootPublish` re-appended under the next generation.
/// That root covers the preceding LSN, so the journal trims through it once the rotation commits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ErasurePlan {
    old: KeyName,
    next: KeyName,
    cut: u64,
    rotate_at: u64,
    trim_through: u64,
    grant_micros: u64,
}

impl ErasurePlan {
    pub fn new(old: KeyName, cut: u64, lease_micros: u64, drift_micros: u64) -> Result<Self> {
        let next = old.generation.checked_add(1).ok_or_else(invalid_plan)?;
        Ok(Self {
            old,
            next: KeyName {
                generation: next,
                ..old
            },
            cut,
            rotate_at: cut.checked_add(1).ok_or_else(invalid_plan)?,
            trim_through: cut.checked_sub(1).ok_or_else(invalid_plan)?,
            grant_micros: lease_micros
                .checked_add(drift_micros)
                .ok_or_else(invalid_plan)?,
        })
    }

    pub fn next_generation(self) -> KeyName {
        self.next
    }

    pub fn publish_lsn(self) -> u64 {
        self.cut
    }

    pub fn rotation_lsn(self) -> u64 {
        self.rotate_at
    }

    pub fn trim_through(self) -> u64 {
        self.trim_through
    }

    pub fn retirement(self, rotation_committed_at: i64) -> Result<Retirement> {
        let unreadable_by = rotation_committed_at
            .checked_add_unsigned(self.grant_micros)
            .ok_or_else(invalid_plan)?;
        Ok(self.retirement_by(unreadable_by))
    }

    pub fn retirement_by(self, unreadable_by: i64) -> Retirement {
        Retirement {
            generation: self.old,
            unreadable_by,
        }
    }
}

/// The old generation and the deadline after which a reader holding it may be refused.
/// The key service destroys it only under a reclamation grant that condemns exactly that generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Retirement {
    generation: KeyName,
    unreadable_by: i64,
}

impl Retirement {
    pub fn generation(self) -> KeyName {
        self.generation
    }

    pub fn unreadable_by(self) -> i64 {
        self.unreadable_by
    }

    /// The same retirement, due no later than `by`.
    pub fn capped(self, by: i64) -> Self {
        Self { unreadable_by: self.unreadable_by.min(by), ..self }
    }

    /// Destroys the retired generation; repeatable. Refuses before the deadline and for a grant that condemns
    /// another generation.
    pub async fn destroy(self, keys: &DatabaseKeys, grant: &DestructionGrant, now: i64) -> Result<()> {
        if condemned_generation(grant) != self.generation {
            return Err(Anomaly::incorrect("rtdb.store/key-grant", "The destruction grant does not condemn the retired generation"));
        }
        if now < self.unreadable_by {
            return Err(Anomaly::new(rtdb_types::AnomalyCategory::Busy, "rtdb.store/key-retirement-early",
                "The retired generation stays readable until its deadline"));
        }
        keys.destroy(grant).await.map(drop)
    }
}

fn invalid_plan() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.store/invalid-erasure-plan",
        "Invalid erasure scope, cut or deadline",
    )
}

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyTableReference {
    pub manifest: ObjectName,
    pub sealing_key: KeyName,
    pub stored_digest: Digest,
}

pub struct VerifiedKeyTableBytes<'a> {
    reference: KeyTableReference,
    stored: &'a [u8],
}

impl VerifiedKeyTableBytes<'_> {
    pub fn reference(&self) -> KeyTableReference {
        self.reference
    }

    pub fn bytes(&self) -> &[u8] {
        self.stored
    }
}

impl KeyTableReference {
    /// Check the table against its authenticated manifest reference before opening its envelope.
    pub fn verify<'a>(
        &self,
        manifest: ObjectName,
        stored: &'a [u8],
    ) -> Result<VerifiedKeyTableBytes<'a>> {
        if self.manifest != manifest || self.stored_digest != stored_frame_digest(stored) {
            return Err(Anomaly::fault(
                "rtdb.store/erasure-key-table",
                "The stored key table disagrees with its authenticated manifest reference",
            ));
        }
        Ok(VerifiedKeyTableBytes {
            reference: *self,
            stored,
        })
    }
}

#[cfg(test)]
mod key_table_reference_tests {
    use rtdb_types::kernel::Incarnation;

    use super::*;

    #[test]
    fn erasure_table_reference_binds_the_full_manifest_name_and_stored_bytes() {
        let manifest = ObjectName {
            incarnation: Incarnation([5; 32]),
            seq: 2,
        };
        let sealing_key = KeyName {
            domain: Incarnation([7; 32]),
            generation: 1,
        };
        let bytes = b"sealed key table";
        let reference = KeyTableReference {
            manifest,
            sealing_key,
            stored_digest: stored_frame_digest(bytes),
        };
        let verified = reference.verify(manifest, bytes).unwrap();
        assert_eq!(verified.reference(), reference);
        assert_eq!(verified.bytes(), bytes);
        let mut other = manifest;
        other.incarnation.0[0] ^= 1;
        assert!(reference.verify(other, bytes).is_err());
        assert!(reference.verify(manifest, b"other sealed table").is_err());
    }
}
