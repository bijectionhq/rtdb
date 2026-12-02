use std::num::NonZeroU64;

use rtdb_stream_journal::{StreamId, WriterRoster};
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Binding, State, conflict};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FundedCandidate {
    pub member: Uuid,
    pub residence: Uuid,
    pub proposer: [u8; 32],
    pub principal: [u8; 32],
    pub zone_sha256: [u8; 32],
}

impl FundedCandidate {
    pub fn zone_binding(zone: &str) -> [u8; 32] { Sha256::digest(zone.as_bytes()).into() }

    fn valid(self) -> bool {
        !self.member.is_nil() && !self.residence.is_nil() && self.proposer != [0; 32]
            && self.principal != [0; 32] && self.zone_sha256 != [0; 32]
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FundedPlacement {
    pub installation: Uuid,
    pub slot_generation: NonZeroU64,
    pub route_revision: NonZeroU64,
    pub directory_epoch: NonZeroU64,
    pub serving_epoch: u64,
    pub primary: FundedCandidate,
    pub standby: FundedCandidate,
    pub memory_bytes: NonZeroU64,
    pub cpu_millis_per_second: NonZeroU64,
    pub replay_bytes: NonZeroU64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FundingPlan {
    pub placement: FundedPlacement,
    pub administrator: [u8; 32],
}

impl FundingPlan {
    pub(super) fn valid_for(self, state: &State) -> bool {
        self.administrator != [0; 32] && self.placement.valid_with_administrator(state, self.administrator)
    }
}

impl FundedPlacement {
    fn valid(self) -> bool {
        !self.installation.is_nil() && self.primary.valid() && self.standby.valid()
            && self.primary.member != self.standby.member && self.primary.residence != self.standby.residence
            && self.primary.proposer != self.standby.proposer && self.primary.zone_sha256 != self.standby.zone_sha256
    }

    pub(super) fn valid_for(self, state: &State) -> bool {
        state.funding_authority.is_some_and(|administrator| self.valid_with_administrator(state, administrator))
    }

    fn valid_with_administrator(self, state: &State, administrator: [u8; 32]) -> bool {
        self.valid() && self.primary.principal != administrator && self.standby.principal != administrator
            && state.regional_seal_epoch.is_none()
            && state.serving_epoch() == self.serving_epoch
            && state.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref())
                .is_some_and(|reservation| reservation.installation == self.installation)
    }

    pub fn commitment(self, authority: Uuid, name: &str, binding: Binding, stream: StreamId) -> Result<[u8; 32]> {
        if !self.valid() || authority.is_nil() { return Err(conflict()); }
        let mut digest = Sha256::new();
        digest.update(b"rtdb.activation.funded-placement/v1\0");
        digest.update(authority.as_bytes());
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
        digest.update(binding.incarnation.as_bytes());
        digest.update(binding.revision.to_be_bytes());
        digest.update(stream.0.to_be_bytes());
        digest.update(self.installation.as_bytes());
        for value in [self.slot_generation.get(), self.route_revision.get(), self.directory_epoch.get(), self.serving_epoch,
            self.memory_bytes.get(), self.cpu_millis_per_second.get(), self.replay_bytes.get()]
        {
            digest.update(value.to_be_bytes());
        }
        for candidate in [self.primary, self.standby] {
            digest.update(candidate.member.as_bytes());
            digest.update(candidate.residence.as_bytes());
            digest.update(candidate.proposer);
            digest.update(candidate.principal);
            digest.update(candidate.zone_sha256);
        }
        Ok(digest.finalize().into())
    }

    pub fn roster(self, authority: Uuid, name: &str, binding: Binding, stream: StreamId, administrator: [u8; 32]) -> Result<WriterRoster> {
        if self.primary.principal == administrator || self.standby.principal == administrator {
            return Err(conflict());
        }
        let commitment = self.commitment(authority, name, binding, stream)?;
        WriterRoster::new(self.primary.proposer, self.standby.proposer, commitment, administrator).ok_or_else(conflict)
    }
}
