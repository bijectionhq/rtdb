use std::{collections::BTreeSet, io};

use kernel_history::{
    JournalId,
    attest::{self, Anchor, Authority, VerifiedChain},
    kernel::{self, Ensemble, IdentityId, Params, authority},
};
use sha2::{Digest, Sha256};

use super::{Genesis, Lsn, validate_takeover_quiet};

/// A commissioned namespace pins the same authenticated roster and parameters for every key.
#[derive(Clone, Debug)]
pub struct KeyedNamespace {
    journal: JournalId,
    creator: IdentityId,
    roster_at: Lsn,
    params: Params,
    roster: Ensemble,
}

impl KeyedNamespace {
    /// Validate the commissioning revision against the journal's configured anchor.
    /// Reopen with the original revision so later enrollments and retirements preserve addresses.
    pub fn from_authority(
        anchor: &Anchor,
        proof: &Authority,
        creator: IdentityId,
        roster_at: Lsn,
        params: Params,
        writer_quiet_ms: u64,
    ) -> io::Result<Self> {
        let verified = attest::verify_authority(anchor, anchor.stream(), proof)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Self::from_verified_roster(
            anchor,
            &verified,
            creator,
            roster_at,
            params,
            writer_quiet_ms,
        )
    }

    pub(super) fn from_verified_roster(
        anchor: &Anchor,
        verified: &VerifiedChain,
        creator: IdentityId,
        roster_at: Lsn,
        params: Params,
        writer_quiet_ms: u64,
    ) -> io::Result<Self> {
        if verified.stream() != anchor.stream() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "roster proof belongs to another journal",
            ));
        }
        validate_takeover_quiet(params, writer_quiet_ms)?;
        if !authority::params_ok(params) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Logkeeper genesis parameters",
            ));
        }
        let roster: Ensemble = verified
            .roster_at(roster_at)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "commissioned roster revision is absent",
                )
            })?
            .map(|entry| (entry.member, entry.zone.clone()))
            .collect();
        let zones: BTreeSet<_> = roster.iter().map(|(_, zone)| zone).collect();
        if zones.len() < usize::from(params.n) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "commissioned roster has too few distinct failure zones",
            ));
        }
        Ok(Self {
            journal: anchor.genesis().journal,
            creator,
            roster_at,
            params,
            roster,
        })
    }

    /// Derive the canonical genesis locally. Ranked placement picks one keeper per zone.
    pub fn genesis(&self, key: &[u8]) -> io::Result<Genesis> {
        let digest = Sha256::new()
            .chain_update(b"rtdb/keyed-genesis/v1\0")
            .chain_update(key)
            .finalize();
        let nonce = u128::from_be_bytes(digest[..16].try_into().expect("SHA-256 has 32 bytes"));
        let mut ranked: Vec<_> = self
            .roster
            .iter()
            .map(|entry @ (member, _)| {
                let score: [u8; 32] = Sha256::new()
                    .chain_update(b"rtdb/keyed-placement/v1\0")
                    .chain_update(digest)
                    .chain_update(member.keeper.0.to_be_bytes())
                    .finalize()
                    .into();
                (score, entry)
            })
            .collect();
        ranked.sort_unstable_by(|(left_score, (left, _)), (right_score, (right, _))| {
            right_score
                .cmp(left_score)
                .then_with(|| left.keeper.cmp(&right.keeper))
        });
        let mut zones = BTreeSet::new();
        let members = ranked
            .into_iter()
            .filter(|(_, (_, zone))| zones.insert(zone.as_str()))
            .take(usize::from(self.params.n))
            .map(|(_, entry)| entry.clone())
            .collect();
        let genesis = kernel::Genesis {
            journal: self.journal,
            creator: self.creator,
            nonce,
            roster_at: self.roster_at,
            params: self.params,
            members,
        };
        genesis
            .bytes()
            .map(|bytes| Genesis::new(bytes.into()))
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }
}

#[cfg(test)]
mod tests {
    use kernel_history::{
        KeeperId,
        attest::{JournalProof, RosterEntry},
        kernel::Member,
    };

    use super::*;

    const PARAMS: Params = Params {
        n: 3,
        quiet_ms: 20_000,
        quota_bytes: 4096,
        max_record_bytes: 64,
        max_batch_bytes: 256,
    };

    fn anchor(journal: u128, zones: &[&str]) -> Anchor {
        let members = zones
            .iter()
            .enumerate()
            .map(|(index, zone)| {
                let id = (index as u8) + 1;
                RosterEntry {
                    member: Member {
                        keeper: KeeperId(u128::from(id)),
                        key: [id; 32],
                    },
                    zone: (*zone).into(),
                    attestation: None,
                }
            })
            .collect();
        Anchor::new(
            JournalId(journal),
            Params {
                n: zones.len() as u8,
                ..PARAMS
            },
            members,
        )
        .unwrap()
    }

    fn authority(anchor: &Anchor) -> Authority {
        Authority {
            journal: JournalProof::default(),
            genesis: anchor.genesis().clone(),
            links: vec![],
        }
    }

    #[test]
    fn keyed_genesis_is_stable_and_chooses_one_keeper_per_zone() {
        let anchor = anchor(17, &["a", "a", "b", "c", "d"]);
        let proof = authority(&anchor);
        let namespace =
            KeyedNamespace::from_authority(&anchor, &proof, [3; 32], Lsn(0), PARAMS, 5_000)
                .unwrap();
        let same_namespace =
            KeyedNamespace::from_authority(&anchor, &proof, [3; 32], Lsn(0), PARAMS, 5_000)
                .unwrap();
        let other_namespace =
            KeyedNamespace::from_authority(&anchor, &proof, [4; 32], Lsn(0), PARAMS, 5_000)
                .unwrap();
        let key = b"database-name";
        let derived = namespace.genesis(key).unwrap();
        assert_eq!(
            derived.stream_id().0,
            0x6fcc_75e4_d474_1363_0d85_35db_0a03_6415
        );
        assert_eq!(derived, same_namespace.genesis(key).unwrap());
        assert_ne!(
            derived.stream_id(),
            other_namespace.genesis(key).unwrap().stream_id()
        );
        assert_ne!(
            derived.stream_id(),
            namespace
                .genesis(b"a different database")
                .unwrap()
                .stream_id()
        );
        let kernel = kernel::Genesis::decode(derived.as_bytes()).unwrap();
        assert_eq!(
            (
                kernel.journal,
                kernel.creator,
                kernel.roster_at,
                kernel.params
            ),
            (JournalId(17), [3; 32], Lsn(0), PARAMS)
        );
        assert_eq!(
            kernel
                .members
                .iter()
                .map(|(_, zone)| zone)
                .collect::<BTreeSet<_>>()
                .len(),
            3
        );
        assert_eq!(kernel.stream_id().unwrap(), derived.stream_id());
    }

    #[test]
    fn absent_or_foreign_roster_revisions_cannot_commission_a_namespace() {
        let local = anchor(17, &["a", "b", "c"]);
        let foreign = anchor(18, &["a", "b", "c"]);
        let error = |proof, at| {
            KeyedNamespace::from_authority(&local, &proof, [3; 32], at, PARAMS, 5000)
                .unwrap_err()
                .kind()
        };
        assert_eq!(error(authority(&local), Lsn(1)), io::ErrorKind::NotFound);
        assert_eq!(
            error(authority(&foreign), Lsn(0)),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn commissioned_roster_requires_a_distinct_zone_for_each_slot() {
        let anchor = anchor(17, &["a", "a", "b", "b", "c"]);
        let params = Params { n: 5, ..PARAMS };
        assert_eq!(
            KeyedNamespace::from_authority(
                &anchor,
                &authority(&anchor),
                [3; 32],
                Lsn(0),
                params,
                5000
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::InvalidData
        );
    }
}
