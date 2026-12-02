use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_reclaim::{
    State,
    erase::{
        CommittedErase, CommittedReceipt, DeadlineImage, DisposalArmImage, DisposalPlan, Erase,
        ErasureArmImage, ErasureIdentity, ErasureProfile, ErasureState, ErasureStateImage,
        InheritedErase, InheritedOp, Scope, TerminalReadback,
    },
};
use rtdb_types::{
    Anomaly, Iid, Result, TableRef,
    kernel::{Digest, Incarnation, Op, Pos, Receipt},
};
use serde::{Deserialize, Serialize};

use super::ledger::ReclamationSnapshot;

const IMAGE_VERSION: u8 = 1;

impl ReclamationSnapshot {
    pub fn erasure_state(&self, identity: ErasureIdentity) -> Result<ErasureState> {
        decode(self.state(), identity, self.erasure())
    }
}

/// Encode the erasure subrecord for the authenticated reclamation ledger revision.
pub fn encode_erasure_state(state: &ErasureState) -> Result<Bytes> {
    let image = state.erasure_image();
    let wire = Image {
        version: IMAGE_VERSION,
        history: image.identity.history.0,
        current: image.current,
        qualified: image.profile == ErasureProfile::Qualified,
        armed: image.armed.into_values().map(ArmImage::from).collect(),
        inherited: image.inherited.into_iter().map(Inherited::from).collect(),
        disposal: image.disposal.map(Disposal::from),
    };
    serde_json::to_vec(&wire).map(Bytes::from).map_err(invalid)
}

fn decode(ledger: &State, identity: ErasureIdentity, bytes: &[u8]) -> Result<ErasureState> {
    let image: Image = serde_json::from_slice(bytes).map_err(invalid)?;
    if image.version != IMAGE_VERSION || image.history != identity.history.0 {
        return Err(invalid("Erasure image has a different format or history"));
    }
    let mut armed = BTreeMap::new();
    for arm in image.armed {
        let at = arm.at;
        if armed.insert(at, arm.into_image()?).is_some() {
            return Err(invalid("Erasure image repeats an arm position"));
        }
    }
    let image = ErasureStateImage {
        identity,
        current: image.current,
        profile: if image.qualified {
            ErasureProfile::Qualified
        } else {
            ErasureProfile::NoIrreversibleGuarantee
        },
        armed,
        inherited: image
            .inherited
            .into_iter()
            .map(Inherited::into_image)
            .collect(),
        disposal: image.disposal.map(Disposal::into_image),
    };
    ErasureState::restore_erasure(ledger, identity, image).map_err(|error| {
        invalid(format_args!(
            "Erasure image disagrees with the reclamation ledger: {error:?}"
        ))
    })
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.storage/erasure-image", error.to_string())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    version: u8,
    history: Digest,
    current: u64,
    qualified: bool,
    armed: Vec<ArmImage>,
    inherited: Vec<Inherited>,
    disposal: Option<Disposal>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Commit {
    incarnation: Digest,
    position: u64,
    digest: Digest,
}

impl From<CommittedErase> for Commit {
    fn from(value: CommittedErase) -> Self {
        Self {
            incarnation: value.incarnation.0,
            position: value.position,
            digest: value.digest,
        }
    }
}

impl From<Commit> for CommittedErase {
    fn from(value: Commit) -> Self {
        Self {
            incarnation: Incarnation(value.incarnation),
            position: value.position,
            digest: value.digest,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Deadline {
    commit: Commit,
    attempt: u64,
    due_micros: i64,
    acknowledged: bool,
}

impl From<DeadlineImage> for Deadline {
    fn from(value: DeadlineImage) -> Self {
        Self {
            commit: value.identity.into(),
            attempt: value.attempt,
            due_micros: value.due_micros,
            acknowledged: value.acknowledged,
        }
    }
}

impl From<Deadline> for DeadlineImage {
    fn from(value: Deadline) -> Self {
        Self {
            identity: value.commit.into(),
            attempt: value.attempt,
            due_micros: value.due_micros,
            acknowledged: value.acknowledged,
        }
    }
}

type ScopedEntities = Vec<(TableRef, BTreeSet<Iid>)>;

fn encode_scope(scope: &Scope) -> ScopedEntities {
    scope
        .tables()
        .map(|(table, iids)| (table.clone(), iids.clone()))
        .collect()
}

fn decode_scope(scope: ScopedEntities) -> Scope {
    Scope::from_entities(
        scope
            .into_iter()
            .flat_map(|(table, iids)| iids.into_iter().map(move |iid| (table.clone(), iid))),
    )
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArmImage {
    at: u64,
    scope: ScopedEntities,
    bound: u64,
    deadline: Deadline,
    from: u64,
    to: u64,
    rotation: Option<(u64, u64)>,
    clipped_generations: Option<BTreeSet<u64>>,
    receipt: Option<(u64, Digest)>,
}

impl From<ErasureArmImage> for ArmImage {
    fn from(value: ErasureArmImage) -> Self {
        Self {
            at: value.erase.at,
            scope: encode_scope(&value.erase.scope),
            bound: value.erase.bound,
            deadline: value.deadline.into(),
            from: value.from,
            to: value.to,
            rotation: value.rotation_cut_and_generation,
            clipped_generations: value.scoped_generations,
            receipt: value.receipt.map(|receipt| receipt.stored_evidence()),
        }
    }
}

impl ArmImage {
    fn into_image(self) -> Result<ErasureArmImage> {
        let deadline = DeadlineImage::from(self.deadline);
        let receipt = self.receipt.map(|(position, evidence)| {
            let (cut, generation) = self.rotation?;
            let operation = Op::<()>::Receipt(Receipt::Erasure {
                erase_at: Pos(self.at),
                evidence,
            });
            CommittedReceipt::from_erasure_op(
                deadline.identity,
                cut,
                generation,
                position,
                &operation,
            )
        });
        let receipt = match receipt {
            Some(Some(receipt)) => Some(receipt),
            Some(None) => return Err(invalid("Erasure image has an inconsistent receipt")),
            None => None,
        };
        Ok(ErasureArmImage {
            erase: Erase {
                at: self.at,
                scope: decode_scope(self.scope),
                bound: self.bound,
            },
            deadline,
            from: self.from,
            to: self.to,
            rotation_cut_and_generation: self.rotation,
            scoped_generations: self.clipped_generations,
            receipt,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Inherited {
    origin: Commit,
    scope: ScopedEntities,
    bound: u64,
    due_micros: i64,
}

impl From<InheritedErase> for Inherited {
    fn from(value: InheritedErase) -> Self {
        Self {
            origin: value.op.origin.into(),
            scope: encode_scope(&value.op.scope),
            bound: value.op.bound,
            due_micros: value.due_micros,
        }
    }
}

impl Inherited {
    fn into_image(self) -> InheritedErase {
        InheritedErase {
            op: InheritedOp {
                origin: self.origin.into(),
                scope: decode_scope(self.scope),
                bound: self.bound,
            },
            due_micros: self.due_micros,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Disposal {
    through: u64,
    destroy: BTreeSet<u64>,
    retain: BTreeMap<u64, BTreeSet<Digest>>,
    delay_micros: i64,
    plan_position: u64,
    plan_digest: Digest,
    terminal_incarnation: Digest,
    terminal_position: u64,
    last_record_digest: Digest,
    terminal_digest: Digest,
    deadline: Deadline,
}

impl From<DisposalArmImage> for Disposal {
    fn from(value: DisposalArmImage) -> Self {
        Self {
            through: value.plan.through,
            destroy: value.plan.destroy,
            retain: value
                .plan
                .retain
                .into_iter()
                .map(|(generation, forks)| {
                    (generation, forks.into_iter().map(|fork| fork.0).collect())
                })
                .collect(),
            delay_micros: value.plan.delay_micros,
            plan_position: value.plan_record_position,
            plan_digest: value.plan_record_digest,
            terminal_incarnation: value.terminal.incarnation.0,
            terminal_position: value.terminal.final_database_position,
            last_record_digest: value.terminal.last_record_digest,
            terminal_digest: value.terminal.terminal_digest,
            deadline: value.deadline.into(),
        }
    }
}

impl Disposal {
    fn into_image(self) -> DisposalArmImage {
        DisposalArmImage {
            plan: DisposalPlan {
                through: self.through,
                destroy: self.destroy,
                retain: self
                    .retain
                    .into_iter()
                    .map(|(generation, forks)| {
                        (generation, forks.into_iter().map(Incarnation).collect())
                    })
                    .collect(),
                delay_micros: self.delay_micros,
            },
            plan_record_position: self.plan_position,
            plan_record_digest: self.plan_digest,
            terminal: TerminalReadback {
                incarnation: Incarnation(self.terminal_incarnation),
                final_database_position: self.terminal_position,
                last_record_digest: self.last_record_digest,
                terminal_digest: self.terminal_digest,
            },
            deadline: self.deadline.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_reclaim::erase::{Arm, ArmPolicy, ArmSample, arm, confirm_arm, pull_inherited};

    use super::*;

    fn fixture() -> (State, ErasureIdentity, ErasureState, CommittedErase) {
        let domain = rtdb_reclaim::Incarnation(13);
        let identity = ErasureIdentity {
            history: Incarnation([3; 32]),
            ledger: domain,
        };
        let ledger = rtdb_reclaim::install(&State::new(domain), 1).unwrap();
        let ledger = ledger
            .allocate_key(ledger.require_installed(1).unwrap(), domain, domain, 5)
            .unwrap();
        let ledger = ledger
            .allocate_key(ledger.require_installed(1).unwrap(), domain, domain, 6)
            .unwrap();
        let state = ErasureState::new(identity, 5, ErasureProfile::Qualified);
        let committed = CommittedErase {
            incarnation: identity.history,
            position: 0,
            digest: [9; 32],
        };
        (ledger, identity, state, committed)
    }

    #[tokio::test]
    async fn erasure_snapshot_requires_the_key_from_its_own_ledger_revision() {
        use std::sync::Arc;

        use crate::{
            reclaim::ledger::{Ledger, ReclamationLedger},
            sealing::cipher::Cipher,
        };

        let (_, identity, state, _) = fixture();
        let ledger = ReclamationLedger::new(
            Ledger::memory(),
            identity.ledger,
            Arc::new(Cipher::new(&[5; 32]).unwrap()),
        );
        ledger
            .initialize(1, encode_erasure_state(&state).unwrap())
            .await
            .unwrap();
        let error = ledger
            .read()
            .await
            .unwrap()
            .erasure_state(identity)
            .unwrap_err();
        assert_eq!(error.code, "rtdb.storage/erasure-image");
        assert!(
            error
                .message
                .as_deref()
                .is_some_and(|message| message.contains("MissingCurrentGeneration"))
        );
    }

    #[test]
    fn erasure_image_keeps_the_exact_receipt_readback() {
        let (_, _, state, committed) = fixture();
        let Arm::Propose { next, .. } = arm(
            &state,
            Erase {
                at: 0,
                bound: 0,
                scope: Scope::from_entities([]),
            },
            committed,
            ArmSample {
                wall_micros: 42,
                monotonic_ns: 7,
            },
            ArmPolicy::for_lease(30_000_000, 0, 0).unwrap(),
        )
        .unwrap() else {
            panic!("expected arm proposal");
        };
        let operation = Op::<()>::Receipt(Receipt::Erasure {
            erase_at: Pos(0),
            evidence: [6; 32],
        });
        let receipt = CommittedReceipt::from_erasure_op(committed, 1, 6, 2, &operation).unwrap();
        let mut image = next.erasure_image().armed.remove(&0).unwrap();
        image.rotation_cut_and_generation = Some((1, 6));
        image.receipt = Some(receipt);
        let wire = ArmImage::from(image);
        assert_eq!(wire.receipt, Some((2, [6; 32])));
        assert_eq!(wire.into_image().unwrap().receipt, Some(receipt));
    }

    #[test]
    fn erasure_image_round_trips_confirmed_and_inherited_arms() {
        let (ledger, identity, state, committed) = fixture();
        let scope = Scope::from_entities([
            (TableRef::new("other", "accounts"), Iid([4; 16])),
            (TableRef::new("other", "accounts"), Iid([1; 16])),
            (TableRef::new("public", "people"), Iid([2; 16])),
        ]);
        let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
        let Arm::Propose { next, attempt, .. } = arm(
            &state,
            Erase {
                at: 0,
                bound: 0,
                scope: scope.clone(),
            },
            committed,
            ArmSample {
                wall_micros: 42,
                monotonic_ns: 7,
            },
            policy,
        )
        .unwrap() else {
            panic!("expected arm proposal")
        };
        let next = confirm_arm(&next, attempt, 100).unwrap();
        let next = pull_inherited(
            &next,
            [InheritedErase {
                op: InheritedOp {
                    origin: CommittedErase {
                        incarnation: Incarnation([1; 32]),
                        position: u64::MAX,
                        digest: [8; 32],
                    },
                    scope,
                    bound: 7,
                },
                due_micros: -12,
            }],
            &BTreeSet::new(),
        )
        .unwrap();
        let encoded = encode_erasure_state(&next).unwrap();
        let decoded = decode(&ledger, identity, &encoded).unwrap();
        assert_eq!(decoded, next);
        assert_eq!(encode_erasure_state(&decoded).unwrap(), encoded);

        let mut wrong_identity = identity;
        wrong_identity.history.0[0] ^= 1;
        assert!(decode(&ledger, wrong_identity, &encoded).is_err());
    }

    #[test]
    fn erasure_image_fails_closed_on_missing_key_and_repeated_arm() {
        let (ledger, identity, state, committed) = fixture();
        let policy = ArmPolicy::for_lease(30_000_000, 0, 0).unwrap();
        let Arm::Propose { next, .. } = arm(
            &state,
            Erase {
                at: 0,
                bound: 0,
                scope: Scope::from_entities([]),
            },
            committed,
            ArmSample {
                wall_micros: 42,
                monotonic_ns: 7,
            },
            policy,
        )
        .unwrap() else {
            panic!("expected arm proposal")
        };
        let encoded = encode_erasure_state(&next).unwrap();
        let empty = State::new(ledger.database());
        assert!(decode(&empty, identity, &encoded).is_err());

        let mut image: Image = serde_json::from_slice(&encoded).unwrap();
        image
            .armed
            .push(serde_json::from_value(serde_json::to_value(&image.armed[0]).unwrap()).unwrap());
        assert!(decode(&ledger, identity, &serde_json::to_vec(&image).unwrap()).is_err());
    }
}
