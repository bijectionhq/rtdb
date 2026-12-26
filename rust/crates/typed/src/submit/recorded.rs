//! What outlives a submission once it is answered, for the hosted log and for an embedded journal alike.
//!
//! A record holds effects, and a commitment to each part of the request that it withholds. A frame that commits after a
//! member has resolved an erase therefore carries no content its decision did not judge against the closed units: a refused
//! submission never reached that judgment, and an arm that was not selected never does.
//!
//! A commitment is a SHA-256 digest. A requester that sends a [`Blinding`] with its submission makes the commitments hide
//! what they commit to. Without one, whoever holds a commitment can test a guess of the whole part.

#[path = "recorded_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recorded_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{hash::Digest, retry_identity::RetryIdentity, timestamp::Timestamp, unit_digest::UnitDigest};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{Branch, Mutation, Refusal, RowDeadlineEdit, RowDeadlineEdited, Submit, new_units, reaction::ReactionMutation};
use crate::{generation_floor::{GenerationFloor, GenerationFloors}, judge::BatchOutcome, model::TableName};

/// A requester's value, one for each retry key, that nobody can compute from what the log and the receipts hold. It is random,
/// or a keyed hash of the retry key under a secret RTDB never sees. It hides nothing where the retry key itself can be
/// computed from the content, because records and receipts keep the key or its digest. It travels with the submission, and no record, receipt or answer
/// holds it. It has no serial form of its own. Two submissions compare through their fingerprints alone.
#[derive(Clone, Copy, Eq)]
pub struct Blinding([u8; Self::BYTES]);

impl Blinding {
    pub const BYTES: usize = 32;

    pub fn new(value: [u8; Self::BYTES]) -> Self { Self(value) }

    /// For the wire and the canonical request, which carry the value from the requester to the deciding writer.
    pub fn expose(&self) -> &[u8; Self::BYTES] { &self.0 }

    /// The value that blinds `part` alone. It tells neither the submission's value nor another part's.
    pub fn of_part(&self, part: Part) -> PartBlinding {
        PartBlinding(Sha256::new_with_prefix(b"rtdb.data.v2/submit/part-blinding\0").chain_update(self.0).chain_update(part.tag())
            .finalize().into())
    }
}

/// The time a comparison takes tells nothing of either value.
impl PartialEq for Blinding {
    fn eq(&self, other: &Self) -> bool {
        recorded_step::is_same(std::hint::black_box(recorded_step::difference(&self.0, &other.0)))
    }
}

impl std::fmt::Debug for Blinding {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str("Blinding") }
}

/// The value that blinds one part. The record of a kept arm has that arm's, because its commitment is taken again from it.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct PartBlinding([u8; Blinding::BYTES]);

impl PartBlinding {
    pub fn new(value: [u8; Blinding::BYTES]) -> Self { Self(value) }

    pub fn expose(&self) -> &[u8; Blinding::BYTES] { &self.0 }
}

impl std::fmt::Debug for PartBlinding {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str("PartBlinding") }
}

/// A part of a submission that a record can withhold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Part {
    /// The guards and the condition.
    Premises,
    Primary,
    Alternative,
}

impl Part {
    fn tag(self) -> &'static [u8] {
        match self {
            Self::Premises => b"premises\0",
            Self::Primary => b"primary\0",
            Self::Alternative => b"alternative\0",
        }
    }

    /// The commitment to this part under the fingerprint `domain`, before the part's own bytes. The key binds the part to
    /// its request, so one part submitted under two keys has two commitments. A part with no blinding has a domain of its
    /// own, so no value stands for its absence.
    pub fn commit(self, domain: &'static [u8], key: &RetryIdentity, blinding: Option<&PartBlinding>) -> Sha256 {
        let key = key.as_bytes();
        let digest = Sha256::new_with_prefix(domain).chain_update(self.tag());
        let digest = match blinding {
            Some(blinding) => digest.chain_update(b"blinded\0").chain_update(blinding.0),
            None => digest.chain_update(b"plain\0"),
        };
        digest.chain_update((key.len() as u64).to_be_bytes()).chain_update(key)
    }
}

impl From<Branch> for Part {
    fn from(branch: Branch) -> Self {
        match branch {
            Branch::Primary => Self::Primary,
            Branch::Alternative => Self::Alternative,
        }
    }
}

/// The commitment to each part of a submission. Its fingerprint covers a part only through them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Commitments {
    /// `None` where the submission has neither a guard nor a condition.
    pub premises: Option<Digest>,
    pub primary: Digest,
    /// `None` where the submission has no alternative.
    pub alternative: Option<Digest>,
}

/// What an applied arm did that the writes it became do not show. A record that holds these and the writes needs no
/// operation of the arm to be installed again.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArmEffects {
    /// The edit of each deadline receipt, in its order.
    pub deadlines: Vec<RowDeadlineEdit>,
    #[serde(with = "crate::checkpoint::self_describing")]
    pub reactions: Vec<ReactionMutation>,
    /// The digests of the units it closes, those no stored row carries included.
    pub closed: BTreeSet<UnitDigest>,
    /// The earliest time its erases were asked for ([`super::erase_requested`]).
    pub erase_requested: Option<Timestamp>,
    /// The generation floors it raises.
    pub floors: BTreeMap<[u8; 32], GenerationFloor>,
    /// The tables it defines or drops, with those whose definition it leaves as it was.
    pub schemas: BTreeSet<TableName>,
}

/// The deadline edit that a receipt names by its ordinal in the arm, or the place where the arm has none.
fn deadline_edit(ops: &[Mutation], ordinal: u32) -> Result<&RowDeadlineEdit, usize> {
    let place = recorded_step::named_place(ordinal, ops.len())?;
    let edit = match ops.get(place) { Some(Mutation::RowDeadline(edit)) => Some(edit), _ => None };
    recorded_step::named_edit(edit, place)
}

impl ArmEffects {
    pub fn of(ops: &[Mutation], receipts: &[RowDeadlineEdited]) -> Result<Self, Refusal> {
        let mut effects = Self {
            floors: GenerationFloors::of_arm(ops).entries().clone(), erase_requested: super::erase_requested(ops), ..Self::default()
        };
        for receipt in receipts {
            let edit = deadline_edit(ops, receipt.mutation_ordinal).map_err(|mutation| Refusal::RowDeadline { mutation })?;
            effects.deadlines.push(edit.clone());
        }
        for op in ops { effects.note(op); }
        Ok(effects)
    }

    /// Adds what the writes of `op` do not show, beside its deadline and the floors.
    fn note(&mut self, op: &Mutation) {
        match op {
            Mutation::Reaction(edit) => self.reactions.push(edit.clone()),
            Mutation::Erase(erase) => self.closed.extend(erase.units.iter().map(|unit| UnitDigest::of(unit))),
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => {
                self.schemas.insert(def.table.clone());
            }
            Mutation::DropTable { table, .. } => { self.schemas.insert(table.clone()); }
            _ => {}
        }
    }

    pub fn raised(&self) -> GenerationFloors {
        let mut raised = GenerationFloors::default();
        for (&protection, &floor) in &self.floors { raised.raise(protection, floor); }
        raised
    }
}

impl Submit {
    /// The units of the arm a bound denied. An answer that denies names the scope the arm's rows would have been counted in,
    /// and the arm writes no row whose units would redact it. The receipt depends on these units for that reason. The judge
    /// had found none of them closed: it reads an arm's units before it settles the bounds the arm spends from.
    pub fn denied_units(&self, outcome: &BatchOutcome) -> BTreeSet<Vec<u8>> {
        let denied = match outcome {
            BatchOutcome::Refused(cause) => cause.bound_denial().map(|(branch, _)| branch),
            BatchOutcome::Writes { fit_denials, .. } => (!fit_denials.is_empty()).then_some(Branch::Primary),
        };
        let Some(branch) = denied else { return BTreeSet::new() };
        let ops = self.selected_ops(branch).unwrap_or_default();
        let mut units = new_units(ops, self.selected_adds(branch));
        units.extend(ops.iter().flat_map(Mutation::binding_refs).map(|binding| binding.intent.unit().bytes()));
        units
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::{BoundGroup, Capacity, CapacityDisclosure, HeldUnit, Hold, HoldAt, EraseUnits, Alternative, AssertionGroup, Condition, GlobalRef, Guard};
    use rtdb_value::coord::Version;

    const PARTS: [Part; 3] = [Part::Premises, Part::Primary, Part::Alternative];

    fn key(byte: u8) -> RetryIdentity { RetryIdentity::perpetual([byte; 16]).unwrap() }

    fn commit(part: Part, key: &RetryIdentity, blinding: Option<Blinding>) -> Digest {
        part.commit(b"test/", key, blinding.map(|blinding| blinding.of_part(part)).as_ref()).chain_update(b"content").finalize().into()
    }

    #[test]
    fn a_commitment_binds_its_part_its_key_and_the_presence_and_value_of_its_blinding() {
        let mut seen = BTreeSet::new();
        for part in PARTS {
            for key in [key(1), key(2)] {
                for blinding in [None, Some([0; 32]), Some([7; 32])] {
                    assert!(seen.insert(commit(part, &key, blinding.map(Blinding::new))), "{part:?} {blinding:?}");
                }
            }
        }
    }

    #[test]
    fn one_part_s_blinding_opens_no_other_part() {
        let blinding = Blinding::new([7; 32]);
        for kept in PARTS {
            assert_ne!(blinding.of_part(kept).expose(), blinding.expose());
            for other in PARTS.into_iter().filter(|other| *other != kept) {
                let guess: Digest = other.commit(b"test/", &key(1), Some(&blinding.of_part(kept))).chain_update(b"content").finalize().into();
                assert_ne!(guess, commit(other, &key(1), Some(blinding)), "{kept:?} against {other:?}");
            }
        }
    }

    #[test]
    fn a_blinding_is_neither_printed_nor_serialized_with_its_submission() {
        let mut submit = submit(Vec::new(), Vec::new());
        let plain = bincode::serialize(&submit).unwrap();
        submit.blinding = Some(Blinding::new([7; 32]));
        assert_eq!(bincode::serialize(&submit).unwrap(), plain);
        assert!(format!("{submit:?}").contains("blinding: Some(Blinding)"));
        assert_eq!(format!("{:?}", Blinding::new([7; 32]).of_part(Part::Primary)), "PartBlinding");
    }

    fn submit(ops: Vec<Mutation>, on_false: Vec<Mutation>) -> Submit {
        let condition = Condition::Guards(AssertionGroup::new(vec![Guard::Global {
            record: GlobalRef::Named(b"condition".to_vec()), generation: Version(1),
        }]).unwrap());
        Submit {
            fence_lineage: None, blinding: None, database_id: [1; 32], retry_key: key(1), guards: Vec::new(), ops,
            alternative: Some(Alternative { condition, on_false }), within: None,
        }
    }

    fn delete(unit: &[u8]) -> Mutation {
        Mutation::Delete { table: TableName::new("app", "notes").unwrap(), place: b"p".to_vec(), id: b"a".to_vec(), units: [unit.to_vec()].into() }
    }

    #[test]
    fn an_answer_that_names_a_denied_scope_depends_on_the_denied_arm_alone() {
        let submit = submit(vec![delete(b"unit/primary")], vec![delete(b"unit/alternative")]);
        let full = |branch: Branch| BatchOutcome::Refused(Refusal::CapacityExceeded(Box::new(Capacity { disclosure: Some(CapacityDisclosure {
            table: TableName::new("app", "notes").unwrap(), index: "total".into(), scope: Vec::new(), full: true,
            contributors: Default::default(), first_crossing: None, exact_bound: false,
        }) })).at(branch.into()));
        let applied = |fit_denials| BatchOutcome::Writes {
            branch: Branch::Alternative, writes: Vec::new(), bindings: Vec::new(), adds: Vec::new(), condition_adds: Vec::new(),
            row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: Vec::new(), held_losses: Default::default(), rows_owed: 0, copies_ahead: 0, fit_denials,
        };
        let denial = BoundGroup { table: TableName::new("app", "notes").unwrap(), index: "total".into(), scope: Vec::new() };
        let only = |unit: &[u8]| BTreeSet::from([unit.to_vec()]);
        assert_eq!(submit.denied_units(&full(Branch::Primary)), only(b"unit/primary"));
        assert_eq!(submit.denied_units(&full(Branch::Alternative)), only(b"unit/alternative"));
        assert_eq!(submit.denied_units(&applied(vec![denial])), only(b"unit/primary"));
        // An answer that names no scope depends on no arm that wrote nothing.
        assert!(submit.denied_units(&applied(Vec::new())).is_empty());
        assert!(submit.denied_units(&BatchOutcome::Refused(Refusal::ClockExhausted)).is_empty());
    }

    #[test]
    fn an_arm_s_effects_name_every_unit_it_closes_and_every_schema_it_touches() {
        let unit = b"unit/of-no-row".to_vec();
        let effects = ArmEffects::of(&[
            Mutation::Erase(EraseUnits { units: [unit.clone()].into(), permit: [7; 32], hold: Some(Hold { id: vec![1; 16], at: HoldAt::Source, on: [(unit.clone(), HeldUnit::MayBeGone)].into(), rows: [].into() }), requested_at: None }),
            Mutation::DropTable { table: TableName::new("app", "gone").unwrap(), permit: [7; 32] },
        ], &[]).unwrap();
        assert_eq!(effects.closed, [UnitDigest::of(&unit)].into());
        assert_eq!(effects.schemas, [TableName::new("app", "gone").unwrap()].into());
        assert_eq!(bincode::deserialize::<ArmEffects>(&bincode::serialize(&effects).unwrap()).unwrap(), effects);
    }

    #[test]
    fn an_arm_whose_receipt_edits_no_deadline_has_no_effects() {
        let receipt = RowDeadlineEdited {
            mutation_ordinal: 0, armed: None, minimum_arm: None,
            address: super::super::RowDeadlineAddress {
                key: super::super::Key { table: rtdb_value::id::TableRef::new("app", "notes"), bytes: bytes::Bytes::from_static(b"row") }, role: "due".into(),
            },
        };
        assert_eq!(ArmEffects::of(&[delete(b"unit/primary")], &[receipt]), Err(Refusal::RowDeadline { mutation: 0 }));
    }
}
