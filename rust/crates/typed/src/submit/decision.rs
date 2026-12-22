//! The commitment a decision's frame header signs, and the opening that proves a reply's outcome under it.
//!
//! The header survives erasure, so the commitment is salted. The salt is random, travels only with the record and its
//! receipt row, and is given to the caller the decision answered.
//! The commitment also binds the digest of the request as the caller sent it, so a decision of another request recorded
//! under the same retry key cannot pass as the answer.

use rtdb_value::{hash::Digest, retry_identity::RetryIdentity};
use sha2::{Digest as _, Sha256};

use super::{AddResult, BoundGroup, Branch, DeadlineMinimumArm, Evidence, Refusal, RowDeadlineAddress, TypedValue, WindowSide};
use crate::fence::FenceValue;

mod framing;
use framing::Framing;

const DOMAIN: &[u8] = b"rtdb/decision/v1\0";

/// The kind of a recorded refusal. The commitment binds the kind. The details a refusal's reason adds to it, such as the
/// bound a capacity refusal names, are not bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefusalClass {
    OutsideEarly,
    OutsideLate,
    ClockExhausted,
    Capacity,
    Fence,
    SourcesRetired,
}

impl RefusalClass {
    /// `None` for a refusal the writer never records.
    pub fn of(refusal: &Refusal) -> Option<Self> {
        use rtdb_value::error::{ConflictKind, Kind};
        match refusal {
            Refusal::OutsideWindow(WindowSide::Early) => Some(Self::OutsideEarly),
            Refusal::OutsideWindow(WindowSide::Late) => Some(Self::OutsideLate),
            Refusal::ClockExhausted => Some(Self::ClockExhausted),
            Refusal::Fence(_) => Some(Self::Fence),
            Refusal::Reaction(error) if error.is(&Kind::Conflict(ConflictKind::ReactionSourcesRetired)) => Some(Self::SourcesRetired),
            refusal if refusal.bound_denial().is_some() => Some(Self::Capacity),
            _ => None,
        }
    }

    fn code(self) -> u8 {
        match self {
            Self::OutsideEarly => 1,
            Self::OutsideLate => 2,
            Self::ClockExhausted => 3,
            Self::Capacity => 4,
            Self::Fence => 5,
            Self::SourcesRetired => 6,
        }
    }
}

/// A recorded outcome, as its commitment binds it. The frame header beside the commitment signs the cut and its time.
pub enum Outcome<'a> {
    /// `Evidence::Applied` with the encoded write admission the decision committed.
    Applied { evidence: &'a Evidence, admission: Option<&'a [u8]> },
    Refused(RefusalClass),
}

/// What the commitment binds besides the receipt key and the outcome.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Binding {
    /// Drawn at random by the writer. Whoever knows it can test guesses of an erased outcome.
    pub salt: [u8; 32],
    /// The digest of the wire request that was decided. The caller computes the same digest of what it sent
    /// (`rtdb_adapter_api::evidence::request`).
    pub request: Digest,
}

impl Binding {
    pub fn to_bytes(self) -> [u8; 64] {
        let mut bytes = [0; 64];
        bytes[..32].copy_from_slice(&self.salt);
        bytes[32..].copy_from_slice(&self.request);
        bytes
    }

    pub fn from_bytes(bytes: &[u8; 64]) -> Self {
        let mut binding = Self { salt: [0; 32], request: [0; 32] };
        binding.salt.copy_from_slice(&bytes[..32]);
        binding.request.copy_from_slice(&bytes[32..]);
        binding
    }
}

impl std::fmt::Debug for Binding {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str("Binding") }
}

/// The commitment to `outcome` recorded under the receipt key `key` ([`super::receipt_key`]).
/// `None` where the evidence is not an applied batch's.
pub fn commitment(binding: &Binding, key: &RetryIdentity, outcome: &Outcome<'_>) -> Option<Digest> {
    Some(Sha256::digest(encoding(binding, key, outcome)?).into())
}

/// What the commitment hashes. Lean `RTDB.Transaction.DecisionEncoding.statement` is its grammar, part for part, and proves
/// that no two decisions share one. A part added, dropped or moved here changes that grammar.
fn encoding(binding: &Binding, key: &RetryIdentity, outcome: &Outcome<'_>) -> Option<Vec<u8>> {
    let mut out = Encoder(Framing::new(DOMAIN));
    out.0.fixed(&binding.salt);
    out.0.fixed(&binding.request);
    out.0.bytes(key.as_bytes());
    match outcome {
        Outcome::Applied { evidence, admission } => {
            let Evidence::Applied {
                head: _, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences,
            } = evidence else { return None };
            out.0.tag(1);
            out.0.tag(match branch { Branch::Primary => 0, Branch::Alternative => 1 });
            out.0.fixed(batch_digest);
            out.each(adds, Encoder::add);
            out.each(condition_adds, Encoder::add);
            out.each(row_deadlines, |out, edited| {
                out.0.fixed(&edited.mutation_ordinal.to_be_bytes());
                out.address(&edited.address);
                match &edited.armed {
                    None => out.0.tag(0),
                    Some(armed) => {
                        out.0.tag(1);
                        out.armed(armed);
                    }
                }
                out.0.tag(match edited.minimum_arm {
                    None => 0,
                    Some(DeadlineMinimumArm::Absolute) => 1,
                    Some(DeadlineMinimumArm::CommitRelative) => 2,
                });
            });
            out.each(cancelled, |out, ended| {
                out.0.fixed(&ended.mutation_ordinal.to_be_bytes());
                out.address(&ended.address);
                out.armed(&ended.armed);
            });
            out.each(erasures, |out, erasure| out.0.fixed(erasure));
            out.each(fit_denials, Encoder::group);
            out.each(fences, |out, state| {
                out.0.fixed(&state.fence.namespace.0);
                out.0.fixed(&state.fence.key.bytes());
                out.0.fixed(&match state.value { FenceValue::At(at) => at.get(), FenceValue::Sealed => 0 }.to_be_bytes());
                out.0.fixed(&state.raised_at.0.to_be_bytes());
            });
            match admission {
                None => out.0.tag(0),
                Some(admission) => {
                    out.0.tag(1);
                    out.0.bytes(admission);
                }
            }
        }
        Outcome::Refused(class) => {
            out.0.tag(2);
            out.0.tag(class.code());
        }
    }
    Some(out.0.into_bytes())
}

struct Encoder(Framing);

impl Encoder {
    fn each<T>(&mut self, items: &[T], item: impl Fn(&mut Self, &T)) {
        self.0.count(items.len());
        items.iter().for_each(|next| item(self, next));
    }

    fn add(&mut self, add: &AddResult) {
        self.0.fixed(&add.mutation_ordinal.to_be_bytes());
        self.0.fixed(&add.effective_delta.to_be_bytes());
    }

    fn address(&mut self, address: &RowDeadlineAddress) {
        self.0.bytes(address.key.table.schema.as_bytes());
        self.0.bytes(address.key.table.table.as_bytes());
        self.0.bytes(&address.key.bytes);
        self.0.bytes(address.role.as_bytes());
    }

    fn armed(&mut self, armed: &rtdb_history::row_deadline::Armed) {
        self.0.fixed(&armed.at_micros.to_be_bytes());
        self.0.fixed(armed.event_id.as_bytes());
    }

    fn group(&mut self, group: &BoundGroup) {
        self.0.bytes(group.table.schema.as_bytes());
        self.0.bytes(group.table.name.as_bytes());
        self.0.bytes(group.index.as_bytes());
        self.each(&group.scope, Self::value);
    }

    fn value(&mut self, value: &TypedValue) {
        match value {
            TypedValue::Null => self.0.tag(0),
            TypedValue::Bool(value) => {
                self.0.tag(1);
                self.0.tag(u8::from(*value));
            }
            TypedValue::Int64(value) => {
                self.0.tag(2);
                self.0.fixed(&value.to_be_bytes());
            }
            TypedValue::Float64(value) => {
                self.0.tag(3);
                self.0.fixed(&value.0.to_bits().to_be_bytes());
            }
            TypedValue::Utf8(value) => {
                self.0.tag(4);
                self.0.bytes(value.as_bytes());
            }
            TypedValue::Binary(value) => {
                self.0.tag(5);
                self.0.bytes(value);
            }
            TypedValue::Timestamp(value) => {
                self.0.tag(6);
                self.0.fixed(&value.to_be_bytes());
            }
            TypedValue::Id(value) => {
                self.0.tag(7);
                self.0.bytes(value);
            }
            TypedValue::Vector(values) => {
                self.0.tag(8);
                self.each(values, |out, value| out.0.fixed(&value.0.to_bits().to_be_bytes()));
            }
            TypedValue::Point { lon, lat } => {
                self.0.tag(9);
                self.0.fixed(&lon.0.to_bits().to_be_bytes());
                self.0.fixed(&lat.0.to_bits().to_be_bytes());
            }
            TypedValue::List(values) => {
                self.0.tag(10);
                self.each(values, Self::value);
            }
            TypedValue::Struct(fields) => {
                self.0.tag(11);
                self.0.count(fields.len());
                for (name, value) in fields {
                    self.0.bytes(name.as_bytes());
                    self.value(value);
                }
            }
            TypedValue::Decimal { scale, unscaled } => {
                self.0.tag(12);
                self.0.tag(*scale);
                self.0.fixed(&unscaled.to_be_bytes());
            }
            TypedValue::Geometry(value) => {
                self.0.tag(13);
                self.0.bytes(value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{coord::{LogCut, LogId, DatabaseId, Version}, timestamp::Timestamp};

    fn applied() -> Evidence {
        Evidence::Applied {
            head: super::super::Head {
                cut: LogCut { log: LogId::of(DatabaseId([1; 16])), through: Version(3) }, time: Some(Timestamp(9)),
            },
            branch: Branch::Primary, batch_digest: [2; 32],
            adds: vec![AddResult { mutation_ordinal: 0, effective_delta: 5 }], condition_adds: Vec::new(),
            row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: vec![[4; 16]], fit_denials: Vec::new(), fences: Vec::new(),
        }
    }

    fn binding(salt: u8, request: u8) -> Binding { Binding { salt: [salt; 32], request: [request; 32] } }

    #[test]
    fn every_part_of_an_outcome_changes_its_commitment() {
        let key = RetryIdentity::perpetual([7; 16]).unwrap();
        let of = |evidence: &Evidence, admission: Option<&[u8]>| {
            commitment(&binding(6, 1), &key, &Outcome::Applied { evidence, admission }).unwrap()
        };
        let base = applied();
        let mut seen = vec![of(&base, None), of(&base, Some(b"admission"))];
        let edit = |change: fn(&mut Evidence)| {
            let mut evidence = applied();
            change(&mut evidence);
            of(&evidence, None)
        };
        seen.push(edit(|evidence| if let Evidence::Applied { branch, .. } = evidence { *branch = Branch::Alternative; }));
        seen.push(edit(|evidence| if let Evidence::Applied { batch_digest, .. } = evidence { batch_digest[0] ^= 1; }));
        seen.push(edit(|evidence| if let Evidence::Applied { adds, .. } = evidence { adds[0].effective_delta = 6; }));
        seen.push(edit(|evidence| if let Evidence::Applied { adds, condition_adds, .. } = evidence { std::mem::swap(adds, condition_adds); }));
        seen.push(edit(|evidence| if let Evidence::Applied { erasures, .. } = evidence { erasures.clear(); }));
        seen.push(commitment(&binding(6, 2), &key, &Outcome::Applied { evidence: &base, admission: None }).unwrap());
        assert_eq!(Binding::from_bytes(&binding(6, 2).to_bytes()), binding(6, 2));
        seen.push(commitment(&binding(5, 1), &key, &Outcome::Applied { evidence: &base, admission: None }).unwrap());
        seen.push(commitment(&binding(6, 1), &RetryIdentity::perpetual([8; 16]).unwrap(), &Outcome::Applied { evidence: &base, admission: None }).unwrap());
        for class in [RefusalClass::OutsideEarly, RefusalClass::OutsideLate, RefusalClass::ClockExhausted,
            RefusalClass::Capacity, RefusalClass::Fence, RefusalClass::SourcesRetired]
        {
            seen.push(commitment(&binding(6, 1), &key, &Outcome::Refused(class)).unwrap());
        }
        let distinct = seen.iter().collect::<std::collections::BTreeSet<_>>();
        assert_eq!(distinct.len(), seen.len());
        let unrecorded = Evidence::Unrecorded(Refusal::ClockExhausted);
        assert!(commitment(&binding(6, 1), &key, &Outcome::Applied { evidence: &unrecorded, admission: None }).is_none());
        assert_eq!(RefusalClass::of(&Refusal::KeyConflict), None);
    }
}
