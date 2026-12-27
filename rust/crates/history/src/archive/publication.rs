//! Passive state of one conditional publication register.
//! Installation custody commissions disjoint dependency groups once per
//! birth. Unassigned writers share a conservative group. Linked erasure
//! and administrative changes always exclude the entire domain.
use serde::{Deserialize, Serialize};
use super::{Digest, Refusal};

type Database = [u8; 16];

// Bound both operator work and the largest fully prepared register,
// including the provider's JSON envelope (64 KiB).
const MAX_GROUPS: usize = 12;
const MAX_MEMBERS: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum Scope {
    All,
    Group(u16),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Epoch {
    birth: [u8; 16],
    scope: Scope,
    revision: u64,
}

impl Epoch {
    pub fn birth(self) -> [u8; 16] { self.birth }
    pub fn revision(self) -> u64 { self.revision }
}

/// Generation and predecessor belong to the independently enrolled
/// destination. The successor may depend on the as-yet unknown capture.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    pub authority: Digest,
    pub destination: Digest,
    pub generation: u64,
    pub operation: Digest,
    pub predecessor: Option<Digest>,
    pub successor: Option<Digest>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub database: Database,
    pub writer_epoch: u64,
    pub request: Digest,
    pub target: Destination,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub writer: Digest,
    pub incarnation: [u8; 16],
    pub position: u64,
    pub timestamp_us: i64,
    pub closure_revision: Digest,
}

/// The target operation is assigned before capture. An archive can
/// allocate an additional custody operation when it stages the bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    pub successor: Digest,
    pub custody_operation: Option<Digest>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Purpose {
    Change(Digest),
    Erase { database: Database, retry_key: Digest },
    Write { database: Database, retry_key: Digest },
    Capture(Intent),
    Delivery { intent: Intent, observed: Observation },
    Prepared { intent: Intent, observed: Observation, proposal: Proposal },
}

impl Purpose {
    fn intent(self) -> Option<Intent> {
        match self {
            Self::Change(_) | Self::Erase { .. } | Self::Write { .. } => None,
            Self::Capture(intent) | Self::Delivery { intent, .. } | Self::Prepared { intent, .. } => Some(intent),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Verdict {
    Excluded,
    Applied,
    Disclosed,
    Selected { destination: Digest, generation: u64, operation: Digest, predecessor: Option<Digest>, proposal: Proposal },
}

/// The installation independently authenticates both records. These
/// commitments are opaque to the portable state machine.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settlement {
    pub claim: Claim,
    pub fence: Digest,
    pub receipt: Digest,
    pub verdict: Verdict,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub epoch: Epoch,
    pub purpose: Purpose,
    pub attempt: [u8; 16],
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    members: Vec<Database>,
    revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    birth: [u8; 16],
    // Group zero holds every database omitted at commissioning.
    groups: Vec<Group>,
    claims: Vec<Claim>,
}

impl State {
    pub fn initial(birth: [u8; 16], groups: Vec<Vec<Database>>) -> Result<Self, Refusal> {
        let groups = std::iter::once(Vec::new()).chain(groups)
            .map(|members| Group { members, revision: 0 }).collect();
        let state = Self { birth, groups, claims: Vec::new() };
        state.check_groups()?;
        Ok(state)
    }

    fn check_groups(&self) -> Result<(), Refusal> {
        if self.birth == [0; 16] || self.groups.is_empty() || self.groups.len() > MAX_GROUPS + 1
            || !self.groups[0].members.is_empty() {
            return Err(Refusal::InvalidHistory);
        }
        let mut assigned = std::collections::BTreeSet::new();
        for group in self.groups.iter().skip(1) {
            if group.members.is_empty() || group.members.iter().any(|db| !assigned.insert(*db) || assigned.len() > MAX_MEMBERS) {
                return Err(Refusal::InvalidHistory);
            }
        }
        Ok(())
    }

    /// Reject forged combinations (including duplicate attempts, overlapping
    /// claims and a preparation inconsistent with its original intent).
    pub fn validate(&self, birth: [u8; 16]) -> Result<(), Refusal> {
        if self.birth != birth { return Err(Refusal::SourceChanged); }
        self.check_groups()?;
        if self.claims.len() > self.groups.len() { return Err(Refusal::Corrupt); }
        let mut replay = Self { claims: Vec::new(), ..self.clone() };
        for held in &self.claims {
            let purpose = held.purpose.intent().map_or(held.purpose, Purpose::Capture);
            let start = replay.enter(Some(held.epoch), purpose, held.attempt)?;
            let finish = match held.purpose {
                Purpose::Delivery { observed, .. } => replay.observe(start, observed)?,
                Purpose::Prepared { observed, proposal, .. } => {
                    let observed = replay.observe(start, observed)?;
                    replay.prepare(observed, proposal)?
                }
                Purpose::Capture(_) | Purpose::Change(_) | Purpose::Write { .. } | Purpose::Erase { .. } => start,
            };
            if finish != *held { return Err(Refusal::Corrupt); }
        }
        Ok(())
    }

    pub fn claims(&self) -> &[Claim] { &self.claims }

    fn group(&self, database: Database) -> Scope {
        Scope::Group(self.groups.iter().position(|group| group.members.contains(&database)).unwrap_or(0) as u16)
    }

    fn idle(&self, scope: Scope) -> Result<Epoch, Refusal> {
        if self.claims.iter().any(|held| scope == Scope::All || held.epoch.scope == Scope::All || held.epoch.scope == scope) {
            return Err(Refusal::AuthorityUnavailable);
        }
        let index = match scope {
            Scope::All => 0,
            Scope::Group(index) => usize::from(index),
        };
        let revision = self.groups.get(index).ok_or(Refusal::Corrupt)?.revision;
        Ok(Epoch { birth: self.birth, scope, revision })
    }

    pub fn epoch(&self, database: Database) -> Result<Epoch, Refusal> {
        self.idle(self.group(database))
    }

    /// Install the resulting state under the exact CAS tag before dispatch.
    pub fn enter(&mut self, expected: Option<Epoch>, purpose: Purpose, attempt: [u8; 16]) -> Result<Claim, Refusal> {
        if attempt == [0; 16] || self.claims.iter().any(|held| held.attempt == attempt) {
            return Err(Refusal::InvalidHistory);
        }
        let scope = match purpose {
            Purpose::Capture(intent) => {
                let target = intent.target;
                if expected.is_none() || target.authority == [0; 32] || target.operation == [0; 32] || target.destination == [0; 32] {
                    return Err(Refusal::InvalidHistory);
                }
                if self.claims.iter().filter_map(|held| held.purpose.intent())
                    .any(|other| other.target.destination == target.destination || other.target.operation == target.operation) {
                    return Err(Refusal::AuthorityUnavailable);
                }
                self.group(intent.database)
            }
            Purpose::Delivery { .. } | Purpose::Prepared { .. } => return Err(Refusal::InvalidHistory),
            Purpose::Change(_) | Purpose::Erase { .. } => Scope::All,
            Purpose::Write { database, .. } => self.group(database),
        };
        let epoch = self.idle(scope)?;
        if expected.is_some_and(|expected| expected != epoch) { return Err(Refusal::SourceChanged); }
        // Every operation must leave room for a fenced resolution.
        if epoch.revision == u64::MAX || (scope == Scope::All && self.groups.iter().any(|g| g.revision == u64::MAX)) {
            return Err(Refusal::AuthorityUnavailable);
        }
        let claim = Claim { epoch, purpose, attempt };
        self.claims.push(claim);
        self.claims.sort_unstable_by_key(|claim| claim.attempt);
        Ok(claim)
    }

    fn locate(&self, claim: Claim) -> Result<usize, Refusal> {
        self.claims.iter().position(|held| *held == claim).ok_or(Refusal::SourceChanged)
    }

    pub fn observe(&mut self, claim: Claim, observed: Observation) -> Result<Claim, Refusal> {
        let Purpose::Capture(intent) = claim.purpose else { return Err(Refusal::InvalidHistory) };
        let index = self.locate(claim)?;
        let next = Claim { purpose: Purpose::Delivery { intent, observed }, ..claim };
        self.claims[index] = next;
        Ok(next)
    }

    /// A receipt cannot fill in a proposal after the fact. Persist this
    /// transition before invoking conditional selection at the destination.
    pub fn prepare(&mut self, claim: Claim, proposal: Proposal) -> Result<Claim, Refusal> {
        let Purpose::Delivery { intent, observed } = claim.purpose else { return Err(Refusal::InvalidHistory) };
        if intent.target.successor.is_some_and(|expected| proposal.successor != expected)
            || proposal.custody_operation == Some([0; 32]) {
            return Err(Refusal::SourceChanged);
        }
        let index = self.locate(claim)?;
        let next = Claim { purpose: Purpose::Prepared { intent, observed, proposal }, ..claim };
        self.claims[index] = next;
        Ok(next)
    }

    fn remove(&mut self, claim: Claim, invalidate: bool) -> Result<(), Refusal> {
        let index = self.locate(claim)?;
        if invalidate {
            for (i, group) in self.groups.iter_mut().enumerate() {
                if claim.epoch.scope == Scope::All || claim.epoch.scope == Scope::Group(i as u16) {
                    // Space for this increment was reserved by enter.
                    group.revision = group.revision.checked_add(1).ok_or(Refusal::AuthorityUnavailable)?;
                }
            }
        }
        self.claims.remove(index);
        Ok(())
    }

    pub fn complete(&mut self, claim: Claim) -> Result<(), Refusal> {
        self.remove(claim, claim.purpose.intent().is_none())
    }

    pub fn after_fencing(&mut self, evidence: &Settlement) -> Result<(), Refusal> {
        if evidence.fence == [0; 32] || evidence.receipt == [0; 32] {
            return Err(Refusal::AuthorityUnavailable);
        }
        match (evidence.claim.purpose, evidence.verdict) {
            (_, Verdict::Excluded) | (Purpose::Write { .. } | Purpose::Erase { .. } | Purpose::Change(_), Verdict::Applied)
                | (Purpose::Delivery { .. }, Verdict::Disclosed) => {}
            (Purpose::Prepared { intent, proposal, .. }, Verdict::Selected {
                destination, generation, operation, predecessor, proposal: selected,
            }) if intent.target.destination == destination && intent.target.generation == generation
                && intent.target.operation == operation && intent.target.predecessor == predecessor && selected == proposal => {}
            _ => return Err(Refusal::SourceChanged),
        }
        self.remove(evidence.claim, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capture(database: u8, destination: u8, operation: u8) -> Purpose {
        Purpose::Capture(Intent {
            database: [database; 16], writer_epoch: 7, request: [3; 32],
            target: Destination {
                authority: [1; 32], destination: [destination; 32], operation: [operation; 32],
                generation: 42, predecessor: Some([1; 32]), successor: None,
            },
        })
    }

    fn observation() -> Observation {
        Observation { writer: [4; 32], incarnation: [5; 16], position: 11,
            timestamp_us: 12, closure_revision: [6; 32] }
    }

    #[test]
    fn a_receipt_cannot_supply_a_missing_or_different_proposal() {
        let birth = [1; 16];
        let mut state = State::initial(birth, vec![]).unwrap();
        let epoch = state.epoch([2; 16]).unwrap();
        let held = state.enter(Some(epoch), capture(2, 2, 3), [3; 16]).unwrap();
        let observed = state.observe(held, observation()).unwrap();
        let proposal = Proposal { successor: [4; 32], custody_operation: Some([7; 32]) };
        let receipt = |claim, generation, proposal| Settlement {
            claim, fence: [8; 32], receipt: [9; 32],
            verdict: Verdict::Selected { destination: [2; 32], generation, operation: [3; 32],
                predecessor: Some([1; 32]), proposal },
        };
        assert!(state.after_fencing(&receipt(observed, 42, proposal)).is_err());
        let sealed = state.prepare(observed, proposal).unwrap();
        let mut recovered: State = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        recovered.validate(birth).unwrap();
        assert!(recovered.after_fencing(&receipt(observed, 42, proposal)).is_err());
        assert!(recovered.after_fencing(&receipt(sealed, 41, proposal)).is_err());
        assert!(recovered.after_fencing(&receipt(sealed, 42, Proposal { successor: [5; 32], ..proposal })).is_err());
        assert!(recovered.after_fencing(&receipt(sealed, 42, Proposal { custody_operation: None, ..proposal })).is_err());
        assert_eq!(recovered, state);
        recovered.after_fencing(&receipt(sealed, 42, proposal)).unwrap();
        assert!(recovered.claims().is_empty());
        assert_ne!(recovered.epoch([2; 16]).unwrap(), epoch);
        state.complete(sealed).unwrap();
        assert_eq!(state.epoch([2; 16]).unwrap(), epoch);
    }

    #[test]
    fn only_disjoint_effects_commute_and_fencing_preserves_other_turns() {
        let mut initial = State::initial([1; 16], vec![vec![[2; 16], [3; 16]]]).unwrap();
        let a = initial.epoch([2; 16]).unwrap();
        let b = initial.epoch([4; 16]).unwrap();
        let left = |state: &mut State| state.enter(Some(a), capture(2, 2, 3), [7; 16]).unwrap();
        let right = |state: &mut State| state.enter(Some(b), capture(4, 4, 5), [8; 16]).unwrap();
        let mut reverse = initial.clone();
        let first = left(&mut initial);
        assert!(initial.epoch([3; 16]).is_err());
        assert!(initial.enter(Some(b), capture(4, 2, 5), [8; 16]).is_err());
        assert!(initial.enter(Some(b), capture(4, 4, 3), [8; 16]).is_err());
        assert!(initial.enter(None, Purpose::Change([2; 32]), [8; 16]).is_err());
        assert!(initial.enter(None, Purpose::Erase { database: [4; 16], retry_key: [1; 32] }, [8; 16]).is_err());
        let second = right(&mut initial);
        right(&mut reverse);
        left(&mut reverse);
        assert_eq!(initial, reverse);
        initial.after_fencing(&Settlement {
            claim: first, fence: [8; 32], receipt: [9; 32], verdict: Verdict::Excluded,
        }).unwrap();
        assert_eq!(initial.claims(), &[second]);
        initial.complete(second).unwrap();
        assert_eq!(initial.epoch([4; 16]).unwrap(), b);
        assert_ne!(initial.epoch([2; 16]).unwrap(), a);
        let erase = initial.enter(None, Purpose::Erase { database: [4; 16], retry_key: [1; 32] }, [9; 16]).unwrap();
        assert!(initial.epoch([2; 16]).is_err());
        initial.complete(erase).unwrap();
        assert_ne!(initial.epoch([4; 16]).unwrap(), b);
        assert_eq!(initial.epoch([3; 16]).unwrap().revision(), 2);
    }

    #[test]
    fn the_largest_prepared_register_fits_its_provider() {
        assert!(State::initial([1; 16], vec![vec![[1; 16]], vec![[1; 16]]]).is_err());
        let mut groups: Vec<Vec<Database>> = (0..MAX_GROUPS).map(|i| vec![[i as u8; 16]]).collect();
        groups[0].extend((MAX_GROUPS..MAX_MEMBERS).map(|i| [i as u8; 16]));
        let mut state = State::initial([255; 16], groups).unwrap();
        for group in &mut state.groups { group.revision = u64::MAX - 1; }
        for i in 0..=MAX_GROUPS as u8 {
            let db = if i == MAX_GROUPS as u8 { 255 } else { i };
            let epoch = state.epoch([db; 16]).unwrap();
            let intent = Intent {
                database: [db; 16], writer_epoch: u64::MAX, request: [255; 32],
                target: Destination { authority: [255; 32], destination: [255-i; 32], generation: u64::MAX,
                    operation: [255-i; 32], predecessor: Some([255; 32]), successor: Some([255; 32]) },
            };
            let start = state.enter(Some(epoch), Purpose::Capture(intent), [255-i; 16]).unwrap();
            let ready = state.observe(start, Observation { writer: [255; 32], incarnation: [255; 16],
                position: u64::MAX, timestamp_us: i64::MIN, closure_revision: [255; 32] }).unwrap();
            state.prepare(ready, Proposal { successor: [255; 32], custody_operation: Some([255; 32]) }).unwrap();
        }
        state.validate([255; 16]).unwrap();
        // Reserve digits for every byte in the large fixture represented
        // by a short decimal and for the point provider's UUID envelope.
        assert!(serde_json::to_vec(&state).unwrap().len() + 8192 <= 64 * 1024);
    }
}
