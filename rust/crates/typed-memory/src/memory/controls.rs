//! Decisions that a single independent writer journals alongside decided submissions.
//! The caller serializes access, retains the clock witness with each entry and supplies the durability barrier.
//! Only the engine interprets register state, deadline slots and floor evidence.

use super::{MemoryDatabase, Result, ancestry, retention::Retention, snapshot::invalid};
use super::clock_step::{Control, all_held, carries_register, clock_move, control_code, may_fire, published_at, register_of_clock};
use super::control_step::{
    RegisterMotion, StationaryEntry, advanced_entry, basis_stands, body_end, collection_admitted,
    collection_request, fires, floor_agrees, follows, owes_firing, raises_floor, read_out, register_fits,
    register_floor, register_head, register_motion, same_digest, stationary_entry, witnessed_at,
};
use rtdb_history::{
    history_pin::{FloorClamp, RaisedFloor},
    row_deadline::{RowAddress, Slots},
};
use rtdb_index::read_token::{TokenPayload, TokenSealer};
use rtdb_value::{coord::{TimedCut, Version}, error::Anomaly, hash::Digest, retry_identity::RetryIdentity, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;

struct ControlDigest;

impl TokenPayload for ControlDigest {
    const PURPOSE: &'static str = "rtdb.typed-memory/control/v1";
    const MAX_BYTES: usize = 32;
    fn invalid() -> Anomaly { invalid() }
}

/// The register before one pin or cursor operation, including stationary acknowledgements and refused placements.
pub struct RegisterBasis {
    database: [u8; 16],
    head: u64,
    ancestry: ancestry::Ancestry,
    witness: Option<Timestamp>,
    floor: u64,
    digest: Digest,
}

impl MemoryDatabase {
    /// The persistence boundary of receipt and pin expiry. A replay folds the same lower bound.
    pub fn storage_witness(&self) -> Option<Timestamp> { self.retention.witnessed_lower() }

    pub fn retained_floor(&self) -> Version { Version(self.retention.floor) }

    fn seal_control(&self, head: u64, mut body: Vec<u8>) -> Result<Vec<u8>> {
        let tag = TokenSealer::new(self.id).seal::<ControlDigest>(head, &self.key, &Sha256::digest(&body))?;
        body.extend_from_slice(&tag.into_bytes());
        Ok(body)
    }

    fn control_body<'a>(&self, bytes: &'a [u8], kind: Control) -> Result<&'a [u8]> {
        self.require_live()?;
        let end = body_end(bytes.len(), ControlDigest::MAX_SEALED_BYTES).ok_or_else(invalid)?;
        let (body, tag) = bytes.split_at(end);
        let expected = TokenSealer::new(self.id).open::<ControlDigest>(self.head, &self.key, tag)?;
        if !same_digest(expected.as_slice(), &Sha256::digest(body)) { return Err(invalid()); }
        let mut input = body;
        let (action, prior, witness): (u8, Digest, Option<Timestamp>) = snapshot_read!(&mut input);
        let same_witness = witnessed_at(witness.map(|time| time.0), self.storage_witness().map(|time| time.0));
        if !follows(action, control_code(kind), same_digest(&prior, &self.state.ancestry.0), same_witness) {
            return Err(invalid());
        }
        Ok(input)
    }

    /// Plan the observable effects of a higher lower bound. Usually only the clock advances.
    /// Include the register only if a hold lapses or a fence changes, and only the keys of retired receipts.
    pub fn journal_clock(&self, time: Timestamp) -> Result<Option<Vec<u8>>> {
        self.require_live()?;
        let Some(time) = self.clock_after(time) else { return Ok(None) };
        let mut next = self.retention.detach_snapshot();
        next.witness(time);
        let expired: Vec<_> = self.receipts.keys().filter(|key| key.expired(Some(time))).map(|key| key.as_bytes()).collect();
        let changed = carries_register(self.retention.same_register(&next));
        let mut body = Vec::new();
        snapshot_write!(&mut body, (
            control_code(Control::Clock), self.state.ancestry.0, self.storage_witness(), time, expired, changed,
        ));
        if changed { self.write_register(&mut body, &next)?; }
        self.seal_control(self.head, body).map(Some)
    }

    /// The lower bound that a clock record at `time` installs, where it moves the witness.
    fn clock_after(&self, time: Timestamp) -> Option<Timestamp> {
        clock_move(self.storage_witness().map(|lower| lower.0), time.0).map(Timestamp)
    }

    fn register_digest(&self) -> Result<Digest> { Ok(Sha256::digest(self.register_bytes()?).into()) }

    /// Write `next` after the digest of the register that it replaces.
    fn write_register(&self, body: &mut Vec<u8>, next: &Retention) -> Result<()> {
        snapshot_write!(body, self.register_digest()?);
        next.freeze().encode(body)
    }

    /// The register that a clock record at `time` carries over the present one.
    fn read_register(&self, input: &mut &[u8], time: Timestamp) -> Result<Retention> {
        let prior: Digest = snapshot_read!(input);
        if !same_digest(&prior, &self.register_digest()?) { return Err(invalid()); }
        let next = Retention::decode_snapshot(input, self.birth, self.retention.floor, self.head)?;
        if !register_of_clock(next.witnessed_lower().map(|lower| lower.0), time.0) { return Err(invalid()); }
        Ok(next)
    }

    /// The receipts that a clock record names. Each of them has to be held.
    fn retired_receipts(&self, expired: &[Vec<u8>]) -> Result<Vec<RetryIdentity>> {
        let retired = expired.iter().map(|key| RetryIdentity::decode_ledger_bytes(key)).collect::<Result<Vec<_>>>()?;
        let held: Vec<_> = retired.iter().map(|key| self.receipts.contains_key(key)).collect();
        if !all_held(&held) { return Err(invalid()); }
        Ok(retired)
    }

    /// Apply a recorded expiration without consulting a new clock, retry horizon or pin policy.
    pub(crate) fn install_clock(&mut self, bytes: &[u8]) -> Result<Timestamp> {
        let mut input = self.control_body(bytes, Control::Clock)?;
        let (time, expired, changed): (Timestamp, Vec<Vec<u8>>, bool) = snapshot_read!(&mut input);
        let time = self.clock_after(time).ok_or_else(invalid)?;
        let retired = self.retired_receipts(&expired)?;
        let register = if changed { Some(self.read_register(&mut input, time)?) } else { None };
        if !read_out(input.len()) { return Err(invalid()); }
        if let Some(register) = register { self.retention.replace_register(register); }
        self.retention.install_witness(time);
        for key in retired { self.receipts.remove(&key); }
        Ok(time)
    }

    fn register_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.retention.freeze().encode(&mut bytes)?;
        Ok(bytes)
    }

    /// Take this basis after folding the clock and before calling the native operation.
    pub fn register_basis(&self) -> Result<RegisterBasis> {
        self.require_live()?;
        Ok(RegisterBasis {
            database: self.id, head: self.head, ancestry: self.state.ancestry, witness: self.storage_witness(),
            floor: self.retention.floor, digest: Sha256::digest(self.register_bytes()?).into(),
        })
    }

    /// Capture the resulting bounded register, including tombstones, fences and cursor stands.
    /// No row history, installation identity, caller credentials or requested policy is copied.
    pub fn journal_register(&self, prior: RegisterBasis) -> Result<Option<Vec<u8>>> {
        self.require_live()?;
        if !basis_stands(self.id == prior.database, self.storage_witness() == prior.witness, prior.floor, self.retention.floor) {
            return Err(invalid());
        }
        let register = self.register_bytes()?;
        let at = match register_motion(prior.head, self.head) {
            RegisterMotion::Invalid => return Err(invalid()),
            RegisterMotion::Stationary => match stationary_entry(
                prior.ancestry == self.state.ancestry, same_digest(&prior.digest, &Sha256::digest(&register)),
            ) {
                StationaryEntry::Invalid => return Err(invalid()),
                StationaryEntry::Unchanged => return Ok(None),
                StationaryEntry::Journal => None,
            },
            RegisterMotion::Advance => {
                let expected = prior.ancestry.after(&self.key, &self.id, self.head, self.state.time, &ancestry::Step::Control);
                let stamp = advanced_entry(expected == self.state.ancestry, self.state.time.map(|t| t.0));
                Some(Timestamp(stamp.ok_or_else(invalid)?))
            }
        };
        let mut body = Vec::new();
        snapshot_write!(&mut body, (control_code(Control::Register), prior.ancestry.0, prior.witness, prior.floor, prior.digest, at));
        body.extend_from_slice(&register);
        self.seal_control(prior.head, body).map(Some)
    }

    /// Install a register decision without a new grant, renewal, quota test or cursor handle.
    pub(crate) fn install_register(&mut self, bytes: &[u8]) -> Result<()> {
        let mut input = self.control_body(bytes, Control::Register)?;
        let (floor, prior, at): (u64, Digest, Option<Timestamp>) = snapshot_read!(&mut input);
        if self.birth.excludes(floor) || !register_floor(self.retention.floor, floor, self.head) || !same_digest(&prior, &Sha256::digest(self.register_bytes()?)) {
            return Err(invalid());
        }
        let position = at.map(|time| self.next_cut(time)).transpose()?;
        let next = Retention::decode_snapshot(&mut input, self.birth, floor, register_head(self.head, position))?;
        if !register_fits(
            input.len(), next.witnessed_lower().map(|time| time.0), self.storage_witness().map(|time| time.0),
        ) { return Err(invalid()); }
        // A crash during checkpoint replacement can leave the prior directory with a lower floor.
        if raises_floor(self.retention.floor, floor) {
            let observed = self.retention.collection_floor(floor, self.state.reaction_history_after());
            if !floor_agrees(observed.floor, floor) { return Err(invalid()); }
            self.apply_collection(observed);
        }
        self.retention.replace_register(next);
        if let Some((position, time)) = published_at(position, at) { self.publish_control(position, time); }
        Ok(())
    }

    fn firing_basis(&self, changes: &BTreeMap<RowAddress, Slots>) -> Result<Digest> {
        let mut bytes = Vec::new();
        for row in changes.keys() {
            let previous = self.state.deadlines.get(row);
            snapshot_write!(&mut bytes, (row, previous));
        }
        Ok(Sha256::digest(bytes).into())
    }

    /// Select due slots once at the already folded witness. Persist their post-images before installation.
    pub fn journal_firing(&self) -> Result<Option<Vec<u8>>> {
        self.publication.require_control()?;
        self.require_live()?;
        if !may_fire(self.is_terminal()) { return Err(invalid()); }
        let changes = self.due_changes()?;
        if !owes_firing(changes.len()) { return Ok(None); }
        let mut body = Vec::new();
        snapshot_write!(&mut body, (control_code(Control::Firing), self.state.ancestry.0, self.storage_witness(), self.firing_basis(&changes)?, changes));
        self.seal_control(self.head, body).map(Some)
    }

    pub(crate) fn install_firing(&mut self, bytes: &[u8]) -> Result<()> {
        if !may_fire(self.is_terminal()) { return Err(invalid()); }
        let mut input = self.control_body(bytes, Control::Firing)?;
        let (prior, changes): (Digest, BTreeMap<RowAddress, Slots>) = snapshot_read!(&mut input);
        if !fires(changes.len(), input.len()) || !same_digest(&prior, &self.firing_basis(&changes)?) { return Err(invalid()); }
        self.install_fired(changes);
        Ok(())
    }

    /// Freeze both the effective cut and its binding cause at this head. A submitter can plan on its detached
    /// post-decision snapshot so the submission and its collection share a single WAL record.
    pub fn journal_collection(&mut self, requested: Version) -> Result<Vec<u8>> {
        self.require_collection(requested)?;
        let raised = self.retention.collection_floor(requested.0, self.state.reaction_history_after());
        let mut body = Vec::new();
        snapshot_write!(&mut body, (
            control_code(Control::Collection), self.state.ancestry.0, self.storage_witness(), requested.0, raised.floor, raised.clamp,
        ));
        self.seal_control(self.head, body)
    }

    /// Validate the recorded observation before discarding anything. Recovery can have extra history when
    /// it opened the old checkpoint, but it can neither move the cut nor silently substitute a different clamp.
    pub(crate) fn install_collection(&mut self, bytes: &[u8]) -> Result<RaisedFloor<TimedCut>> {
        let mut input = self.control_body(bytes, Control::Collection)?;
        let (requested, floor, clamp): (u64, u64, Option<FloorClamp>) = snapshot_read!(&mut input);
        let target = collection_request(self.retention.floor, floor, requested, self.head, input.len()).ok_or_else(invalid)?;
        if self.birth.excludes(target) || self.birth.excludes(floor) { return Err(invalid()); }
        let observed = self.retention.collection_floor(target, self.state.reaction_history_after());
        if !collection_admitted(observed.floor, floor, observed.clamp == clamp) { return Err(invalid()); }
        Ok(self.apply_collection(observed))
    }
}

/// Bind the whole journal entry, including opaque host metadata and stationary effects,
/// to its database, key and WAL sequence. Each inner decision also checks its own predecessor.
struct JournalDigest;
impl TokenPayload for JournalDigest {
    const PURPOSE: &'static str = "rtdb.typed-memory/journal/v1";
    const MAX_BYTES: usize = 32;
    fn invalid() -> Anomaly { invalid() }
}

impl MemoryDatabase {
    /// The commitment observed independently after live installation and recovery.
    /// The envelope authenticates stationary decisions that share this ancestry.
    pub(crate) fn journal_ancestry(&self) -> Digest { self.state.ancestry.0 }

    pub(crate) fn seal_entry(&self, sequence: u64, body: &mut Vec<u8>) -> Result<()> {
        self.require_live()?;
        let tag = TokenSealer::new(self.id).seal::<JournalDigest>(sequence, &self.key, &Sha256::digest(&*body))?;
        body.extend_from_slice(&tag.into_bytes());
        Ok(())
    }

    pub(crate) fn open_entry<'a>(&self, sequence: u64, bytes: &'a [u8]) -> Result<&'a [u8]> {
        self.require_live()?;
        let end = body_end(bytes.len(), JournalDigest::MAX_SEALED_BYTES).ok_or_else(invalid)?;
        let (body, tag) = bytes.split_at(end);
        let expected = TokenSealer::new(self.id).open::<JournalDigest>(sequence, &self.key, tag)?;
        if !same_digest(expected.as_slice(), &Sha256::digest(body)) { return Err(invalid()); }
        Ok(body)
    }
}
