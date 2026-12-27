//! One passive writer journals the membership, every member and host
//! metadata under a conditional Logkeeper register turn.
use std::{collections::BTreeMap, io, sync::Arc};
#[cfg(test)]
use std::fs;

pub(in crate::durable) mod delta;
mod journal;
mod manifest;

use manifest::Image;
use rtdb_crypto::symmetric::hkdf_sha256;

use rtdb_typed::{purge::ErasureState, submit::Submit};
use {rtdb_value::{coord::{TimedCut, Version}, format_tag, hash::Digest, timestamp::Timestamp}, rtdb_domain::scope::DecisionScope};

use super::invalid;
use rtdb_effects::journal::{CommitError, Expectation, JournalDirectory, Settlement};
use crate::memory::family::{Preparation, transition::{Discard, ForkClosure, ForkOrder, ForkReservation, Retirement, SealError, SplitTarget, TerminalRetention}};
use rtdb_domain::lapse::WitnessedLower;
use crate::memory::{
    ForkShare, LocalClock, MemoryDatabase, StampRefusal, SubmitOrder,
    family::{Birth, FamilySet, FamilyWriters, Registered, Standalone, KeptCopy, MemberRoute, transaction::Progress, transition::{FamilyCut, FamilyMember, SettlementReport}},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_w32_step;
#[path = "family_w42_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_w42_step;
use family_step::{FamilyTurn, Moment, Roster};
use family_w32_step::Discarding;

const DOMAIN: &[u8] = format_tag::named(b"rtdb/typed-memory/durable-family/v18\0");
type Id = [u8; 16];
type Members = BTreeMap<Id, MemoryDatabase>;
type Opening = BTreeMap<Id, [u8; 32]>;

/// A passive codec for a registered family inside an authenticated host WAL.
/// The host owns the append decision, authentication and crash barrier.
/// Each segment begins with a checkpoint. Later decisions carry just the
/// native record edits and a commitment to both ends of the transition.
/// No call here establishes file retirement or writer exclusion.
#[derive(Default)]
pub struct ManagedCheckpoint(Option<Detached>);

struct Detached {
    image: Image,
    entries: BTreeMap<Id, crate::memory::family::image::SnapshotEntries>,
}

impl Detached {
    fn new<'a>(image: Image, members: impl IntoIterator<Item = &'a MemoryDatabase>) -> Self {
        let entries = members.into_iter().map(|db| {
            (db.cut().basis.database_id(), crate::memory::family::image::SnapshotEntries::capture(db))
        }).collect();
        Self { image, entries }
    }
}

impl ManagedCheckpoint {
    /// Full segment-start encoding of the staged or reopened image, including
    /// its commitment. Before the first image there are no bytes to store.
    pub fn checkpoint_len(&self) -> usize {
        family_w32_step::checkpoint_bytes(size_of::<Digest>(), self.0.as_ref().map(|state| state.image.checkpoint_len()))
    }

    /// Stage against the last committed checkpoint. Install the returned
    /// successor only when its enclosing record is durable.
    pub fn stage<'a>(
        &self, families: &FamilySet<Registered>, members: impl IntoIterator<Item = &'a MemoryDatabase>,
        projection: Vec<u8>,
    ) -> io::Result<(Self, Vec<u8>)> {
        let members: Vec<_> = members.into_iter().collect();
        let metadata = FamilyMetadata::changes(families, projection, BTreeMap::new());
        let prior = self.0.as_ref();
        let image = Image::capture_members(families, &members, &metadata, prior.map(|p| &p.image), prior.map(|p| &p.entries))?;
        let mut bytes = Vec::new();
        if let Some(before) = prior { bytes.extend_from_slice(&before.image.digest()); }
        bytes.extend_from_slice(&image.digest());
        let records = match prior {
            Some(before) => image.changes(&before.image),
            None => image.checkpoint(),
        };
        bytes.extend_from_slice(&records);
        Ok((Self(Some(Detached::new(image, members))), bytes))
    }

    /// Validate the complete family before releasing the host attachment.
    pub fn reopen(&self, bytes: &[u8]) -> io::Result<(Self, FamilyState<Registered>)> {
        let prior = self.0.as_ref().map(|p| &p.image);
        let bytes = match prior {
            Some(before) => bytes.strip_prefix(&before.digest()[..]).ok_or_else(|| invalid("wrong family predecessor"))?,
            None => bytes,
        };
        let (expected, records) = bytes.split_first_chunk::<32>().ok_or_else(|| invalid("short family commitment"))?;
        let image = Image::read(records, prior)?;
        require!(&image.digest() == expected, "wrong family commitment");
        let state = image.restore::<Registered>()?;
        require!(state.timeline.is_empty(), "unexpected detached timeline");
        let mut entries = BTreeMap::new();
        for (&id, db) in &state.members {
            let baseline = crate::memory::family::image::SnapshotEntries::reopened(db).map_err(io::Error::other)?;
            entries.insert(id, baseline);
        }
        Ok((Self(Some(Detached { image, entries })), state))
    }
}

/// The installation's current directory and explicit edits to its
/// per-position evidence. Omitted keys inherit their predecessor. Retiring
/// a member also retires every host record under that member's identity.
#[derive(Clone, Default)]
pub struct FamilyMetadata {
    predecessor: crate::memory::family::Publication,
    directory: Vec<u8>,
    edits: BTreeMap<(Id, u64), Option<Arc<[u8]>>>,
}

impl FamilyMetadata {
    /// Freeze inserts, replacements and removals against the exact
    /// predecessor that produced them. Use None only to remove a key.
    pub fn changes<A: FamilyWriters>(
        families: &FamilySet<A>, directory: Vec<u8>, edits: BTreeMap<(Id, u64), Option<Arc<[u8]>>>,
    ) -> Self {
        Self { predecessor: families.publication.clone(), directory, edits }
    }
}

/// Each database and the host projection at exactly the same committed turn.
/// The metadata is opaque to RTDB. Use a host schema version in it.
#[derive(Default)]
pub struct FamilyState<A: FamilyWriters = Standalone> {
    pub(crate) families: FamilySet<A>,
    pub(crate) members: Members,
    pub metadata: Vec<u8>,
    timeline: BTreeMap<(Id, u64), Arc<[u8]>>,
    // Detect a callback installing an older or foreign snapshot wholesale.
    identity: Arc<()>,
}

impl<A: FamilyWriters> FamilyState<A> {
    /// Rebuild the enclosing installation once, consuming the entire recovered
    /// image. An ordinary transaction cannot mutate the raw member map.
    pub fn into_parts(self) -> (FamilySet<A>, Members, Vec<u8>, BTreeMap<(Id, u64), Arc<[u8]>>) {
        (self.families, self.members, self.metadata, self.timeline)
    }

    fn projection(&self) -> FamilyMetadata {
        FamilyMetadata::changes(&self.families, self.metadata.clone(), BTreeMap::new())
    }
}

impl FamilyState<Standalone> {
    /// A published memory view. Use this state's erase_status for durable evidence.
    pub fn member(&self, id: Id) -> Option<&MemoryDatabase> {
        self.members.get(&id).filter(|_| self.families.published(id))
    }

    /// A decision made inside this transaction still owes publication.
    pub fn erase_status(&self, id: Id, erase: &[u8; 16]) -> io::Result<ErasureState> {
        self.member(id).ok_or_else(|| invalid("missing erase issuer"))?
            .durable_erase_status(erase).map_err(io::Error::other)
    }

    pub fn root(&self, id: Id) -> Option<Id> { self.families.root(id) }

    /// The native route binds the retry identity, ordered predecessor,
    /// visibility and clock. Commit the returned settlement report with
    /// any installation metadata in the same transaction.
    pub fn submit(
        &mut self, id: Id, request: &Submit, principal: Digest, visibility: &DecisionScope, clock: LocalClock,
    ) -> io::Result<(Result<SubmitOrder, StampRefusal>, SettlementReport)> {
        self.families.submit(id, &mut self.members, request, principal, visibility, clock).map_err(io::Error::other)
    }

    pub fn restore(&mut self, selected: FamilyCut, keep: Option<KeptCopy>) -> io::Result<Option<TimedCut>> {
        let db = self.members.get_mut(&selected.database).ok_or_else(|| invalid("missing restore member"))?;
        let restored = self.families.restore(db, selected, keep).map_err(io::Error::other)?;
        if let Some(copy) = restored.copy { self.members.insert(copy.cut().basis.database_id(), copy); }
        Ok(restored.marker)
    }

    pub fn reclaim(&mut self, id: Id, through: Version) -> io::Result<rtdb_history::history_pin::RaisedFloor<TimedCut>> {
        let db = self.members.get_mut(&id).ok_or_else(|| invalid("missing collection member"))?;
        self.families.check_member(db).map_err(io::Error::other)?;
        let raised = db.reclaim(through).map_err(io::Error::other)?;
        self.families.trim_member(db).map_err(io::Error::other)?;
        Ok(raised)
    }

    /// RTDB computes the desired floor and applies every member and family hold.
    pub fn reclaim_window(
        &mut self, id: Id, policy: crate::memory::RetentionPolicy,
    ) -> io::Result<rtdb_history::history_pin::RaisedFloor<TimedCut>> {
        let target = self.member(id).ok_or_else(|| invalid("missing collection member"))?.retention_target(policy);
        self.reclaim(id, target)
    }

    pub fn progress(&mut self, id: Id) -> io::Result<Progress> {
        self.families.progress(id, &mut self.members).map_err(io::Error::other)
    }

    /// Install a new independent root. Its token key need not be the directory key.
    pub fn create_root(&mut self, id: Id, token_key: [u8; 32]) -> io::Result<()> {
        let root = MemoryDatabase::create(id, token_key);
        self.families.register_root(&root, None).map_err(io::Error::other)?;
        self.members.insert(id, root);
        Ok(())
    }

    /// Install and attach a kept copy in one standalone transaction.
    pub fn fork(&mut self, parent: Id, at: u64, child: KeptCopy, share: ForkShare<'_>) -> io::Result<()> {
        let source = self.members.get(&parent).ok_or_else(|| invalid("missing fork parent"))?;
        let id = child.id;
        let copy = self.families.fork(source, at, child, share).map_err(io::Error::other)?;
        let lower = LocalClock::Logical.witness(copy.family_cut().time).ok_or_else(|| invalid("missing birth stamp"))?;
        self.families.attach_fork_at(&copy, lower).map_err(io::Error::other)?;
        self.members.insert(id, copy);
        Ok(())
    }

    /// Prepare without publishing a route. The child identity is never
    /// reusable, even if the caller disappears before attachment.
    pub fn prepare_fork(
        &mut self, parent: Id, at: u64, child: KeptCopy, share: ForkShare<'_>, lower: WitnessedLower,
    ) -> io::Result<()> {
        let source = self.members.get(&parent).ok_or_else(|| invalid("missing fork parent"))?;
        let id = child.id;
        let preparation = Preparation { key: None, began_millis: lower.as_micros().div_euclid(1_000) };
        let order = ForkOrder { child, feed_key: None, preparation };
        let copy = self.families.fork_at_time(source, at, order, share, lower.as_timestamp())
            .map_err(io::Error::other)?;
        self.members.insert(id, copy);
        Ok(())
    }

    pub fn attach(&mut self, child: Id, lower: WitnessedLower) -> io::Result<()> {
        let copy = self.members.get(&child).ok_or_else(|| invalid("missing fork child"))?;
        self.families.attach_fork_at(copy, lower).map_err(io::Error::other)
    }

    /// Record the successor and the timed hold in the parent's native seal.
    pub fn seal_successor(
        &mut self, closing: FamilyCut, successor: Id, retention: TerminalRetention,
    ) -> Result<TimedCut, SealError> {
        let parent = self.members.get(&closing.database)
            .ok_or_else(|| rtdb_value::error::Anomaly::gone("Missing seal parent"))?;
        let candidate = self.members.get(&successor).map(MemoryDatabase::standalone_writer);
        self.families.seal_successor(parent.standalone_writer(), closing, candidate, retention)
    }

    /// Obtain the commitment over the exact filter materialized at birth.
    pub fn filter_digest(&self, child: Id) -> Option<Digest> { self.families.filter_digest(child) }

    pub fn seal_split(
        &mut self, closing: FamilyCut, source: Option<FamilyCut>, children: &[SplitTarget], retention: TerminalRetention,
    ) -> Result<TimedCut, SealError> {
        let parent = self.members.get(&closing.database)
            .ok_or_else(|| rtdb_value::error::Anomaly::gone("Missing split parent"))?;
        self.families.seal_split(parent.standalone_writer(), closing, source, children, retention)
    }

    pub fn next_reservation(&self) -> Option<Timestamp> { self.families.next_reservation() }

    /// A keyed embedding replays through its Families owner. This standalone
    /// API uses the immutable child identity as the reservation identity.
    pub fn fork_closure(&self, id: Id) -> Option<ForkClosure> {
        self.families.fork_closure(id, None)
    }

    pub fn discard_fork(&mut self, id: Id) -> io::Result<Discard> {
        if let Some(closed) = self.fork_closure(id) { return Ok(Discard::Closed(closed)); }
        let route = self.families.route(id);
        let child = self.members.get_mut(&id);
        let found = family_w32_step::discarding(
            child.is_some(), route == Some(MemberRoute::Reserved), route == Some(MemberRoute::Attached),
        );
        let reservation = match (found, child) {
            (Discarding::Attached, _) => return Ok(Discard::AttachSelected),
            (Discarding::Born, Some(child)) => ForkReservation::Born(child),
            (Discarding::Born | Discarding::Unborn, _) => ForkReservation::Unborn,
        };
        let result = self.families.discard_fork(id, None, reservation).map_err(io::Error::other)?;
        if family_w32_step::drops_copy(born(&result)) { self.members.remove(&id); }
        Ok(result)
    }

    /// Drive this from a timer or an explicit advance of simulated time.
    /// The transaction publishes removal and releases the parent pin together.
    pub fn expire_reservations(&mut self, lower: WitnessedLower, limit: usize) -> io::Result<Vec<Id>> {
        let mut retired = Vec::new();
        while family_w29_step::expiry_has_room(retired.len(), limit) {
            let Some((id, pending, _)) = self.families.due_reservation(LocalClock::External(lower), |_, _| None)
                else { break };
            let claim = pending
                .key
                .map(|key| {
                    let source = self.families.fork_source(id).ok_or_else(|| invalid("missing fork source"))?;
                    Ok::<_, io::Error>(rtdb_frame_evidence::fence_evidence::ForkClaim {
                        key,
                        feed_key: self.families.feed_key(id),
                        source: rtdb_frame_evidence::fence_evidence::ForkSource {
                            parent: source.database,
                            filtered: self.families.filter_digest(id).is_some(),
                            cut: rtdb_value::coord::TerminalCut {
                                position: source.position,
                                time_micros: source.time.map(|t| t.0),
                            },
                        },
                    })
                })
                .transpose()?;
            let child = self.members.get_mut(&id).ok_or_else(|| invalid("missing reserved child"))?;
            let result = self.families.expire_fork(id, claim, ForkReservation::Born(child), lower).map_err(io::Error::other)?;
            require!(family_w32_step::drops_copy(born(&result)), "reservation changed during maintenance");
            self.members.remove(&id);
            retired.push(id);
        }
        Ok(retired)
    }

    pub fn retire(&mut self, id: Id) -> io::Result<()> {
        let db = self.members.get_mut(&id).ok_or_else(|| invalid("missing retiring member"))?;
        self.families.drop_member(db).map_err(io::Error::other)?;
        self.members.remove(&id);
        Ok(())
    }

    fn detached(&self) -> io::Result<Self> {
        require!(self.members.iter().all(identified), "misidentified family member");
        let (families, members) = self.families.fork_members(self.members.values()).map_err(io::Error::other)?;
        Ok(Self {
            families, members,
            metadata: self.metadata.clone(),
            timeline: self.timeline.clone(),
            identity: Arc::new(()),
        })
    }
}

/// Whether the fork of a closed reservation had a copy. An open one says nothing.
fn born(result: &Discard) -> Option<bool> {
    match result {
        Discard::Closed(closed) => Some(closed.birth.is_some()),
        Discard::AttachSelected | Discard::Occupied | Discard::Spent => None,
    }
}

/// Whether a member stands under the identity of its database.
fn identified((id, db): (&Id, &MemoryDatabase)) -> bool {
    family_step::is_identified(u128::from_be_bytes(*id), u128::from_be_bytes(db.cut().basis.database_id()))
}

impl<A: FamilyWriters> FamilySet<A> {
    /// The lineage of a database that has pending work, with the member that takes the work on.
    fn pending_root(&self, database: &MemoryDatabase) -> io::Result<Option<(Id, Id)>> {
        self.check_member(database).map_err(io::Error::other)?;
        if !database.has_pending_progress() { return Ok(None); }
        let id = database.cut().basis.database_id();
        let root = self.root(id).ok_or_else(|| invalid("unregistered family member"))?;
        Ok(Some((root, id)))
    }

    /// Retry pending mask settlement and retained key work once per affected
    /// lineage, including lineages whose issuer has retired. The caller must
    /// publish the updated projections before admitting traffic.
    pub fn recover_pending<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, members: &mut BTreeMap<K, T>,
    ) -> io::Result<bool> {
        let mut pending = BTreeMap::new();
        for member in members.values() {
            if let Some((root, id)) = self.pending_root(member.view())? { pending.entry(root).or_insert(id); }
        }
        for &id in pending.values() { self.progress(id, members).map_err(io::Error::other)?; }
        Ok(family_step::owes_turn(pending.len()))
    }
}

/// For hosts that already own an exclusive transaction lock and their own
/// projections. Keep this value under that lock. Never expose a candidate
/// before publish returns. After an error discard that candidate and reopen.
pub struct FamilyJournal<A: FamilyWriters> {
    writers: std::marker::PhantomData<A>,
    journal: journal::Journal,
    generation: Arc<()>,
    roster: Published,
    stopped: bool,
}

struct Member {
    opening: std::sync::Weak<()>,
    route: MemberRoute,
    admission: Option<crate::memory::family::ForkAdmission>,
    key: [u8; 32],
    origin: Birth,
    root: Id,
    birth: u64,
    cut: TimedCut,
    erases: crate::memory::JournalErases,
}

/// This cursor follows the *installed* roster. A token key, birth and root
/// cannot change in place. A missing member must have a retirement record.
struct Published {
    epoch: u64,
    live: BTreeMap<Id, Member>,
    retired: BTreeMap<Id, Retirement>,
}

impl Published {
    fn live_member(&self, id: &Id, opening: &std::sync::Weak<()>) -> Option<&Member> {
        let member = self.live.get(id)?;
        let alive = member.opening.ptr_eq(opening).then(|| opening.upgrade().is_some());
        family_w42_step::member_at(member, alive)
    }

    fn capture<A: FamilyWriters>(families: &FamilySet<A>, members: &[&MemoryDatabase]) -> io::Result<Self> {
        let mut live = BTreeMap::new();
        for db in members {
            let (id, key) = db.family_opening();
            let origin = families.live_birth(id).ok_or_else(|| invalid("missing family origin"))?;
            let root = families.root(id).ok_or_else(|| invalid("missing family root"))?;
            let route = families.route(id).ok_or_else(|| invalid("missing family route"))?;
            let birth = families.birth(id).ok_or_else(|| invalid("missing family birth"))?;
            let cut = db.cut();
            require!(family_step::member_head(
                cut.basis.database_id() == id, families.head_at(id, families.epoch()), cut.basis.position(),
            ), "family publication head mismatch");
            let erases = db.journal_erases();
            families.check_member(db).map_err(io::Error::other)?;
            let opening = db.publication.membership();
            let admission = families.fork_admission(id);
            require!(live.insert(id, Member { opening, route, admission, key, origin, root, birth, cut, erases }).is_none(), "repeated family member");
        }
        require!(family_step::roster_is_whole(members.len(), live.len(), families.len()), "incomplete family publication");
        Ok(Self { epoch: families.epoch(), live, retired: families.retirements().clone() })
    }

    /// A retirement discards keys. A newly observed erase discards the old
    /// contents even while retention still prevents final settlement.
    fn follows(&self, before: &Self) -> io::Result<bool> {
        require!(family_w29_step::intake_advances(before.epoch, self.epoch), "family intake went backwards");
        let mut replace = self.retires_payload(before)?;
        for (id, prior) in &before.live {
            match self.live.get(id) {
                Some(next) => replace |= next.succeeds(prior)?,
                None => self.require_retirement(id, prior)?,
            }
        }
        for (id, next) in &self.live { replace |= self.admits_member(before, id, next)?; }
        Ok(replace)
    }

    /// Whether a member with a payload retired since `before`. No earlier retirement may be missing.
    fn retires_payload(&self, before: &Self) -> io::Result<bool> {
        require!(before.retired.iter().all(|(id, root)| self.retired.get(id) == Some(root)),
            "family publication lost a retirement");
        // An unborn reservation has no payload or member key to retire.
        Ok(self.retired.iter().any(|(id, entry)| {
            family_w29_step::retirement_replaces(entry.root().is_some(), before.retired.contains_key(id))
        }))
    }

    /// A live member goes only by a retirement of its own birth and fork key.
    fn require_retirement(&self, id: &Id, prior: &Member) -> io::Result<()> {
        let entry = self.retired.get(id).ok_or_else(|| invalid("family publication omitted a live member"))?;
        require!(family_w29_step::retirement_matches(
            entry.root() == Some(prior.root), entry.birth() == Some(prior.origin),
            entry.retry_key() == prior.admission.and_then(|a| a.preparation.key),
        ), "family retirement changed its birth or fork key");
        Ok(())
    }

    /// Whether a live member is new since `before` and already waits for an erase.
    fn admits_member(&self, before: &Self, id: &Id, next: &Member) -> io::Result<bool> {
        require!(!self.retired.contains_key(id), "retired family identity reopened");
        if before.live.contains_key(id) { return Ok(false); }
        require!(family_w29_step::birth_is_new(next.birth, before.epoch), "family birth precedes prior publication");
        Ok(next.erases.outstanding.is_some())
    }
}

impl Member {
    /// An inherited purge can discard payloads or keys while a sibling still holds up the issuer's receipt.
    fn succeeds(&self, prior: &Self) -> io::Result<bool> {
        require!(family_step::member_identity(
            self.key == prior.key && self.origin == prior.origin,
            self.birth, prior.birth, self.root == prior.root,
        ), "family member changed identity");
        require!(family_w29_step::route_follows(
            self.route == prior.route, prior.route == MemberRoute::Reserved, self.route == MemberRoute::Attached,
        ), "family member changed its publication");
        let admissions = prior.admission.zip(self.admission).map(|(old, new)| {
            (old.preparation == new.preparation, old.attached_at.is_none(), old.attached_at == new.attached_at)
        });
        require!(family_w29_step::admission_follows(prior.admission.is_some(), self.admission.is_some(), admissions),
            "family publication rewrote a fork admission");
        require!(family_step::member_motion(
            prior.cut.basis.position(), self.cut.basis.position(), self.cut == prior.cut,
        ), "family member rewound its head");
        Ok(self.erases.discarded_since(&prior.erases) || family_w29_step::erase_is_newer(
            prior.erases.outstanding.map(|at| at.0), self.erases.outstanding.map(|at| at.0),
        ))
    }
}

fn named<'a>(members: impl IntoIterator<Item = (Id, &'a MemoryDatabase)>) -> io::Result<Vec<&'a MemoryDatabase>> {
    members.into_iter().map(|(id, db)| {
        require!(identified((&id, db)), "wrong family slot");
        Ok(db)
    }).collect()
}

fn wrapping_key(scope: Id, storage_key: &[u8; 32]) -> io::Result<[u8; 32]> {
    require!(family_step::names_scope(u128::from_be_bytes(scope)), "a family directory requires a nonzero scope");
    let key = hkdf_sha256::<32>(&scope, storage_key, &[DOMAIN]).map_err(|_| invalid("invalid family opening key"))?;
    Ok(*key)
}

fn uncertain() -> io::Error { io::Error::other("reopen the family directory after an uncertain turn") }

/// A held family turn. Stationary removal receipts use another physical
/// ordinal, but never change this logical sequence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FamilyCommit {
    pub sequence: u64,
    pub append: Expectation,
}

/// The unfinished work on a selected generation. Only a checkpoint held
/// by the keeper establishes physical retirement.
#[derive(Debug)]
pub enum FamilyMaintenance {
    Checkpoint(CommitError),
    Receipt(CommitError),
    ReceiptCheckpoint { receipt: Expectation, error: CommitError },
    Delivery(io::Error),
}

impl From<io::Error> for FamilyMaintenance {
    fn from(error: io::Error) -> Self { Self::Receipt(CommitError::Refused(error)) }
}

/// A failed append and a held append followed by failed maintenance
/// require different recovery. Never resubmit the latter as a new turn.
#[derive(Debug)]
pub enum FamilyError {
    /// An opening or local operation failed. This settles no earlier write.
    Local(io::Error),
    Capacity,
    Append { sequence: u64, replacement: bool, error: CommitError },
    /// A repair or explicit checkpoint has no new logical append.
    Maintenance { sequence: u64, append: Option<Expectation>, failure: FamilyMaintenance },
}

impl FamilyCommit {
    fn interrupted(self, failure: FamilyMaintenance) -> FamilyError {
        FamilyError::Maintenance { sequence: self.sequence, append: Some(self.append), failure }
    }

    /// The host lost its delivery guard after this turn was held.
    pub fn withheld(self, error: io::Error) -> FamilyError {
        self.interrupted(FamilyMaintenance::Delivery(error))
    }
}

impl FamilyError {
    fn maintenance(sequence: u64, failure: FamilyMaintenance) -> Self {
        Self::Maintenance { sequence, append: None, failure }
    }

    /// The exact unresolved write, including a replacement or a receipt.
    pub fn uncertain(&self) -> Option<Expectation> {
        let error = match self {
            Self::Local(_) | Self::Capacity => return None,
            Self::Append { error, .. } => error,
            Self::Maintenance { failure, .. } => match failure {
                FamilyMaintenance::Checkpoint(error) | FamilyMaintenance::Receipt(error)
                | FamilyMaintenance::ReceiptCheckpoint { error, .. } => error,
                FamilyMaintenance::Delivery(_) => return None,
            },
        };
        match error {
            CommitError::Unknown(expected, _) => Some(*expected),
            CommitError::Refused(_) => None,
        }
    }
}

impl From<io::Error> for FamilyError {
    fn from(error: io::Error) -> Self { Self::Local(error) }
}

impl From<FamilyError> for io::Error {
    fn from(error: FamilyError) -> Self { Self::other(error) }
}

impl std::fmt::Display for FamilyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local(error) => write!(f, "local family operation failed: {error}"),
            Self::Capacity => write!(f, "family image exceeds {} bytes before publication", journal::IMAGE_LIMIT),
            Self::Append { sequence, error, .. } => write!(f, "family append at {sequence}: {error}"),
            Self::Maintenance { sequence, failure, .. } => {
                write!(f, "family generation {sequence} selected, ")?;
                match failure {
                    FamilyMaintenance::Checkpoint(error) => write!(f, "checkpoint failed: {error}"),
                    FamilyMaintenance::Receipt(error) => write!(f, "removal receipt failed: {error}"),
                    FamilyMaintenance::ReceiptCheckpoint { error, .. } => write!(f, "receipt checkpoint failed: {error}"),
                    FamilyMaintenance::Delivery(error) => write!(f, "delivery failed: {error}"),
                }
            }
        }
    }
}

impl std::error::Error for FamilyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Capacity => None,
            Self::Local(error) => Some(error),
            Self::Append { error, .. } => Some(error),
            Self::Maintenance { failure, .. } => match failure {
                FamilyMaintenance::Checkpoint(error) | FamilyMaintenance::Receipt(error)
                | FamilyMaintenance::ReceiptCheckpoint { error, .. } => Some(error),
                FamilyMaintenance::Delivery(error) => Some(error),
            },
        }
    }
}

fn admission_error(error: io::Error) -> FamilyError {
    if error.kind() == io::ErrorKind::FileTooLarge { FamilyError::Capacity } else { error.into() }
}

pub type FamilyDirectory = FamilyJournal<Standalone>;
pub type ManagedFamilyDirectory = FamilyJournal<Registered>;

impl<A: FamilyWriters> FamilyJournal<A> {
    /// A generation is minted only after the keeper decision and any
    /// replacement receipt are durable. Every detached copy retains its
    /// own predecessor. A reopen issues a fresh identity even at the
    /// same sequence, so a candidate cannot survive a writer handoff.
    fn admit_generation(&mut self, families: &FamilySet<A>, members: &[&MemoryDatabase]) {
        self.generation = Arc::new(());
        families.publication.install(&self.generation);
        for db in members { db.publication.install(&self.generation); }
    }

    /// Create a new durable directory. Supply the same externally retained
    /// namespace and secret on open, independently of any member or founder.
    pub fn create<'a>(
        path: impl JournalDirectory, scope: Id, storage_key: &[u8; 32],
        families: &FamilySet<A>, members: impl IntoIterator<Item = (Id, &'a MemoryDatabase)>, metadata: &FamilyMetadata,
        now: impl FnOnce() -> Timestamp,
    ) -> Result<Self, FamilyError> {
        let key = wrapping_key(scope, storage_key)?;
        let members = named(members)?;
        let roster = Published::capture(families, &members)?;
        require!(family_w32_step::is_unbound(
            families.publication.matches(None), metadata.predecessor.matches(None),
            members.iter().all(|db| db.publication.matches(None)),
        ), "family is already bound to a directory");
        let image = Image::capture(families, &members, metadata, None)?;
        let sequence = family_step::next_sequence(family_step::first_sequence()).ok_or_else(|| invalid("missing initial sequence"))?;
        let journal = journal::Journal::create(path, scope, key, sequence, image)?;
        let mut owner = Self { writers: std::marker::PhantomData, journal, roster, generation: Arc::new(()), stopped: family_step::stops_at(Moment::Staged) };
        for db in &members { db.journal_baseline(Default::default()); }
        owner.date_removals(families, &members, metadata, now)
            .map_err(|error| FamilyError::maintenance(sequence, error))?;
        owner.admit_generation(families, &members);
        owner.stopped = family_step::stops_at(Moment::Opened);
        let _delivery = owner.delivery_guard(None)?;
        Ok(owner)
    }

    /// Restore the selected keeper root and its entire committed suffix.
    pub fn open(
        path: impl JournalDirectory, scope: Id, storage_key: &[u8; 32], now: impl FnOnce() -> Timestamp,
    ) -> Result<(Self, FamilyState<A>), FamilyError> {
        Self::recover(path, scope, storage_key, now, |_| Ok(()))
    }

    /// Report exact physical evidence after validated replay and before
    /// any recovery checkpoint can retire it. The report survives even if
    /// later repair fails. It conveys no authority to release a lost answer.
    pub fn open_and_settle(
        path: impl JournalDirectory, scope: Id, storage_key: &[u8; 32], now: impl FnOnce() -> Timestamp,
        expected: Expectation, report: impl FnOnce(Settlement),
    ) -> Result<(Self, FamilyState<A>), FamilyError> {
        Self::recover(path, scope, storage_key, now, |journal| journal.settle(expected).map(report))
    }

    fn recover(
        path: impl JournalDirectory, scope: Id, storage_key: &[u8; 32], now: impl FnOnce() -> Timestamp,
        before_repair: impl FnOnce(&journal::Journal) -> io::Result<()>,
    ) -> Result<(Self, FamilyState<A>), FamilyError> {
        let key = wrapping_key(scope, storage_key)?;
        let journal = journal::Journal::open(path, scope, key, before_repair)?;
        let state = journal.image().restore::<A>()?;
        let live: Vec<_> = state.members.values().collect();
        let roster = Published::capture(&state.families, &live)?;
        let mut owner = Self { writers: std::marker::PhantomData, journal, roster, generation: Arc::new(()), stopped: family_step::stops_at(Moment::Staged) };
        owner.date_removals(&state.families, &live, &state.projection(), now)
            .map_err(|error| FamilyError::maintenance(owner.sequence(), error))?;
        owner.admit_generation(&state.families, &live);
        owner.stopped = family_step::stops_at(Moment::Opened);
        // Replay and receipt repair may have yielded the directory.
        let _delivery = owner.delivery_guard(None)?;
        Ok((owner, state))
    }

    pub fn scope(&self) -> Id { self.journal.scope() }
    pub fn sequence(&self) -> u64 { self.journal.sequence() }

    pub fn settle(&self, expected: crate::durable::Expectation) -> io::Result<crate::durable::Settlement> {
        if !family_step::may_go_on(self.stopped) { return Err(uncertain()); }
        self.journal.settle(expected)
    }
    /// Includes a takeover by another process, even at this same sequence.
    pub fn stopped(&self) -> bool { self.answer_guard().is_err() }
    pub fn stop(&mut self) { self.stopped = family_step::stops_at(Moment::Ended); }

    /// Hold until the host has copied the answer out of its live directory.
    /// Release before publication, checkpoint or another open. After a
    /// mutation, reacquire before returning data to the caller.
    pub fn answer_guard(&self) -> io::Result<rtdb_effects::journal::AnswerGuard> {
        if family_step::may_go_on(self.stopped) { self.journal.answer_guard() } else { Err(uncertain()) }
    }

    fn delivery_guard(&mut self, commit: Option<FamilyCommit>) -> Result<rtdb_effects::journal::AnswerGuard, FamilyError> {
        self.answer_guard().map_err(|error| {
            self.stop();
            let held = commit.map(|commit| (commit.sequence, commit.append));
            let (sequence, append) = family_w42_step::delivery_record(self.sequence(), held);
            FamilyError::Maintenance { sequence, append, failure: FamilyMaintenance::Delivery(error) }
        })
    }

    /// A member identity survives checkpoint replacement and collection.
    /// A different directory, lineage or later birth cannot advance this member.
    pub fn observe_member<R>(
        &self, db: &MemoryDatabase, read: impl FnOnce(&dyn crate::durable::transitions::Source) -> R,
    ) -> io::Result<R> {
        let _guard = self.answer_guard()?;
        let (id, key) = db.family_opening();
        let opening = db.publication.membership();
        let member = self.roster.live_member(&id, &opening)
            .ok_or_else(|| invalid("unpublished source"))?;
        require!(family_step::published_issuer(db.publication.matches(Some(&self.generation)),
            Some((member.key == key, member.cut == db.cut()))), "stale member generation");
        let incarnation = hkdf_sha256::<16>(&self.scope(), &self.journal.incarnation(), &[
            b"rtdb/family/member/v1", &member.root, &id, &member.birth.to_be_bytes(),
        ]).map_err(|_| invalid("invalid member identity"))?;
        Ok(crate::durable::transitions::with_installation(db, *incarnation, read))
    }

    /// Inquire under the same installation lock used for publication.
    /// Memory settlement alone never proves replacement of the prior image.
    pub fn erase_status(
        &self, db: &MemoryDatabase, erase: &[u8; 16],
    ) -> Result<ErasureState, rtdb_value::error::Anomaly> {
        use rtdb_value::error::{Anomaly, Kind, UnavailableKind};
        let _answer = self.answer_guard().map_err(|_| {
            Anomaly::from_code(Kind::Unavailable(UnavailableKind::LogUnavailable).code(),
                "Reopen the family directory after an uncertain turn")
        })?;
        let (id, key) = db.family_opening();
        let opening = db.publication.membership();
        let entry = self.roster.live_member(&id, &opening)
            .map(|member| (member.key == key, member.cut == db.cut()));
        if !family_step::published_issuer(db.publication.matches(Some(&self.generation)), entry) {
            return Err(Anomaly::from_code(Kind::Unavailable(UnavailableKind::LogUnavailable).code(),
                "Erasure inquiry does not name the published member"));
        }
        db.durable_erase_status(erase)
    }

    /// Compact only the last committed generation. This does not grant
    /// authority to a candidate or advance the transaction sequence.
    pub fn checkpoint(&mut self) -> Result<(), FamilyError> {
        drop(self.answer_guard()?);
        self.stopped = family_step::stops_at(Moment::Staged);
        self.journal.compact().map_err(|error| FamilyError::maintenance(self.sequence(), FamilyMaintenance::Checkpoint(error)))?;
        self.stopped = family_step::stops_at(Moment::Landed);
        let _delivery = self.delivery_guard(None)?;
        Ok(())
    }

    /// Commit all member effects and host metadata as one journal turn.
    /// The caller names the slots from its authoritative installation map.
    pub fn publish<'a>(
        &mut self, families: &FamilySet<A>, members: impl IntoIterator<Item = (Id, &'a MemoryDatabase)>, metadata: &FamilyMetadata,
        now: impl FnOnce() -> Timestamp,
    ) -> Result<FamilyCommit, FamilyError> {
        let sequence = match family_step::begin_family(&mut self.stopped, self.journal.sequence()) {
            FamilyTurn::Stopped => return Err(uncertain().into()),
            FamilyTurn::Exhausted => return Err(invalid("family sequence exhausted").into()),
            FamilyTurn::Write(sequence) => sequence,
        };
        let members = named(members)?;
        require!(families.publication.matches(Some(&self.generation)), "stale family predecessor");
        require!(metadata.predecessor.matches(Some(&self.generation)), "stale family projection");
        for db in &members {
            let prior = self.roster.live.get(&db.cut().basis.database_id()).map(|_| &self.generation);
            require!(db.publication.matches(prior), "stale family member");
        }
        let roster = Published::capture(families, &members)?;
        let replace = family_w32_step::writes_base(
            roster.follows(&self.roster)?, members.iter().any(|db| !db.ready_for_publication().is_empty()),
        );
        let image = Image::capture(families, &members, metadata, Some(self.journal.image())).map_err(admission_error)?;
        let commit = self.journal.publish(sequence, image, replace)?;
        for db in &members { db.journal_baseline(Default::default()); }
        self.roster = roster;
        self.date_removals(families, &members, metadata, now).map_err(|failure| commit.interrupted(failure))?;
        self.admit_generation(families, &members);
        self.stopped = family_step::stops_at(Moment::Landed);
        let _delivery = self.delivery_guard(Some(commit))?;
        Ok(commit)
    }

    /// The keeper has retired the prior root and covered objects.
    /// A crash before committing this same-generation receipt leaves an
    /// undated base, which the opener repairs only after its own barrier.
    fn date_removals(
        &mut self, families: &FamilySet<A>, members: &[&MemoryDatabase], metadata: &FamilyMetadata, now: impl FnOnce() -> Timestamp,
    ) -> Result<(), FamilyMaintenance> {
        let retired: Vec<_> = members.iter().filter_map(|db| {
            let positions = db.ready_for_publication();
            (!positions.is_empty()).then_some((*db, positions))
        }).collect();
        if retired.is_empty() { return Ok(()); }
        require!(self.journal.undated_base(), "family removal lacks a replacement barrier");
        let observed = now();
        for (db, positions) in retired {
            db.record_publication(&positions, observed).map_err(io::Error::other)?;
        }
        let dated = Image::capture(families, members, metadata, Some(self.journal.image()))?;
        let roster = Published::capture(families, members)?;
        self.journal.date(dated)?;
        self.roster = roster;
        Ok(())
    }
}

/// Standalone transactions over linked RTDB databases. A transaction mutates
/// a detached candidate. Returning Err discards it without touching disk.
pub struct LocalFamily {
    owner: FamilyDirectory,
    state: FamilyState,
}

// Do not open a hosted directory as a standalone transaction and thereby
// bypass the host's projection, policy and receipt updates.
fn standalone_key(scope: Id, key: &[u8; 32]) -> io::Result<[u8; 32]> {
    hkdf_sha256::<32>(&scope, key, &[DOMAIN, b"/standalone"]).map(|derived| *derived)
        .map_err(|_| invalid("invalid standalone directory key"))
}

impl LocalFamily {
    pub fn create(path: impl JournalDirectory, scope: Id, storage_key: &[u8; 32], now: impl FnOnce() -> Timestamp) -> Result<Self, FamilyError> {
        let state = FamilyState::default();
        let owner = FamilyDirectory::create(path, scope, &standalone_key(scope, storage_key)?,
            &state.families, state.members.iter().map(|(&id, db)| (id, db)), &state.projection(), now)?;
        Ok(Self { owner, state })
    }

    pub fn open(path: impl JournalDirectory, scope: Id, storage_key: &[u8; 32], mut now: impl FnMut() -> Timestamp) -> Result<Self, FamilyError> {
        let (owner, state) = FamilyDirectory::open(path, scope, &standalone_key(scope, storage_key)?, &mut now)?;
        Self::finish_open(owner, state, now)
    }

    /// Settle the precise interrupted operation before automatic replacement
    /// or reservation repair. The callback receives physical evidence only.
    pub fn open_and_settle(
        path: impl JournalDirectory, scope: Id, storage_key: &[u8; 32], mut now: impl FnMut() -> Timestamp,
        expected: Expectation, report: impl FnOnce(Settlement),
    ) -> Result<Self, FamilyError> {
        let (owner, state) = FamilyDirectory::open_and_settle(
            path, scope, &standalone_key(scope, storage_key)?, &mut now, expected, report,
        )?;
        Self::finish_open(owner, state, now)
    }

    fn finish_open(mut owner: FamilyDirectory, mut state: FamilyState, now: impl FnOnce() -> Timestamp) -> Result<Self, FamilyError> {
        let commit = if state.families.recover_pending(&mut state.members)? {
            Some(owner.publish(&state.families, state.members.iter().map(|(&id, db)| (id, db)), &state.projection(), now)?)
        } else { None };
        let _delivery = owner.delivery_guard(commit)?;
        Ok(Self { owner, state })
    }

    pub fn sequence(&self) -> u64 { self.owner.sequence() }

    /// No transaction, copy or journal write for a stationary timer.
    pub fn next_reservation(&self) -> io::Result<Option<Timestamp>> {
        let _answer = self.owner.answer_guard()?;
        Ok(self.state.next_reservation())
    }

    pub fn expire_reservations(
        &mut self, now: impl FnOnce() -> Timestamp, lower: WitnessedLower, limit: usize,
    ) -> Result<Vec<Id>, FamilyError> {
        {
            let _answer = self.owner.answer_guard()?;
            if limit == 0 || !self.state.next_reservation().is_some_and(|at| rtdb_domain::lapse::lapsed(at, Some(lower))) {
                return Ok(Vec::new());
            }
        }
        self.transaction(now, |state| state.expire_reservations(lower, limit))
    }

    pub fn settle(&self, expected: crate::durable::Expectation) -> io::Result<crate::durable::Settlement> {
        self.owner.settle(expected)
    }

    /// Bound subsequent recovery without publishing a logical transaction.
    pub fn checkpoint(&mut self) -> Result<(), FamilyError> { self.owner.checkpoint() }

    /// Read the committed evidence without publishing a new generation.
    pub fn erase_status(&self, id: Id, erase: &[u8; 16]) -> io::Result<ErasureState> {
        let _answer = self.owner.answer_guard()?;
        self.state.erase_status(id, erase)
    }

    /// The callback holds the shared installation lock. Do not reopen or
    /// mutate this installation from inside the callback.
    pub fn observe_source<R>(
        &self, id: Id, read: impl FnOnce(&dyn crate::durable::transitions::Source) -> R,
    ) -> io::Result<R> {
        let member = self.state.member(id).ok_or(io::ErrorKind::NotFound)?;
        self.owner.observe_member(member, read)
    }

    /// Inspect a linked snapshot without opening a publication turn. Reads can
    /// retain answer handles internally even through a shared reference, so
    /// this observer cannot alter the installed image. To retain a handle
    /// for a subsequent write, request it inside a transaction instead.
    pub fn observe<R>(&self, read: impl FnOnce(&FamilyState) -> R) -> io::Result<R> {
        let _answer = self.owner.answer_guard()?;
        Ok(read(&self.state.detached()?))
    }

    /// The shared lock covers the copy. The delivered snapshot belongs
    /// to the caller and survives later erasures or takeover independently.
    pub fn snapshot(&self) -> io::Result<FamilyState> {
        let _answer = self.owner.answer_guard()?;
        self.state.detached()
    }

    /// The candidate is detached. Stage replies in the return value of
    /// `apply` so a racing takeover can suppress them before delivery.
    pub fn transaction<T>(&mut self, now: impl FnOnce() -> Timestamp, apply: impl FnOnce(&mut FamilyState) -> io::Result<T>) -> Result<T, FamilyError> {
        let mut candidate = self.snapshot()?;
        let identity = Arc::clone(&candidate.identity);
        let answer = apply(&mut candidate)?;
        require!(Arc::ptr_eq(&identity, &candidate.identity), "family candidate replaced during transaction");
        let next = candidate.detached()?;
        let commit = self.owner.publish(&next.families, next.members.iter().map(|(&id, db)| (id, db)), &next.projection(), now)?;
        self.state = next;
        let _delivery = self.owner.delivery_guard(Some(commit))?;
        Ok(answer)
    }
}

#[cfg(test)]
mod tests {
    use crate::memory::family::{Families, ManagedFamilies};
    use super::*;

    #[test]
    fn reopening_rewrites_normalized_cuts_once() {
        use crate::memory::family::{ManagedFamilies, image::SnapshotEntries};
        let mut family = ManagedFamilies::default();
        let db = MemoryDatabase::create([1; 16], [2; 32]);
        family.register_root(&db, None).unwrap();
        let position = db.cut().basis.position();
        db.journal_baseline(std::iter::once(position).collect());
        let reopened = SnapshotEntries::reopened(&db).unwrap();
        assert_eq!(reopened.edits(&db).collect::<Vec<_>>(), vec![position]);
        assert!(SnapshotEntries::capture(&db).edits(&db).next().is_none());
    }

    #[test]
    fn detached_records_require_the_correct_family_predecessor() -> io::Result<()> {
        let mut family = ManagedFamilies::default();
        let db = MemoryDatabase::create([1; 16], [2; 32]);
        family.register_root(&db, None).unwrap();
        let empty = ManagedCheckpoint::default();
        let (base, first) = empty.stage(&family, [&db], vec![1])?;
        let (next, edit) = base.stage(&family, [&db], vec![2, 3])?;
        let (_, full) = empty.stage(&family, [&db], vec![2, 3])?;
        assert_eq!(empty.checkpoint_len(), 0);
        assert_eq!(base.checkpoint_len(), first.len());
        assert_eq!(next.checkpoint_len(), full.len());
        let (prior, recovered) = empty.reopen(&first)?;
        assert_eq!(recovered.metadata, vec![1]);
        let (after, recovered) = prior.reopen(&edit)?;
        assert_eq!(recovered.metadata, vec![2, 3]);
        assert_eq!(after.checkpoint_len(), full.len());
        assert!(after.reopen(&edit).is_err());
        assert!(empty.reopen(&edit).is_err());
        assert!(prior.reopen(&edit[..edit.len() - 1]).is_err());
        Ok(())
    }

    #[test]
    fn registered_members_cannot_reopen_or_rebind_as_standalone() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (root, key, token) = ([1; 16], [2; 32], [3; 32]);
        let mut families = ManagedFamilies::default();
        let mut db = MemoryDatabase::create(root, token);
        families.register_root(&db, None).unwrap();
        let bytes = families.export_full_snapshot_bytes([&db]).unwrap();
        let keys = BTreeMap::from([(root, token)]);
        assert!(Families::from_full_snapshot_bytes(&keys, &bytes).is_err());
        assert!(ManagedFamilies::from_full_snapshot_bytes(&keys, &bytes).is_ok());
        let mut owner = ManagedFamilyDirectory::create(
            rtdb_local_log::Directory::new(&path), root, &key, &families, [(root, &db)], &FamilyMetadata::default(), || Timestamp(0),
        )?;
        owner.checkpoint()?;
        drop(owner);
        assert!(FamilyDirectory::open(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(1)).is_err());
        let (owner, state) = ManagedFamilyDirectory::open(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(2))?;
        let (opened, members, _, _) = state.into_parts();
        assert!(opened.check_member(&members[&root]).is_ok());
        drop(owner);
        fs::remove_dir_all(path)?;
        drop(families);
        assert!(db.seal().is_err());
        assert!(!db.is_terminal());
        assert!(Families::default().register_root(&db, None).is_err());
        assert!(Families::default().register_root(&db.fork_snapshot(), None).is_err());
        Ok(())
    }

    #[test]
    fn successor_hold_survives_the_journal_and_checkpoint_and_ends_at_its_bound() -> io::Result<()> {
        use crate::memory::family::transition::ForkCut;

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (root, key, successor) = ([1; 16], [2; 32], [4; 16]);
        let lower = |value| WitnessedLower::from_persisted_widened(Timestamp(value));
        let copy = |n| KeptCopy { id: [n; 16], token_key: [n; 32] };
        let hold = TerminalRetention::new(Timestamp(10), std::time::Duration::from_micros(20), 20).unwrap();
        let mut db = LocalFamily::create(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(0))?;
        db.transaction(|| Timestamp(10), |state| {
            state.create_root(root, [3; 32])?;
            state.fork(root, 0, copy(4), ForkShare::Continue)?;
            let closing = state.member(root).unwrap().family_cut();
            state.seal_successor(closing, successor, hold).unwrap();
            Ok(())
        })?;
        drop(db);
        let mut db = LocalFamily::open(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(29))?;
        db.transaction(|| Timestamp(29), |state| {
            let parent = state.member(root).unwrap();
            let seal = parent.terminal().unwrap();
            assert!(matches!(&seal.route, crate::memory::family::transition::TerminalRoute::Successor { child, .. } if *child == successor));
            assert_eq!(seal.retention(), Some(hold));
            assert!(parent.observe_terminal(Timestamp(29)).unwrap().forkable());
            assert!(parent.feed_span(Version(0), None, &rtdb_domain::scope::ScopeFilter::Unrestricted).is_err());
            assert_eq!(parent.fork_cut(0, Timestamp(29)), ForkCut::Open);
            assert!(state.fork(root, 0, copy(5), ForkShare::Branch(None)).is_err());
            state.prepare_fork(root, 0, copy(5), ForkShare::Branch(None), lower(29))?;
            state.attach([5; 16], lower(29))
        })?;
        db.checkpoint()?;
        drop(db);
        let mut db = LocalFamily::open(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(30))?;
        db.transaction(|| Timestamp(30), |state| {
            let parent = state.member(root).unwrap();
            assert_eq!(parent.fork_cut(0, Timestamp(30)), ForkCut::HoldEnded);
            let expired = parent.observe_terminal(Timestamp(29)).unwrap();
            assert!(!expired.readable());
            assert!(!expired.forkable());
            assert!(!expired.newly_expired());
            assert!(parent.feed_span(Version(0), None, &rtdb_domain::scope::ScopeFilter::Unrestricted).is_err());
            assert!(state.prepare_fork(root, 0, copy(6), ForkShare::Branch(None), lower(30)).is_err());
            assert!(state.member([5; 16]).is_some());
            assert!(state.next_reservation().is_none());
            Ok(())
        })?;
        drop(db);
        let mut db = LocalFamily::open(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(29))?;
        db.transaction(|| Timestamp(29), |state| {
            let parent = state.member(root).unwrap();
            assert_eq!(parent.fork_cut(0, Timestamp(29)), ForkCut::HoldEnded);
            assert!(!parent.observe_terminal(Timestamp(29)).unwrap().readable());
            assert!(state.prepare_fork(root, 0, copy(6), ForkShare::Branch(None), lower(29)).is_err());
            Ok(())
        })?;
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn idle_preparations_expire_in_bounded_turns_after_reopen() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (root, key) = ([1; 16], [2; 32]);
        let lower = |value| WitnessedLower::from_persisted_widened(Timestamp(value));
        let due = rtdb_domain::birth::reservation_end(1) * 1_000;
        let mut db = LocalFamily::create(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(0))?;
        db.transaction(|| Timestamp(1_000), |state| {
            state.create_root(root, [3; 32])?;
            for n in 4..=6 {
                state.prepare_fork(root, 0, KeptCopy { id: [n; 16], token_key: [n; 32] },
                    ForkShare::Branch(None), lower(1_000))?;
            }
            let closing = state.member(root).unwrap().family_cut();
            let stale = FamilyCut { position: 1, time: Some(Timestamp(1)), ..closing };
            assert!(matches!(state.seal_successor(stale, [8; 16], TerminalRetention::NONE),
                Err(SealError::HeadMoved(actual)) if actual == closing));
            assert!(matches!(state.seal_successor(closing, [8; 16], TerminalRetention::NONE),
                Err(SealError::WrongParent(None))));
            assert!(matches!(state.seal_successor(closing, [4; 16], TerminalRetention::NONE),
                Err(SealError::WrongParent(Some(source))) if source == closing));
            assert!(!state.member(root).unwrap().is_terminal());
            state.attach([5; 16], lower(due - 1))?;
            state.seal_successor(closing, [5; 16], TerminalRetention::NONE).unwrap();
            Ok(())
        })?;
        db.checkpoint()?;
        drop(db);
        let mut db = LocalFamily::open(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(due - 1))?;
        assert_eq!(db.next_reservation()?, Some(Timestamp(due)));
        let sequence = db.sequence();
        assert!(db.expire_reservations(|| Timestamp(due - 1), lower(due - 1), 2)?.is_empty());
        assert_eq!(sequence, db.sequence());
        assert!(db.transaction(|| Timestamp(due), |state| state.attach([4; 16], lower(due))).is_err());
        assert_eq!(db.expire_reservations(|| Timestamp(due), lower(due), 1)?, vec![[4; 16]]);
        drop(db);
        let mut db = LocalFamily::open(rtdb_local_log::Directory::new(&path), root, &key, || Timestamp(due))?;
        assert_eq!(db.expire_reservations(|| Timestamp(due), lower(due), 4)?, vec![[6; 16]]);
        assert_eq!(db.next_reservation()?, None);
        db.observe(|state| {
            assert!(state.member([5; 16]).is_some());
            assert!(matches!(state.member(root).unwrap().terminal().unwrap().route,
                crate::memory::family::transition::TerminalRoute::Successor { child, .. } if child == [5; 16]));
            for n in [4, 6] {
                let closed = state.fork_closure([n; 16]).unwrap();
                assert_eq!(closed.expired_at(), Some(Timestamp(due)));
                assert_eq!(closed.birth.unwrap().first_frame, 1);
                assert!(!closed.never_admitted());
                assert!(state.families.retired_member([n; 16]));
                assert!(!state.members.contains_key(&[n; 16]));
            }
        })?;
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn discarded_reservation_survives_an_empty_family_journal_and_compaction() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key, child) = ([1; 16], [2; 32], [3; 16]);
        let mut db = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(1))?;
        db.transaction(|| Timestamp(2), |state| {
            let Discard::Closed(closed) = state.discard_fork(child)? else { panic!("missing retirement") };
            assert!(closed.birth.is_none() && closed.expired_at().is_none());
            Ok(())
        })?;
        drop(db);
        for compact in [true, false] {
            let mut db = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(3))?;
            let mut state = db.snapshot()?;
            assert!(state.metadata.is_empty());
            let closed = state.fork_closure(child).unwrap();
            assert!(closed.birth.is_none() && closed.expired_at().is_none());
            assert_eq!(state.discard_fork(child)?, Discard::Closed(closed));
            assert!(state.families.retired_unborn(child));
            assert!(state.create_root(child, [4; 32]).is_err());
            if compact { db.checkpoint()?; }
        }
        fs::remove_dir_all(path)
    }

    #[test]
    fn small_turns_append_then_compact_without_advancing_the_generation() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let mut db = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(1))?;
        db.transaction(|| Timestamp(2), |state| {
            state.create_root(scope, [3; 32])?;
            state.metadata = vec![3; 1024 * 128];
            Ok(())
        })?;
        let initial = db.owner.journal.suffix_bytes();
        let mut old = db.snapshot()?;
        db.transaction(|| Timestamp(3), |state| {
            state.metadata[4096] = 9;
            state.reclaim_window(scope, crate::memory::RetentionPolicy::Keep)?;
            Ok(())
        })?;
        let after = db.owner.journal.suffix_bytes();
        assert!(after > initial && after - initial < 4096);
        let seq = db.sequence();
        assert!(db.transaction(|| Timestamp(4), |state| {
            std::mem::swap(state, &mut old);
            Ok(())
        }).is_err());
        assert_eq!(db.sequence(), seq);
        db.checkpoint()?;
        assert_eq!(db.sequence(), seq);
        assert_eq!(db.owner.journal.suffix_bytes(), 0);
        drop(db);
        let db = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(5))?;
        assert_eq!(db.sequence(), seq);
        assert_eq!(db.snapshot()?.metadata[4096], 9);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn compaction_replaces_the_root_after_sixty_four_turns() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let mut db = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(1))?;
        let initial = db.sequence();
        for turn in 1..=65u8 {
            db.transaction(|| Timestamp(2), |state| {
                state.metadata = vec![turn];
                Ok(())
            })?;
            assert_eq!(db.owner.journal.suffix_bytes() == 0, turn == 65);
        }
        drop(db);
        let db = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(3))?;
        assert_eq!(db.sequence(), initial + 65);
        assert_eq!(db.snapshot()?.metadata, vec![65]);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn settlement_precedes_retirement_and_discloses_the_held_family_turn() -> io::Result<()> {
        use rtdb_effects::journal::{Held, Position};
        for lost in [Position::Decision(2), Position::Checkpoint(2)] {
            let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
            let (scope, key) = ([1; 16], [2; 32]);
            let dir = || rtdb_local_log::Directory::new(&path);
            let mut store = LocalFamily::create(dir(), scope, &key, || Timestamp(1))?;
            store.transaction(|| Timestamp(2), |state| state.create_root(scope, [3; 32]))?;
            let next = store.sequence() + 1;
            store.owner.journal.lose_reply_at(lost);
            let failed = store.transaction(|| Timestamp(3), |state| state.retire(scope)).unwrap_err();
            let expected = failed.uncertain().unwrap();
            assert_eq!(expected.position, lost);
            match failed {
                FamilyError::Append { sequence, replacement: true, error: CommitError::Unknown(_, _) } => {
                    assert_eq!((sequence, lost), (next, Position::Decision(2)));
                }
                FamilyError::Maintenance { sequence, append: Some(held), failure: FamilyMaintenance::Checkpoint(CommitError::Unknown(_, _)) } => {
                    assert_eq!((sequence, lost), (next, Position::Checkpoint(2)));
                    assert_eq!(held.position, Position::Decision(2));
                }
                error => return Err(error.into()),
            }
            assert!(store.snapshot().is_err());
            assert!(store.settle(expected).is_err());
            drop(store);
            let mut report = None;
            let reopened = LocalFamily::open_and_settle(dir(), scope, &key, || Timestamp(4), expected, |value| report = Some(value))?;
            assert_eq!(report, Some(Settlement::Held(Held(expected))));
            assert_eq!(reopened.sequence(), next);
            assert!(reopened.snapshot()?.members.is_empty());
            if lost == Position::Decision(2) { assert_eq!(reopened.settle(expected)?, Settlement::Retired); }
            drop(reopened);
            fs::remove_dir_all(path)?;
        }
        Ok(())
    }

    #[test]
    fn wrong_generation_stops_replay_even_when_the_keeper_accepted_the_bytes() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let mut db = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(1))?;
        db.owner.journal.append_wrong_generation()?;
        drop(db);
        assert!(LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(2)).is_err());
        fs::remove_dir_all(path)
    }

    #[test]
    fn unchanged_heads_do_not_authorize_an_older_directory_member_or_projection() -> io::Result<()> {
        for stale in ["directory", "member", "projection", "previous opening"] {
            let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
            let (scope, key) = ([1; 16], [2; 32]);
            let db = MemoryDatabase::create(scope, [3; 32]);
            let mut families = Families::default();
            families.register_root(&db, None).map_err(io::Error::other)?;
            let empty = FamilyMetadata::changes(&families, vec![], BTreeMap::new());
            let mut writer = FamilyDirectory::create(rtdb_local_log::Directory::new(&path), scope, &key, &families, [(scope, &db)], &empty, || Timestamp(1))?;
            let old = families.clone();
            let detached = db.fork_snapshot();
            let old_metadata = FamilyMetadata::changes(&families, vec![], BTreeMap::new());
            let record = Arc::<[u8]>::from(&b"receipt"[..]);
            let update = FamilyMetadata::changes(&families, vec![1], [((scope, 0), Some(record.clone()))].into());
            writer.publish(&families, [(scope, &db)], &update, || Timestamp(2))?;
            let sequence = writer.sequence();
            assert_eq!(db.cut(), detached.cut());
            let projection = FamilyMetadata::changes(&families, vec![2], BTreeMap::new());
            let rejected = match stale {
                "directory" => writer.publish(&old, [(scope, &db)], &projection, || Timestamp(3)),
                "member" => writer.publish(&families, [(scope, &detached)], &projection, || Timestamp(3)),
                "projection" => writer.publish(&families, [(scope, &db)], &old_metadata, || Timestamp(3)),
                _ => {
                    drop(writer);
                    (writer, _) = FamilyDirectory::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(3))?;
                    writer.publish(&families, [(scope, &db)], &projection, || Timestamp(4))
                }
            };
            assert!(rejected.is_err(), "{stale}");
            assert!(writer.stopped());
            drop(writer);
            let (owner, state) = FamilyDirectory::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(5))?;
            assert_eq!(owner.sequence(), sequence);
            let (_, _, directory, timeline) = state.into_parts();
            assert_eq!(directory, [1]);
            assert_eq!(timeline.get(&(scope, 0)), Some(&record));
            drop(owner);
            fs::remove_dir_all(path)?;
        }
        Ok(())
    }

    #[test]
    fn swapped_slots_and_a_missing_retirement_fence_the_whole_directory() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let db = MemoryDatabase::create(scope, [3; 32]);
        let mut directory = Families::default();
        directory.register_root(&db, None).map_err(io::Error::other)?;
        let mut owner = FamilyDirectory::create(rtdb_local_log::Directory::new(&path), scope, &key, &directory, [(scope, &db)], &FamilyMetadata::default(), || Timestamp(1))?;
        let (_other, copies) = directory.fork_members([&db]).map_err(io::Error::other)?;
        let same_generation = copies.get(&scope).unwrap();
        assert_eq!(same_generation.cut(), db.cut());
        assert!(owner.erase_status(same_generation, &[0; 16]).is_err());
        assert!(owner.publish(&directory, [([8; 16], &db)], &FamilyMetadata::changes(&directory, vec![], BTreeMap::new()), || Timestamp(2)).is_err());
        assert!(owner.stopped());
        drop(owner);
        let (mut owner, _) = FamilyDirectory::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(3))?;
        assert!(owner.publish(&Families::default(), [], &FamilyMetadata::default(), || Timestamp(4)).is_err());
        assert!(owner.stopped());
        drop(owner);
        let (_, state) = FamilyDirectory::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(5))?;
        assert!(state.member(scope).is_some());
        fs::remove_dir_all(path)
    }

    #[test]
    fn takeover_excludes_live_observations_but_preserves_delivered_copies() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let mut old = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(1))?;
        old.transaction(|| Timestamp(2), |state| {
            state.metadata = b"first".to_vec();
            Ok(())
        })?;
        let copy = old.snapshot()?;
        assert_eq!(old.observe(|state| state.metadata.clone())?, b"first");
        let mut next = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(3))?;
        assert!(old.observe::<()>(|_| panic!("stale callback")).is_err());
        assert!(old.snapshot().is_err());
        next.transaction(|| Timestamp(4), |state| {
            state.metadata.clear();
            Ok(())
        })?;
        next.checkpoint()?;
        assert_eq!(copy.metadata, b"first");
        assert!(next.observe(|state| state.metadata.is_empty())?);
        fs::remove_dir_all(path)
    }

    #[test]
    fn takeover_during_a_candidate_turn_excludes_the_sleeping_writer() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let mut old = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(1))?;
        let outcome = old.transaction(|| Timestamp(2), |candidate| {
            candidate.metadata = b"stale".to_vec();
            let mut successor = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(2))?;
            successor.transaction(|| Timestamp(3), |fresh| {
                fresh.metadata = b"current".to_vec();
                Ok(())
            })?;
            successor.checkpoint()?;
            Ok(())
        });
        assert!(outcome.is_err());
        assert!(old.owner.stopped());
        let reopened = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(4))?;
        assert_eq!(reopened.sequence(), old.sequence() + 1);
        assert_eq!(reopened.snapshot()?.metadata, b"current");
        fs::remove_dir_all(path)
    }

    #[test]
    fn only_a_published_generation_can_restore_members_and_retry_metadata() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (scope, key) = ([1; 16], [2; 32]);
        let (root, child) = ([3; 16], [4; 16]);
        let mut stale = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(100))?;
        let first = stale.sequence();
        let mut store = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(100))?;
        assert_eq!(store.sequence(), first);
        assert!(stale.snapshot().is_err());
        assert!(stale.checkpoint().is_err());
        assert!(stale.transaction(|| Timestamp(100), |_| Ok(())).is_err());
        assert!(store.transaction::<()>(|| Timestamp(100), |state| {
            state.metadata = b"never".to_vec();
            Err(io::Error::other("aborted"))
        }).is_err());
        assert_eq!(store.sequence(), first);
        assert!(store.snapshot()?.metadata.is_empty());
        let applied = store.transaction(|| Timestamp(100), |state| {
            let parent = MemoryDatabase::create(root, [5; 32]);
            state.families.register_root(&parent, None).map_err(io::Error::other)?;
            let branch = state.families.fork(
                &parent, 0, KeptCopy { id: child, token_key: [6; 32] }, ForkShare::Branch(None),
            ).map_err(io::Error::other)?;
            state.families.attach_fork(&branch).map_err(io::Error::other)?;
            let cut = branch.cut();
            state.members.insert(root, parent);
            state.members.insert(child, branch);
            state.metadata = b"receipt".to_vec();
            Ok(cut)
        })?;
        let birth = store.observe_source(child, |source| source.incarnation())?.unwrap();
        assert_ne!(store.observe_source(root, |source| source.incarnation())?, Some(birth));
        let inventory_path = path.with_extension("routes");
        let routes = || rtdb_local_log::Directory::new(&inventory_path);
        use crate::durable::{decisions::AttachmentJournal, derivation::{Destination, Registry}};
        let mut registry = Registry::from_journal(AttachmentJournal::create(routes(), [7; 16], [8; 32], &[])?)?;
        let candidate = |n, revision| Destination::external(rtdb_derivation::custody::ExternalBirth([n; 32]), revision, [n; 32]);
        let mut ordered = [1u8, 2];
        ordered.sort_by_key(|&n| candidate(n, 0).id());
        let [first, second] = ordered;
        store.observe_source(child, |source| {
            for n in ordered {
                registry.bind(source, candidate(n, 0), rtdb_derivation::custody::Locator([n; 32]), vec![n], None).unwrap();
                assert!(!registry.obligations(source).unwrap()[&candidate(n, 0).id()].pending());
                registry.publisher(source).unwrap().prepare(candidate(n, 0), [n; 32]).unwrap();
                assert!(registry.publisher(source).unwrap().prepare(candidate(n, 0), [n; 32]).is_err());
                assert!(registry.publisher(source).unwrap().prepare(candidate(n, 0), [77; 32]).is_err());
            }
            assert!(registry.bind(source, candidate(3, 0), rtdb_derivation::custody::Locator([first; 32]), vec![first], None).is_err());
            let visit = registry.reconcile(source, 1, true, |id, _| {
                assert_eq!(id, candidate(first, 0).id());
                // A receipt for an unrelated copy cannot satisfy this obligation.
                Ok(candidate(second, 1).live())
            }).unwrap();
            assert_eq!(visit.pending, 2);
            assert_eq!(visit.failed, [candidate(first, 0).id()]);
        })?;
        drop(registry);
        store.checkpoint()?;
        let generation = store.sequence();
        drop(store);
        assert!(LocalFamily::open(rtdb_local_log::Directory::new(&path), [9; 16], &key, || Timestamp(100)).is_err());
        assert!(LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &[9; 32], || Timestamp(100)).is_err());
        assert!(FamilyDirectory::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(100)).is_err());
        let mut store = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(100))?;
        assert_eq!(store.sequence(), generation);
        let snapshot = store.snapshot()?;
        assert_eq!(snapshot.members[&child].cut(), applied);
        assert_eq!(snapshot.metadata, b"receipt");
        assert_eq!(store.observe(|state| state.member(child).unwrap().cut())?, applied);
        let next = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(100))?;
        assert!(store.snapshot().is_err());
        assert_eq!(next.sequence(), generation);
        assert!(store.observe_source::<()>(child, |_| panic!("lost generation")).is_err());
        let mut registry = Registry::from_journal(AttachmentJournal::open(routes(), [7; 16], [8; 32])?)?;
        assert!(next.observe_source(root, |source| registry.obligations(source))?.is_err());
        next.observe_source(child, |source| {
            assert_eq!(source.incarnation(), Some(birth));
            assert_eq!(registry.obligations(source).unwrap().len(), 2);
            let b = candidate(second, 0).id();
            assert_eq!(registry.next_pending(source).unwrap().unwrap().0, b);
            assert!(registry.publisher(source).unwrap().resolve(Destination::external(rtdb_derivation::custody::ExternalBirth([second; 32]), 1, [88; 32])).is_err());
            assert!(registry.publisher(source).unwrap().resolve(candidate(second, 2)).is_err());
            let partial = registry.reconcile(source, 1, true, |id, _| {
                assert_eq!(id, b);
                Ok(candidate(second, 1).pending(vec![9]))
            }).unwrap();
            assert_eq!(partial.deferred, 1);
            assert_eq!(partial.pending, 2);
            assert_eq!(registry.obligations(source).unwrap()[&b].progress, vec![9]);
            assert!(registry.release(source, b, [9; 32]).is_err());
            assert!(registry.bind(source, candidate(second, 0), rtdb_derivation::custody::Locator([second; 32]), vec![second], None).is_err());
            registry.publisher(source).unwrap().prepare(candidate(second, 1), [second; 32]).unwrap();
            registry.publisher(source).unwrap().resolve(candidate(second, 1)).unwrap(); // predecessor won
            assert!(registry.publisher(source).unwrap().resolve(candidate(second, 2)).is_err());
            registry.publisher(source).unwrap().prepare(candidate(second, 1), [second; 32]).unwrap();
            registry.publisher(source).unwrap().resolve(candidate(second, 2)).unwrap(); // successor won
            assert!(registry.publisher(source).unwrap().resolve(candidate(second, 1)).is_err());
            let both = registry.reconcile(source, 2, false, |id, _| {
                if id == b { Ok(candidate(second, 2).retired([9; 32])) }
                else { Ok(candidate(first, 1).live()) }
            }).unwrap();
            assert_eq!(both.pending, 0);
            assert!(registry.release(source, b, [8; 32]).is_err());
            registry.release(source, b, [9; 32]).unwrap();
            registry.bind(source, candidate(first, 1), rtdb_derivation::custody::Locator([first; 32]), vec![first], None).unwrap();
            assert!(!registry.obligations(source).unwrap()[&candidate(first, 0).id()].pending());
        })?;
        drop(registry);
        fs::remove_dir_all(inventory_path)?;
        drop((store, next));
        fs::remove_dir_all(path)
    }
}

#[cfg(test)]
#[test]
fn the_last_retirement_keeps_its_receipt_and_fences_reused_ids() -> io::Result<()> {
    let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let (scope, key) = ([1; 16], [2; 32]);
    let mut store = LocalFamily::create(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(100))?;
    store.transaction(|| Timestamp(100), |state| state.create_root(scope, [3; 32]))?;
    store.transaction(|| Timestamp(100), |state| {
        state.retire(scope)?;
        state.metadata = b"ended".to_vec();
        Ok(())
    })?;
    drop(store);
    let mut reopened = LocalFamily::open(rtdb_local_log::Directory::new(&path), scope, &key, || Timestamp(100))?;
    assert!(reopened.snapshot()?.members.is_empty());
    assert_eq!(reopened.snapshot()?.metadata, b"ended");
    assert!(reopened.transaction(|| Timestamp(100), |state| state.create_root(scope, [4; 32])).is_err());
    drop(reopened);
    fs::remove_dir_all(path)
}
