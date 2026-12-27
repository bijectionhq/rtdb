//! Passive derivation inventory. Mutate a private candidate and durably
//! replace the selected bytes before acting on its answer. An uncertain
//! replacement requires reopening the authoritative inventory.
use std::{collections::{BTreeMap, BTreeSet}, io};

use bincode::Options;
use rtdb_history::archive::Digest;
use crate::custody::{Inventory, Obligation, Phase, RegistrationId, Rejection};
use crate::custody::{Coverage, ExternalBirth, Locator, SourceIdentity};
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derivation_w34_step;
use derivation_w34_step::{self as step, Answer, Arrival, Rebind, Resolve, Stage};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lifecycle_w37_step;
use lifecycle_w37_step::{self as rule, Discharge, Shape};
use crate::checkpoint::PublicationJournal;

const INDEX: &[u8; 8] = b"RTDBIDX6";
const INDEX_LIMIT: u64 = 8 << 20;
const MAX_ROUTES: usize = 4096;

/// Bound the cleanup debt of each operation independently of the object
/// format. Reserve a full list for every route before admitting that route.
pub const MAX_STAGED_OBJECTS: usize = 16;

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(INDEX_LIMIT).reject_trailing_bytes()
}

fn invalid() -> io::Error { io::Error::new(io::ErrorKind::InvalidData, "invalid derivation registry") }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Destination {
    id: RegistrationId,
    generation: u64,
    populated: bool,
    head: Digest,
}

impl Destination {
    pub fn attachment(journal: &(impl PublicationJournal + ?Sized)) -> io::Result<Self> {
        let bytes = journal.root()?;
        Ok(Self {
            id: Sha256::new_with_prefix(b"rtdb/attachment-destination/v1\0").chain_update(journal.incarnation()).finalize().into(),
            generation: journal.generation(), head: Sha256::digest(bytes).into(), populated: !bytes.is_empty(),
        })
    }

    /// The caller authenticates the permanent birth and exact observed revision.
    pub fn external(birth: ExternalBirth, revision: u64, head: Digest) -> Self {
        Self {
            id: Sha256::new_with_prefix(b"rtdb/external/v1").chain_update(birth.0).finalize().into(),
            generation: revision, head, populated: revision != 0,
        }
    }

    pub fn id(self) -> RegistrationId { self.id }
    pub fn generation(self) -> u64 { self.generation }
    pub fn head(self) -> Digest { self.head }
    pub fn predecessor(self) -> Option<Digest> { self.populated.then_some(self.head) }

    pub fn admits(self, id: RegistrationId, entry: &Obligation) -> bool {
        self.id == id && entry.accepts(self.generation, self.head, self.populated)
    }

    fn answer<N>(self, result: Outcome<N>) -> Visit<N> {
        Visit { destination: self, result, selection: None }
    }

    pub fn abandoned<N>(self, operation: Digest) -> Visit<N> { self.answer(Outcome::Abandoned(operation)) }
    pub fn cleaned<N>(self, operation: Digest) -> Visit<N> { self.answer(Outcome::Cleaned(operation)) }
    pub fn live<N>(self) -> Visit<N> { self.answer(Outcome::Live) }

    pub fn pending<N>(self, progress: Vec<u8>) -> Visit<N> {
        self.answer(Outcome::Deferred(progress, None))
    }

    pub fn deferred<N>(self, progress: Vec<u8>, reason: Rejection) -> Visit<N> {
        self.answer(Outcome::Deferred(progress, Some(reason)))
    }

    pub fn retired<N>(self, evidence: Digest) -> Visit<N> { self.answer(Outcome::Retired(evidence)) }

    pub fn terminal_receipt(self) -> Digest {
        Sha256::new_with_prefix(b"rtdb/derivation/terminal/v1")
            .chain_update(self.id).chain_update(self.generation.to_be_bytes())
            .chain_update(self.head).finalize().into()
    }
}

enum Outcome<N> {
    Abandoned(Digest),
    Cleaned(Digest),
    Live,
    Deferred(Vec<u8>, Option<Rejection>),
    Retired(Digest),
    Derivation(N),
}

pub struct Visit<N = ()> {
    destination: Destination,
    result: Outcome<N>,
    selection: Option<Digest>,
}

/// A nested journal must cross its own durability barrier before a visit
/// to the inventory can count as a release or retirement.
pub enum Opened<N> {
    Answer(Visit),
    Journal(N),
}

impl<N: PublicationJournal> Visit<N> {
    pub fn derivation(journal: N) -> io::Result<Self> {
        Ok(Destination::attachment(&journal)?.answer(Outcome::Derivation(journal)))
    }
}

impl<N> Visit<N> {
    /// Record the exact operation whose selected private staging was settled.
    pub fn selected(mut self, operation: Digest) -> Self {
        self.selection = Some(operation);
        self
    }

    /// Admit the destination before allowing a nested publication.
    pub fn open(self, id: RegistrationId, entry: &Obligation) -> Result<Opened<N>, Rejection> {
        admitted(self.destination, id, entry)?;
        let result = match self.result {
            Outcome::Derivation(journal) => return Ok(Opened::Journal(journal)),
            Outcome::Abandoned(op) => Outcome::Abandoned(op),
            Outcome::Cleaned(op) => Outcome::Cleaned(op),
            Outcome::Retired(receipt) => Outcome::Retired(receipt),
            Outcome::Live => Outcome::Live,
            Outcome::Deferred(bytes, reason) => Outcome::Deferred(bytes, reason),
        };
        Ok(Opened::Answer(Visit { result, destination: self.destination, selection: self.selection }))
    }
}

fn admitted(target: Destination, id: RegistrationId, entry: &Obligation) -> Result<(), Rejection> {
    match step::arrival(target.id == id, target.admits(id, entry)) {
        Arrival::Admitted => Ok(()),
        Arrival::WrongBirth => Err(Rejection::WrongBirth),
        Arrival::UnexpectedHead => Err(Rejection::UnexpectedHead),
    }
}

/// Physical cleanup is authorized only at the exact predecessor under
/// exclusive custody and only after abandonment has reached stable storage.
pub struct Cleanup {
    pub prior: Destination,
    pub operation: Digest,
    pub successor: Digest,
    pub abandoned: bool,
    may_resume: bool,
}

impl Cleanup {
    /// Only the first prepared publication may retry its exact selection
    /// after a new source admission. It must still hold the empty birth.
    pub fn resume_creation(&self) -> bool { self.may_resume }

    pub fn selected(
        birth: ExternalBirth, id: RegistrationId, entry: &Obligation, selected: Option<Digest>,
    ) -> Result<Option<Digest>, Rejection> {
        let prior = Destination::external(birth, entry.generation, entry.head);
        admitted(prior, id, entry)?;
        if let Phase::Prepared { operation, successor, staged: true, .. } = entry.phase {
            if selected == Some(successor) { return Ok(Some(operation)); }
        }
        if selected != prior.populated.then_some(entry.head) { return Err(Rejection::UnexpectedHead); }
        Ok(None)
    }

    pub fn of(
        birth: ExternalBirth, id: RegistrationId, entry: &Obligation, selected: Option<Digest>,
    ) -> Result<Option<Self>, Rejection> {
        if Self::selected(birth, id, entry, selected)?.is_some() { return Ok(None); }
        let (operation, successor) = match entry.phase {
            Phase::Staging { operation, successor, .. } |
            Phase::Prepared { operation, successor, staged: true, .. } |
            Phase::Abandoned { operation, successor, .. } => (operation, successor),
            Phase::Prepared { staged: false, .. } => return Err(Rejection::UnexpectedHead),
            Phase::Bound | Phase::Published | Phase::Retired { .. } => return Ok(None),
        };
        Ok(Some(Self {
            prior: Destination::external(birth, entry.generation, entry.head),
            operation, successor, abandoned: matches!(entry.phase, Phase::Abandoned { .. }),
            may_resume: matches!(entry.phase, Phase::Prepared { was_empty: true, staged: true, .. }),
        }))
    }

    /// Maintenance alternates even on failed work. The foreground always
    /// uses of() to prevent a new publication overtaking unresolved debt.
    pub fn next(
        birth: ExternalBirth, id: RegistrationId, entry: &Obligation, selected: Option<Digest>,
    ) -> Result<Option<Self>, Rejection> {
        Ok(Self::of(birth, id, entry, selected)?.filter(|_| !live_turn(entry)))
    }
}

fn live_turn(entry: &Obligation) -> bool {
    step::visit_live(entry.live_turn, entry.generation != 0, entry.reconciled_at.is_some())
}

#[derive(Clone)]
pub struct State(Inventory);

impl State {
    pub fn new(source: SourceIdentity, coverage: Coverage) -> Self {
        Self(Inventory { source, coverage, attempts: 0, entries: BTreeMap::new(), after: None })
    }

    pub fn matches(&self, source: SourceIdentity) -> bool {
        self.0.source == source
    }

    pub fn entries(&self) -> &BTreeMap<RegistrationId, Obligation> { &self.0.entries }
    pub fn into_entries(self) -> BTreeMap<RegistrationId, Obligation> { self.0.entries }
    pub fn coverage(&self) -> Coverage { self.0.coverage }

    pub fn cover(&mut self, coverage: Coverage) {
        if self.0.coverage != coverage {
            for entry in self.0.entries.values_mut() {
                entry.reconciled_at = step::kept_visit(matches!(entry.phase, Phase::Retired { .. }), entry.reconciled_at);
            }
            self.0.coverage = coverage;
        }
    }

    pub fn decode(root: &[u8]) -> io::Result<Option<Self>> {
        if root.is_empty() { return Ok(None); }
        if !rule::fits(root.len(), INDEX_LIMIT as usize) { return Err(invalid()); }
        let body = root.strip_prefix(INDEX).ok_or_else(invalid)?;
        let index: Inventory = codec().deserialize(body).map_err(|_| invalid())?;
        if !is_readable(&index) { return Err(invalid()); }
        Ok(Some(Self(index)))
    }

    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut bytes = INDEX.to_vec();
        codec().serialize_into(&mut bytes, &self.0).map_err(|_| invalid())?;
        if !rule::fits(bytes.len(), INDEX_LIMIT as usize) { return Err(invalid()); }
        Ok(bytes)
    }

    pub fn bind(
        &mut self, target: Destination, locator: Locator, route: Vec<u8>, moved_from: Option<Locator>,
    ) -> Result<bool, Rejection> {
        if !step::route_fits(route.len()) || is_taken(&self.0, target.id, locator) {
            return Err(Rejection::ChangedSelection);
        }
        let mut candidate = self.0.clone();
        let place = Place { locator, route, moved_from };
        let change = match candidate.entries.get_mut(&target.id) {
            Some(held) => rebound(held, target, place)?,
            None => enrolled(&mut candidate, target, place)?,
        };
        match change {
            Rebind::Refuse => return Err(Rejection::UnexpectedHead),
            Rebind::Keep => return Ok(false),
            Rebind::Settle => {}
            Rebind::Relocate => reserved(&candidate)?,
        }
        self.0 = candidate;
        Ok(true)
    }

    pub fn cancel_unused(&mut self, target: Destination) -> Result<(), Rejection> {
        let entry = self.0.entries.get(&target.id).ok_or(Rejection::WrongBirth)?;
        if !rule::may_cancel(entry.phase == Phase::Bound, target.populated, target.admits(target.id, entry)) {
            return Err(Rejection::UnexpectedHead);
        }
        self.0.entries.remove(&target.id);
        Ok(())
    }

    pub fn release(&mut self, id: RegistrationId, receipt: Digest) -> Result<(), Rejection> {
        if !matches!(self.0.entries.get(&id).map(|e| e.phase), Some(Phase::Retired { receipt: held }) if held == receipt) {
            return Err(Rejection::UnexpectedHead);
        }
        self.0.entries.remove(&id);
        Ok(())
    }

    pub fn stage(&mut self, prior: Destination, successor: Digest, objects: Vec<Digest>) -> Result<Digest, Rejection> {
        let reuses_head = prior.head == successor || objects.contains(&prior.head);
        if !rule::may_stage(valid_objects(&objects), prior.populated, prior.generation, reuses_head) {
            return Err(Rejection::ChangedSelection);
        }
        self.begin(prior, successor, Some(objects))
    }

    /// Atomic journals have no staging path. They cannot overtake or
    /// accidentally prepare an operation on a multi-object destination.
    pub fn prepare(&mut self, prior: Destination, successor: Digest) -> Result<Digest, Rejection> {
        self.begin(prior, successor, None)
    }

    fn begin(
        &mut self, prior: Destination, successor: Digest, objects: Option<Vec<Digest>>,
    ) -> Result<Digest, Rejection> {
        let index = &mut self.0;
        let entry = index.entries.get_mut(&prior.id).ok_or(Rejection::WrongBirth)?;
        if !step::may_prepare(prior.admits(prior.id, entry), entry.generation, prior.generation,
            matches!(entry.phase, Phase::Retired { .. })) { return Err(Rejection::UnexpectedHead); }
        if !matches!(entry.phase, Phase::Bound | Phase::Published) { return Err(Rejection::PublicationUnknown); }
        let was_empty = !prior.populated;
        index.attempts = rule::next_attempt(index.attempts).ok_or(Rejection::BudgetExhausted)?;
        let mut digest = Sha256::new_with_prefix(b"rtdb/derivation/publication/v3")
            .chain_update(index.source.database).chain_update(index.source.writer).chain_update(index.source.incarnation)
            .chain_update(prior.id).chain_update(index.attempts.to_be_bytes())
            .chain_update(prior.generation.to_be_bytes()).chain_update(prior.head)
            .chain_update(successor).chain_update([u8::from(objects.is_some())]);
        if let Some(ids) = objects {
            for id in &ids { digest.update(id); }
            entry.staged = ids;
            let operation = digest.finalize().into();
            entry.phase = Phase::Staging { operation, successor, was_empty };
            return Ok(operation);
        }
        let operation = digest.finalize().into();
        entry.phase = Phase::Prepared { operation, successor, was_empty, staged: false };
        Ok(operation)
    }

    pub fn prepare_staged(&mut self, prior: Destination, successor: Digest, operation: Digest) -> Result<(), Rejection> {
        let entry = self.0.entries.get_mut(&prior.id).ok_or(Rejection::WrongBirth)?;
        admitted(prior, prior.id, entry)?;
        let Phase::Staging { operation: held, successor: expected, was_empty } = entry.phase else {
            return Err(Rejection::UnexpectedHead);
        };
        if !step::same_attempt(held == operation, expected == successor, entry.generation == prior.generation) {
            return Err(Rejection::UnexpectedHead);
        }
        entry.phase = Phase::Prepared { operation, successor, was_empty, staged: true };
        Ok(())
    }

    pub fn abandon(&mut self, prior: Destination, operation: Digest) -> Result<(), Rejection> {
        let entry = self.0.entries.get_mut(&prior.id).ok_or(Rejection::WrongBirth)?;
        abandon(entry, prior, operation)
    }

    pub fn cleaned(&mut self, prior: Destination, operation: Digest) -> Result<(), Rejection> {
        let entry = self.0.entries.get_mut(&prior.id).ok_or(Rejection::WrongBirth)?;
        cleaned(entry, prior, operation)
    }

    pub fn resolve_staged(&mut self, target: Destination, operation: Digest) -> Result<(), Rejection> {
        let entry = self.0.entries.get_mut(&target.id).ok_or(Rejection::WrongBirth)?;
        admitted(target, target.id, entry)?;
        selected(entry, target, operation)
    }

    pub fn resolve(&mut self, target: Destination) -> Result<bool, Rejection> {
        let entry = self.0.entries.get_mut(&target.id).ok_or(Rejection::WrongBirth)?;
        if entry.requires_cleanup(entry.generation) { return Err(Rejection::CleanupRequired); }
        match step::resolve_step(target.admits(target.id, entry), stage(&entry.phase)) {
            Resolve::Refuse => return Err(Rejection::UnexpectedHead),
            Resolve::Keep => return Ok(false),
            Resolve::Settle => settle(entry, target),
        }
        Ok(true)
    }

    pub fn queue(&self, pending_only: bool) -> Vec<RegistrationId> {
        queue(&self.0, pending_only)
    }

    pub fn next_pending(&self, coverage: Coverage) -> Option<(RegistrationId, Obligation)> {
        use std::ops::Bound::{Excluded, Unbounded};
        let held = &self.0;
        let changed = held.coverage != coverage;
        let low = held.after.map_or(Unbounded, Excluded);
        let mut order = held.entries.range((low, Unbounded))
            .chain(held.entries.iter().take_while(|(id, _)| held.after.is_some_and(|last| **id <= last)));
        order.find(|(_, e)| owes(e, changed)).map(|(&id, e)| {
            let mut selected = e.clone();
            if changed { selected.reconciled_at = None; }
            (id, selected)
        })
    }

    pub fn status(&self, coverage: Coverage) -> (usize, Option<Rejection>) {
        let mut pending = 0;
        let mut outstanding = None;
        for entry in self.entries().values().filter(|e| owes(e, coverage != self.coverage())) {
            pending += 1;
            outstanding = outstanding.or(entry.outstanding());
        }
        (pending, outstanding)
    }

    /// Persist the candidate even on rejection. Fairness and diagnostics
    /// survive a failed visit, while the other obligation retains its cursor.
    pub fn record(
        &mut self, id: RegistrationId, visit: Result<Visit, Rejection>, at: u64,
    ) -> Result<bool, Rejection> {
        let entry = self.0.entries.get_mut(&id).ok_or(Rejection::WrongBirth)?;
        if matches!(entry.phase, Phase::Retired { .. }) { return Err(Rejection::UnexpectedHead); }
        let cleanup_turn = rule::takes_cleanup(entry.requires_cleanup(entry.generation), live_turn(entry));
        let observed = observed_at(self.0.coverage);
        let answer = visit.and_then(|visit| attested(visit, observed, at)).and_then(|visit| recorded(id, entry, visit, at));
        if let Err(reason) = answer { rejected(entry, cleanup_turn, reason); }
        entry.live_turn = rule::gives_live_turn(entry.requires_cleanup(entry.generation), cleanup_turn);
        self.0.after = Some(id);
        answer
    }
}

/// Whether every obligation of a decoded index can stand, each with a locator of its own.
fn is_readable(index: &Inventory) -> bool {
    let mut locators = BTreeSet::new();
    rule::fits(index.entries.len(), MAX_ROUTES)
        && index.entries.values().all(|entry| can_stand(entry) && locators.insert(entry.locator))
}

fn can_stand(entry: &Obligation) -> bool {
    let owed = entry.requires_cleanup(entry.generation);
    rule::well_formed(shape(entry), entry.generation, entry.progress.len(), entry.reconciled_at.is_some())
        && valid_objects(&entry.staged)
        && rule::is_accounted(owed, entry.staged.len(), entry.live_turn, entry.cleanup_rejection.is_some())
        && rule::fits(entry.progress.len(), 1024)
        && step::route_fits(entry.route.len())
}

fn shape(entry: &Obligation) -> Shape {
    match entry.phase {
        Phase::Staging { was_empty, successor, .. } | Phase::Abandoned { was_empty, successor, .. } |
        Phase::Prepared { was_empty, successor, staged: true, .. } =>
            Shape::Staged { was_empty, apart: successor != entry.head && !entry.staged.contains(&entry.head) },
        Phase::Prepared { staged: false, .. } => Shape::Atomic,
        Phase::Published => Shape::Published,
        Phase::Bound => Shape::Bound,
        Phase::Retired { .. } => Shape::Retired,
    }
}

/// The position up to which the source was observed.
fn observed_at(coverage: Coverage) -> Option<u64> {
    match coverage {
        Coverage::Observed { position, .. } => Some(position),
        Coverage::Unobserved => None,
    }
}

/// Lets a visit through that the source stands behind.
fn attested(visit: Visit, observed: Option<u64>, at: u64) -> Result<Visit, Rejection> {
    let settles = matches!(visit.result, Outcome::Live | Outcome::Retired(_));
    if rule::is_attested(settles, observed, at) { Ok(visit) } else { Err(Rejection::AuthorityUnavailable) }
}

/// Keeps the failure of a visit where its turn belongs.
fn rejected(entry: &mut Obligation, cleanup_turn: bool, reason: Rejection) {
    if cleanup_turn {
        entry.cleanup_rejection = Some(reason);
    } else {
        entry.reconciled_at = None;
        entry.rejection = Some(reason);
    }
}

fn valid_objects(objects: &[Digest]) -> bool {
    let mut seen = BTreeSet::new();
    rule::fits(objects.len(), MAX_STAGED_OBJECTS) && objects.iter().all(|id| seen.insert(id))
}

fn abandon(entry: &mut Obligation, prior: Destination, operation: Digest) -> Result<(), Rejection> {
    admitted(prior, prior.id, entry)?;
    match entry.phase {
        Phase::Staging { operation: held, successor, was_empty } |
        Phase::Prepared { operation: held, successor, was_empty, staged: true } |
        Phase::Abandoned { operation: held, successor, was_empty }
            if held == operation && prior.generation == entry.generation => {
                entry.phase = Phase::Abandoned { operation, successor, was_empty };
                entry.cleanup_rejection = None;
                Ok(())
            }
        _ => Err(Rejection::UnexpectedHead),
    }
}

fn cleaned(entry: &mut Obligation, prior: Destination, operation: Digest) -> Result<(), Rejection> {
    admitted(prior, prior.id, entry)?;
    if !matches!(entry.phase, Phase::Abandoned { operation: held, .. } if held == operation) {
        return Err(Rejection::CleanupRequired);
    }
    settle(entry, prior);
    Ok(())
}

fn selected(entry: &mut Obligation, target: Destination, operation: Digest) -> Result<(), Rejection> {
    let Phase::Prepared { operation: held, successor, staged: true, .. } = entry.phase else {
        return Err(Rejection::UnexpectedHead);
    };
    if !step::same_attempt(held == operation, successor == target.head, target.generation != entry.generation) {
        return Err(Rejection::UnexpectedHead);
    }
    settle(entry, target);
    Ok(())
}

fn recorded(id: RegistrationId, entry: &mut Obligation, visit: Visit, at: u64) -> Result<bool, Rejection> {
    let Visit { destination: target, result, selection } = visit;
    admitted(target, id, entry)?;
    match (&result, selection) {
        (Outcome::Abandoned(operation), None) => {
            abandon(entry, target, *operation)?;
            return Ok(true);
        }
        (Outcome::Cleaned(operation), None) => {
            cleaned(entry, target, *operation)?;
            return Ok(entry.pending());
        }
        _ => {}
    }
    if !step::counts(answered(&result), target.populated) { return Err(Rejection::InvalidProgress); }
    discharged(entry, target, selection, matches!(result, Outcome::Retired(_)))?;
    noted(entry, target, result, at);
    Ok(entry.pending())
}

/// What an outcome says of its destination, without its evidence.
fn answered(result: &Outcome<()>) -> Answer {
    match result {
        Outcome::Live => Answer::Live,
        Outcome::Deferred(progress, _) => Answer::Deferred { length: progress.len() },
        Outcome::Retired(_) => Answer::Retired,
        Outcome::Derivation(_) | Outcome::Abandoned(_) | Outcome::Cleaned(_) => Answer::Nested,
    }
}

/// Settles what the visit shows to be published.
fn discharged(entry: &mut Obligation, target: Destination, selection: Option<Digest>, retires: bool) -> Result<(), Rejection> {
    if let Some(operation) = selection { return selected(entry, target, operation); }
    let same_generation = target.generation == entry.generation;
    match rule::discharge(entry.requires_cleanup(entry.generation), same_generation, target.populated, retires) {
        Discharge::Settle => settle(entry, target),
        // The predecessor remains live. This visit can neither settle the
        // staged publication nor release its outstanding private objects.
        Discharge::Keep => {}
        Discharge::Refuse => return Err(Rejection::CleanupRequired),
    }
    Ok(())
}

/// Writes the cursor, the failure and the time that a visit leaves.
fn noted(entry: &mut Obligation, target: Destination, result: Outcome<()>, at: u64) {
    entry.rejection = None;
    entry.progress.clear();
    entry.reconciled_at = rule::visited_at(target.populated, matches!(result, Outcome::Deferred(..)), at);
    match result {
        Outcome::Deferred(progress, rejection) => {
            entry.progress = progress;
            entry.rejection = rejection;
        }
        Outcome::Retired(receipt) => entry.phase = Phase::Retired { receipt },
        Outcome::Live | Outcome::Abandoned(_) | Outcome::Cleaned(_) | Outcome::Derivation(_) => {}
    }
}

fn settle(entry: &mut Obligation, target: Destination) {
    if target.generation != entry.generation {
        entry.rejection = None;
        entry.progress.clear();
        entry.reconciled_at = None;
    }
    entry.staged.clear();
    entry.cleanup_rejection = None;
    entry.live_turn = false;
    entry.generation = target.generation;
    entry.head = target.head;
    entry.phase = if target.populated { Phase::Published } else { Phase::Bound };
}

/// Where a registration puts its destination, and the place that it leaves.
struct Place {
    locator: Locator,
    route: Vec<u8>,
    moved_from: Option<Locator>,
}

/// Whether another destination has `locator`.
fn is_taken(index: &Inventory, target: RegistrationId, locator: Locator) -> bool {
    index.entries.iter().any(|(id, entry)| *id != target && entry.locator == locator)
}

fn stage(phase: &Phase) -> Stage {
    match phase {
        Phase::Bound => Stage::Bound,
        Phase::Prepared { .. } | Phase::Staging { .. } | Phase::Abandoned { .. } => Stage::Prepared,
        Phase::Published => Stage::Published,
        Phase::Retired { .. } => Stage::Retired,
    }
}

/// Registers the destination of `held` again at `place`, and says what that changed.
fn rebound(held: &mut Obligation, target: Destination, place: Place) -> Result<Rebind, Rejection> {
    if held.requires_cleanup(held.generation) || !target.admits(target.id, held) { return Err(Rejection::UnexpectedHead); }
    let moved = place.moved_from.map(|previous| previous == held.locator && previous != place.locator);
    let same_place = held.locator == place.locator && held.route == place.route;
    let change = step::rebind(stage(&held.phase), moved, same_place);
    match change {
        Rebind::Relocate => {
            held.route = place.route;
            held.locator = place.locator;
            held.reconciled_at = None;
        }
        Rebind::Settle => settle(held, target),
        Rebind::Keep | Rebind::Refuse => {}
    }
    Ok(change)
}

/// Registers a new and empty destination, which then has a place like one that moved there.
fn enrolled(index: &mut Inventory, target: Destination, place: Place) -> Result<Rebind, Rejection> {
    if !step::may_enroll(index.entries.len(), MAX_ROUTES, place.moved_from.is_some(), target.populated) { return Err(Rejection::BudgetExhausted); }
    index.entries.insert(target.id, Obligation {
        locator: place.locator, route: place.route, generation: target.generation, head: target.head,
        reconciled_at: None, phase: Phase::Bound, progress: Vec::new(), staged: Vec::new(), rejection: None,
        cleanup_rejection: None, live_turn: false,
    });
    Ok(Rebind::Relocate)
}

/// Reserve room for every admitted route to transition to Prepared,
/// record a full cursor and a receipt, and advance the queue.
fn reserved(index: &Inventory) -> Result<(), Rejection> {
    let used = codec().serialized_size(index).map_err(|_| Rejection::BudgetExhausted)?;
    let reserve: u64 = index.entries.values().map(|entry| {
        // Digests are fixed width and the vector length is already encoded.
        // Selection or cleanup returns all these slots to the same route.
        let unfilled = MAX_STAGED_OBJECTS.saturating_sub(entry.staged.len());
        step::entry_reserve(entry.progress.len()) + (unfilled * std::mem::size_of::<Digest>()) as u64
    }).sum();
    if step::leaves_room(used, reserve, INDEX_LIMIT) { Ok(()) } else { Err(Rejection::BudgetExhausted) }
}

fn owes(entry: &Obligation, changed: bool) -> bool {
    rule::owes_visit(entry.pending(), changed, matches!(entry.phase, Phase::Published))
}

fn queue(index: &Inventory, pending_only: bool) -> Vec<RegistrationId> {
    let mut ids: Vec<_> = index.entries.iter().filter_map(|(&id, e)| owes(e, !pending_only).then_some(id)).collect();
    if let Some(after) = index.after {
        let start = ids.partition_point(|id| *id <= after);
        ids.rotate_left(start);
    }
    ids
}


#[cfg(test)]
mod tests {
    use super::*;

    fn reopened(state: &State) -> State {
        State::decode(&state.encode().unwrap()).unwrap().unwrap()
    }

    #[test]
    fn staged_inventory_owns_every_object_in_order_and_refuses_excess_atomically() {
        let prior = Destination::external(ExternalBirth([4; 32]), 0, [0; 32]);
        let mut state = State::new(
            SourceIdentity { database: [1; 16], writer: [2; 32], incarnation: [3; 16] },
            Coverage::Observed { position: 9, closure_revision: [0; 32] },
        );
        state.bind(prior, Locator([9; 32]), vec![1], None).unwrap();
        let objects: Vec<Digest> = (1..=MAX_STAGED_OBJECTS).map(|id| [id as u8; 32]).collect();
        let mut excess = objects.clone();
        excess.push([99; 32]);
        let before = state.encode().unwrap();
        assert!(state.stage(prior, [20; 32], excess).is_err());
        assert!(state.stage(prior, [20; 32], vec![[1; 32], [2; 32], [1; 32]]).is_err());
        assert_eq!(state.encode().unwrap(), before);
        let mut reversed = state.clone();
        let op = state.stage(prior, [20; 32], objects.clone()).unwrap();
        assert_ne!(op, reversed.stage(prior, [20; 32], objects.iter().rev().copied().collect()).unwrap());
        let mut state = reopened(&state);
        state.abandon(prior, op).unwrap();
        let mut state = reopened(&state);
        assert_eq!(state.entries()[&prior.id()].staged, objects);
        state.cleaned(prior, op).unwrap();
        assert!(reopened(&state).entries()[&prior.id()].staged.is_empty());
    }

    #[test]
    fn same_bytes_after_cleanup_never_reuse_the_authority_of_the_first_attempt() {
        let birth = ExternalBirth([4; 32]);
        let prior = Destination::external(birth, 0, [0; 32]);
        let id = prior.id();
        let next = Destination::external(birth, 1, [5; 32]);
        let source = SourceIdentity { database: [1; 16], writer: [2; 32], incarnation: [3; 16] };
        let mut state = State::new(source, Coverage::Unobserved);
        state.bind(prior, Locator([9; 32]), vec![1], None).unwrap();
        let first = state.stage(prior, next.head(), vec![next.head()]).unwrap();
        assert!(state.stage(prior, next.head(), vec![next.head()]).is_err());
        assert!(state.prepare(prior, next.head()).is_err());
        assert!(Cleanup::of(birth, id, &state.entries()[&id], Some(next.head())).is_err());
        state.abandon(prior, first).unwrap();
        let mut state = reopened(&state);
        state.cleaned(prior, first).unwrap();
        let second = state.stage(prior, next.head(), vec![next.head()]).unwrap();
        assert_ne!(first, second);
        assert!(state.prepare_staged(prior, next.head(), first).is_err());
        state.prepare_staged(prior, next.head(), second).unwrap();
        let mut state = reopened(&state);
        let entry = &state.entries()[&id];
        assert!(Cleanup::of(birth, id, entry, None).unwrap().unwrap().resume_creation());
        assert_eq!(Cleanup::selected(birth, id, entry, Some(next.head())).unwrap(), Some(second));
        assert!(Cleanup::of(ExternalBirth([8; 32]), id, entry, None).is_err());
        assert!(Cleanup::of(birth, id, entry, Some(next.head())).unwrap().is_none());
        assert!(state.bind(next, Locator([9; 32]), vec![1], None).is_err());
        assert!(state.resolve_staged(next, first).is_err());
        assert!(state.resolve_staged(prior, second).is_err());
        assert!(!state.matches(SourceIdentity { writer: [9; 32], ..source }));
        assert!(!state.matches(SourceIdentity { incarnation: [9; 16], ..source }));
        assert_eq!(state.record(id, Ok(next.live().selected(second)), 9), Err(Rejection::AuthorityUnavailable));
        state.cover(Coverage::Observed { position: 9, closure_revision: [0; 32] });
        assert_eq!(state.record(id, Ok(next.live().selected(second)), 8), Err(Rejection::AuthorityUnavailable));
        assert!(state.record(id, Ok(next.live().selected(first)), 9).is_err());
        assert!(state.record(id, Ok(next.live()), 9).is_err());
        state.record(id, Ok(next.live().selected(second)), 9).unwrap();
        assert_eq!(state.entries()[&id].phase, Phase::Published);
        assert!(state.entries()[&id].staged.is_empty());
        assert_eq!(state.status(state.coverage()), (0, None));
    }

    #[test]
    fn a_stalled_cleanup_and_a_failed_destruction_each_keep_their_own_debt() {
        let birth = ExternalBirth([1; 32]);
        let empty = Destination::external(birth, 0, [0; 32]);
        let head = Destination::external(birth, 1, [7; 32]);
        let id = head.id();
        let mut state = State::new(SourceIdentity { database: [2; 16], writer: [3; 32], incarnation: [4; 16] }, Coverage::Observed { position: 9, closure_revision: [5; 32] });
        state.bind(empty, Locator([6; 32]), vec![1], None).unwrap();
        let first = state.stage(empty, head.head(), vec![]).unwrap();
        state.prepare_staged(empty, head.head(), first).unwrap();
        state.resolve_staged(head, first).unwrap();
        state.record(id, Ok(head.pending(vec![1])), 10).unwrap();
        assert!(state.stage(head, [8; 32], vec![head.head()]).is_err());
        let op = state.stage(head, [8; 32], vec![[8; 32]]).unwrap();
        state.record(id, Ok(head.abandoned(op)), 10).unwrap();
        let mut state = reopened(&state);
        assert!(Cleanup::next(birth, id, &state.entries()[&id], Some(head.head())).unwrap().is_none());
        state.record(id, Ok(head.deferred(vec![2], Rejection::DestructionPending)), 10).unwrap();
        let entry = &state.entries()[&id];
        assert!(Cleanup::next(birth, id, entry, Some(head.head())).unwrap().unwrap().abandoned);
        assert_eq!(state.record(id, Err(Rejection::ProviderUnavailable), 10), Err(Rejection::ProviderUnavailable));
        let mut state = reopened(&state);
        let entry = &state.entries()[&id];
        assert_eq!(entry.progress, vec![2]);
        assert_eq!(entry.rejection, Some(Rejection::DestructionPending));
        assert_eq!(entry.cleanup_rejection, Some(Rejection::ProviderUnavailable));
        assert!(Cleanup::next(birth, id, entry, Some(head.head())).unwrap().is_none());
        state.cover(Coverage::Observed { position: 11, closure_revision: [5; 32] });
        state.record(id, Ok(head.live()), 11).unwrap();
        assert_eq!(state.status(state.coverage()), (1, Some(Rejection::ProviderUnavailable)));
        assert!(state.record(id, Ok(head.retired([9; 32])), 11).is_err());
        state.cleaned(head, op).unwrap();
        assert_eq!(state.status(state.coverage()), (0, None));
        state.cover(Coverage::Observed { position: 11, closure_revision: [6; 32] });
        assert_eq!(state.status(state.coverage()), (1, None));
    }
}
