import Std

namespace RTDB.Recovery.EmbeddedWal

/-- The keeper replays the exact suffix above its installed checkpoint.
Every decision has the immediate successor ordinal. -/
def follows (previous : Option Nat) (number checkpoint : Nat) : Prop :=
  match previous with
  | none => number = checkpoint + 1
  | some prior => checkpoint < prior ∧ number = prior + 1

def covered (number checkpoint : Nat) : Prop := number ≤ checkpoint

/-- Erase work compares the erase version with the floor of the installed image.
A planned floor cannot discharge work before the checkpoint is published. -/
def eraseOutstanding (position floor : Nat) : Prop := floor < position

/-- A notice or definition belongs to the decision being installed. -/
def atHead (recorded head : Nat) : Prop := recorded = head

def activationDue (pending redefined : Bool) : Prop :=
  pending = true ∨ redefined = true

theorem activation_survives_publish (pending changed later : Bool) :
    activationDue (pending || changed) later ↔ activationDue pending changed ∨ later = true := by
  simp [activationDue]

/-- Row masks survive through the inclusive floor.
Unit closures survive every later checkpoint. -/
def carriesErase (position floor units : Nat) : Prop := floor ≤ position ∨ 0 < units

/-- Only a table reached by an erase through the floor supplies a survivor set. -/
def indexCandidate {α : Type} (reached : Option α) (position floor : Nat) : Option α :=
  if position ≤ floor then reached else none

/-- A lookup without a binary put identifier returns no membership result. -/
def omitIndexEntry (survives : Option Bool) : Prop := survives = some false

theorem index_omission_exact {α : Type} (reached : Option α) (position floor : Nat)
    (lookup : α → Option Bool) :
    omitIndexEntry ((indexCandidate reached position floor).bind lookup) ↔
      covered position floor ∧ ∃ table, reached = some table ∧ lookup table = some false := by
  by_cases h : position ≤ floor <;> cases reached <;>
    simp [indexCandidate, omitIndexEntry, covered, h]

theorem erase_after_advance {position head floor units : Nat}
    (collected : position < floor) (installed : floor ≤ head) :
    ¬ atHead position head ∧ (carriesErase position floor units ↔ units ≠ 0) := by
  unfold atHead carriesErase
  omega

theorem settled_erase_at_floor (position units : Nat) :
    ¬ eraseOutstanding position position ∧ carriesErase position position units := by
  unfold eraseOutstanding carriesErase
  omega

theorem checkpoint_finishes_erase {position floor next : Nat} (advance : floor ≤ next) :
    (eraseOutstanding position floor ∧ ¬ eraseOutstanding position next ↔
      floor < position ∧ position ≤ next) ∧
    (¬ eraseOutstanding position floor → ¬ eraseOutstanding position next) := by
  unfold eraseOutstanding
  omega

/-- A fresh identity denotes one writer opening and one group under its lock.
Even groups at the same sequence are distinct. Failure yields no completion. -/
structure GroupCompletion where
  identity : Nat
  start : Nat
  through : Nat

def authorizes (group : GroupCompletion) (owner required : Nat) : Prop :=
  group.identity = owner ∧ group.start ≤ required ∧ required ≤ group.through

def groupCovers (same : Bool) (start required through : Nat) : Prop :=
  same = true ∧ start ≤ required ∧ required ≤ through

inductive ReplyPath where
  | direct
  | group

def sessionStopped (failed : Bool) (holders : Option Nat) : Prop :=
  failed = true ∨ holders = some 1

def permitsReply (path : ReplyPath) (grouped stopped : Bool) : Prop :=
  stopped = false ∧ match path with
    | .direct => grouped = false
    | .group => grouped = true

def turnSettled (stopped pending : Bool) : Prop := stopped = false ∧ pending = false

theorem reply_paths_disjoint (grouped stopped : Bool) :
    ¬ (permitsReply .direct grouped stopped ∧ permitsReply .group grouped stopped) := by
  cases grouped <;> simp [permitsReply]

theorem deferred_only_after_clock (grouped stopped pending : Bool) :
    permitsReply .group grouped stopped ∧ turnSettled stopped pending ↔
      grouped = true ∧ stopped = false ∧ pending = false := by
  cases grouped <;> cases stopped <;> simp [permitsReply, turnSettled]

theorem group_covers_iff (group : GroupCompletion) (owner required : Nat) :
    groupCovers (decide (group.identity = owner)) group.start required group.through ↔
      authorizes group owner required := by
  simp [groupCovers, authorizes]

/-- All admitted values need a barrier, including a recorded refusal.
A lost waiter can drop its pending value without changing the prefix. -/
def release {T : Type} (completed : Option GroupCompletion) (owner required : Nat)
    (value : T) : Option T :=
  match completed with
  | none => none
  | some group =>
    if group.identity = owner ∧ group.start ≤ required ∧ required ≤ group.through
    then some value else none

theorem release_exact {T : Type} {owner required : Nat} {group : GroupCompletion} {value sent : T} :
    release (some group) owner required value = some sent ↔
      authorizes group owner required ∧ value = sent := by
  by_cases admitted : group.identity = owner ∧ group.start ≤ required ∧ required ≤ group.through
  · simp [release, authorizes, admitted.1, admitted.2.1, admitted.2.2]
  · simp [release, authorizes, admitted]

theorem no_foreign_release {T : Type} {group : GroupCompletion} {owner : Nat}
    (other : group.identity ≠ owner) (required : Nat) (value : T) :
    release (some group) owner required value = none := by
  simp [release, other]

theorem failed_barrier_releases_nothing {T : Type} (owner required : Nat) (value : T) :
    release none owner required value = none := by
  rfl

theorem stationary_group_covered (owner n : Nat) (value : Bool) :
    release (some ⟨owner, n, n⟩) owner n value = some value := by
  simp [release]

/-- Receipt provenance compares against the answering history, independently
of which frames still have retained payload. -/
def receiptOrigin (sameLog : Bool) (pos : Nat) (time : Int) (head : Nat) (stamp : Int) : Prop :=
  sameLog = true ∧ 0 < pos ∧ ((pos = head ∧ time = stamp) ∨ (pos < head ∧ time < stamp))

def submissionAdvance (same : Bool) (previous : Nat) (time : Int) (next : Nat) (stamp : Int) : Prop :=
  same = true ∧ previous < next ∧ (previous = 0 ∨ time < stamp)

def registerAdvance (register : Bool) (previous next : Nat) : Prop :=
  register = true ∧ next = previous + 1

theorem prior_receipt_survives {same : Bool} {previous next : Nat} {time stamp : Int}
    (advance : submissionAdvance same previous time next stamp) (recorded : 0 < previous) :
    receiptOrigin same previous time next stamp := by
  exact ⟨advance.1, recorded, Or.inr ⟨advance.2.1, advance.2.2.resolve_left (Nat.ne_of_gt recorded)⟩⟩

theorem no_intervening_register {previous next : Nat} (skipped : previous + 1 < next) :
    ¬ registerAdvance true previous next := by
  simp [registerAdvance, Nat.ne_of_gt skipped]

theorem receipt_at_head {sameLog : Bool} {pos head : Nat} {time stamp : Int}
    (origin : receiptOrigin sameLog pos time head stamp) : pos = head ↔ time = stamp := by
  rcases origin.2.2 with ⟨h, t⟩ | ⟨h, t⟩
  · simp [h, t]
  · simp [Nat.ne_of_lt h, Int.ne_of_lt t]

def familySuccessor (stopped : Bool) (current next : Nat) : Prop :=
  stopped = false ∧ next = current + 1

def familyPublished (sequence : Nat) : Prop := 0 < sequence

def journalGeneration (base sequence turns : Nat) : Prop :=
  0 < base ∧ base ≤ sequence ∧ sequence ≤ base + turns

def journalLengths (checkpoint committed frame suffix : Nat) : Prop :=
  64 < checkpoint ∧ checkpoint ≤ frame + 64 ∧ checkpoint ≤ committed ∧ committed ≤ checkpoint + suffix

def fileCovers (length committed limit : Nat) : Prop :=
  committed ≤ length ∧ length ≤ limit

def sealedSize (size limit : Nat) : Prop := 0 < size ∧ size ≤ limit

def checkpointEnd (committed remaining checkpoint : Nat) : Prop :=
  checkpoint + remaining = committed

def replayComplete (remaining : Nat) (sameTail sameImage : Bool) : Prop :=
  remaining = 0 ∧ sameTail = true ∧ sameImage = true

def canExtend (rotating : Bool) (base sequence turns : Nat) : Prop :=
  rotating = false ∧ journalGeneration base sequence turns

def recordFits (payload overhead room : Nat) : Prop := payload + overhead ≤ room

def manifestSpace (room decoded : Nat) : Option Nat :=
  if decoded + 29 ≤ room then some (room - 29 - decoded) else none

theorem manifest_space_exact (room decoded left : Nat) :
    manifestSpace room decoded = some left ↔ left + decoded + 29 = room := by
  unfold manifestSpace
  split <;> simp <;> omega

def manifestExtent (low high ceiling : Nat) : Nat := min (low + high) ceiling

def manifestFits (extent : Option Nat) (limit : Nat) : Prop :=
  match extent with
  | some size => size ≤ limit
  | none => False

/-- A cached subtree and another record fit precisely when replay can charge
the record and still has room for that subtree. -/
theorem manifest_extension {limit ceiling : Nat} (bounded : limit < ceiling) (prior decoded : Nat) :
    manifestFits (some (manifestExtent prior (manifestExtent 29 decoded ceiling) ceiling)) limit ↔
      ∃ left, manifestSpace limit decoded = some left ∧ prior ≤ left := by
  have exactCost : manifestFits (some (manifestExtent prior (manifestExtent 29 decoded ceiling) ceiling)) limit ↔
      prior + 29 + decoded ≤ limit := by
    simp only [manifestFits, manifestExtent, Nat.min_def]
    (repeat' split) <;> omega
  simp only [exactCost, manifest_space_exact]
  constructor
  · intro fits
    exact ⟨limit - 29 - decoded, by omega, by omega⟩
  · rintro ⟨left, charged, fits⟩
    omega

def dropsRecord (edit : Bool) (encoded : Nat) : Prop := edit = true ∧ encoded = 0

theorem extended_marker {rotating : Bool} {base sequence turns checkpoint committed frame suffix room sealed : Nat}
    (extend : canExtend rotating base sequence turns)
    (prior : journalLengths checkpoint committed frame suffix)
    (remaining : room + committed = checkpoint + suffix)
    (fits : recordFits sealed 64 room) :
    rotating = false ∧ journalGeneration base sequence turns ∧
      journalLengths checkpoint (committed + sealed + 64) frame suffix ∧ committed < committed + sealed + 64 := by
  refine ⟨extend.1, extend.2, ?_⟩
  unfold journalLengths at prior ⊢
  unfold recordFits at fits
  omega

theorem selected_prefix {length committed limit checkpoint frame suffix remaining : Nat}
    (file : fileCovers length committed limit)
    (marker : journalLengths checkpoint committed frame suffix)
    (boundary : checkpointEnd committed remaining checkpoint) :
    sealedSize (checkpoint - 64) frame ∧ remaining ≤ suffix ∧
      length = checkpoint + remaining + (length - committed) := by
  unfold fileCovers at file
  unfold journalLengths at marker
  unfold checkpointEnd at boundary
  unfold sealedSize
  omega

theorem no_extra_committed_byte (n : Nat) (tail image : Bool) :
    ¬ replayComplete (n + 1) tail image := by
  simp [replayComplete]

def receiptDue (sequence base : Nat) (dated : Bool) : Prop :=
  sequence = base ∧ dated = false

def deltaExtent (used count length : Nat) : Prop :=
  0 < count ∧ used + count ≤ length

def literalMarker (count : Nat) : Option Nat :=
  if 0 < count then some 4294967295 else none

def deltaSource (offset count prior remaining : Nat) : Prop :=
  if offset = 4294967295 then deltaExtent 0 count remaining else deltaExtent offset count prior

theorem literal_source {count marker : Nat} (written : literalMarker count = some marker)
    (prior remaining : Nat) :
    deltaSource marker count prior remaining ↔ count ≤ remaining := by
  unfold literalMarker at written
  split at written
  · rename_i positive
    cases Option.some.inj written
    simp [deltaSource, deltaExtent, positive]
  · contradiction

theorem journal_receipt_at_base {base sequence turns : Nat} {dated : Bool}
    (generation : journalGeneration base sequence turns) (due : receiptDue sequence base dated) :
    familyPublished sequence ∧ sequence - base = 0 ∧ dated = false ∧ ¬ receiptDue sequence base true := by
  obtain ⟨rfl, rfl⟩ := due
  exact ⟨generation.1, Nat.sub_self _, rfl, fun again => Bool.noConfusion again.2⟩

theorem bounded_journal_replay {checkpoint committed frame suffix used count length : Nat}
    (bounds : journalLengths checkpoint committed frame suffix) (extent : deltaExtent used count length) :
    committed ≤ frame + 64 + suffix ∧ committed - checkpoint ≤ suffix ∧
      used < used + count ∧ used + count ≤ length := by
  unfold journalLengths at bounds
  unfold deltaExtent at extent
  omega

def familyRoster (members tokens live : Nat) : Prop := members = tokens ∧ tokens = live

def memberHead (sameDatabase : Bool) (recorded : Option Nat) (position : Nat) : Prop :=
  sameDatabase = true ∧ recorded = some position

def memberIdentity (sameKey : Bool) (born priorBirth : Nat) (sameRoot : Bool) : Prop :=
  sameKey = true ∧ born = priorBirth ∧ sameRoot = true

def memberMotion (prior position : Nat) (sameCut : Bool) : Prop :=
  prior < position ∨ (prior = position ∧ sameCut = true)

def publishedIssuer (current : Bool) (entry : Option (Bool × Bool)) : Prop :=
  current = true ∧ entry = some (true, true)

theorem stationary_member {sameDatabase sameKey sameRoot sameCut : Bool}
    {position born priorBirth : Nat} {recorded : Option Nat}
    (head : memberHead sameDatabase recorded position)
    (identity : memberIdentity sameKey born priorBirth sameRoot)
    (motion : memberMotion position position sameCut) :
    sameDatabase = true ∧ recorded = some position ∧ born = priorBirth ∧ sameRoot = true ∧
      publishedIssuer true (some (sameKey, sameCut)) ∧
      ¬ publishedIssuer false (some (sameKey, sameCut)) := by
  have cut := (Or.resolve_left motion (Nat.lt_irrefl _)).2
  exact ⟨head.1, head.2, identity.2.1, identity.2.2,
    ⟨rfl, by rw [identity.1, cut]⟩, fun h => Bool.noConfusion h.1⟩

/-- Every publishable generation passes the reopen sequence check.
An empty opening map implies an empty directory and an empty stream of members. -/
theorem family_checkpoint_bounds {stopped : Bool} {current next members tokens live : Nat}
    (turn : familySuccessor stopped current next) (roster : familyRoster members tokens live) :
    stopped = false ∧ familyPublished next ∧ (tokens = 0 ↔ members = 0 ∧ live = 0) := by
  obtain ⟨running, rfl⟩ := turn
  obtain ⟨rfl, rfl⟩ := roster
  exact ⟨running, Nat.succ_pos _, by simp⟩

theorem fenced_family_cannot_advance (current next : Nat) :
    ¬ familySuccessor true current next := by
  simp [familySuccessor]

/-- Physical publication preserves the complete interval admitted by the
last logical retention decision, including an oldest cut with no pin. -/
def captureReady (floor head capturedFloor capturedHead : Nat) : Prop :=
  floor = capturedFloor ∧ head = capturedHead

def retainedObservation {α : Type} (floor head : Nat) (image : Nat → α) (cut : Nat) : Option α :=
  if floor ≤ cut ∧ cut ≤ head then some (image cut) else none

theorem checkpoint_transparent {α : Type} {floor head capturedFloor capturedHead : Nat}
    {before restored : Nat → α} (captured : captureReady floor head capturedFloor capturedHead)
    (faithful : ∀ i, floor ≤ i → i ≤ head → before i = restored i) :
    retainedObservation floor head before = retainedObservation capturedFloor capturedHead restored := by
  rw [← captured.1, ← captured.2]
  funext i
  by_cases h : floor ≤ i ∧ i ≤ head
  · simp [retainedObservation, h, faithful i h.1 h.2]
  · simp [retainedObservation, h]

theorem capture_rejects_early_retirement {floor head later : Nat} (advanced : floor < later) :
    ¬ captureReady floor head later head := fun captured => Nat.ne_of_lt advanced captured.1

/-- A checkpoint covers a held prefix bounded by the previous root and
the accepted decision ordinal. The keeper must agree on the end. -/
def coversPrefix (previous captured accepted keeperEnd : Nat) : Prop :=
  previous ≤ captured ∧ captured ≤ accepted ∧ accepted = keeperEnd

/-- A mismatched identity supplies no end, even if its ordinal is correct. -/
def receiptThrough (observed : Option Nat) (through : Nat) : Prop :=
  observed = some through

theorem receipt_covers_prefix {previous captured accepted : Nat} {observed : Option Nat}
    (ordered : previous ≤ captured) (bounded : captured ≤ accepted)
    (receipt : receiptThrough observed accepted) :
    ∃ keeperEnd, observed = some keeperEnd ∧ coversPrefix previous captured accepted keeperEnd ∧
      ∀ other, receiptThrough observed other → other = accepted := by
  refine ⟨accepted, receipt, ⟨ordered, bounded, rfl⟩, ?_⟩
  intro other second
  exact Option.some.inj (Eq.trans (Eq.symm second) receipt)

theorem newly_covered {previous captured accepted keeperEnd : Nat}
    (ready : coversPrefix previous captured accepted keeperEnd) (number : Nat) :
    (previous < number ∧ number ≤ accepted) ↔
      (previous < number ∧ number ≤ captured) ∨ (captured < number ∧ number ≤ keeperEnd) := by
  unfold coversPrefix at ready
  omega

/-- An in-memory handle has no journal.
A directory-backed handle can serve only while its journal is live. -/
def canServe (stopped : Option Bool) : Prop :=
  stopped = none ∨ stopped = some false

theorem serve_after_turn (prior failed : Bool) :
    canServe (some (prior || failed)) ↔ prior = false ∧ failed = false := by
  cases prior <;> cases failed <;> simp [canServe]

def controlHeader (action kind : UInt8) (sameParent sameWitness : Bool) : Prop :=
  action = kind ∧ sameParent = true ∧ sameWitness = true

def registerBasis (sameDatabase sameWitness : Bool) (prior current : Nat) : Prop :=
  sameDatabase = true ∧ sameWitness = true ∧ prior = current

/-- Capturing a refused request's pin image requires its removal on the original head. -/
def refusedPinImage (armed remains sameDatabase : Bool) (head proposed : Nat)
    (sameParent : Bool) : Prop :=
  armed = true ∧ remains = false ∧ sameDatabase = true ∧ head = proposed ∧ sameParent = true

theorem refusal_capture_once {armed remains sameDatabase sameParent : Bool} {head proposed : Nat}
    (captured : refusedPinImage armed remains sameDatabase head proposed sameParent) :
    head = proposed ∧ ∀ next, ¬ refusedPinImage remains next sameDatabase head proposed sameParent := by
  obtain ⟨_, gone, _, fixed, _⟩ := captured
  refine ⟨fixed, ?_⟩
  simp [refusedPinImage, gone]

#print axioms refusal_capture_once

def advancedEntry (expectedParent : Bool) (time : Option Int) : Option Int :=
  if expectedParent then time else none

def registerHead (current : Nat) (position : Option Nat) : Nat := position.getD current

def firingPayload (changed trailing : Nat) : Prop := 0 < changed ∧ trailing = 0

def registerPayload (trailing : Nat) (snapshot prior : Option Int) : Prop :=
  trailing = 0 ∧ snapshot = prior

theorem payload_chain {a b : Nat} {first middle last : Option Int}
    (left : registerPayload a first middle) (right : registerPayload b middle last) :
    registerPayload (a + b) first last :=
  ⟨by rw [left.1, right.1], left.2.trans right.2⟩

/-- The smaller of the earliest hold and fork bounds the requested floor.
Neither can reopen a collected cut. -/
def collectionFloor (prior requested blocker : Nat) : Nat :=
  max prior (min requested blocker)

def forkClamps (floor requested hold fork : Nat) : Prop :=
  floor < requested ∧ fork < hold

theorem fork_is_binding (prior requested hold fork : Nat) :
    forkClamps (collectionFloor prior requested (min hold fork)) requested hold fork ↔
      prior < requested ∧ fork < requested ∧ fork < hold := by
  unfold forkClamps collectionFloor
  omega

def cursorAtFloor (started : Bool) (position : Option Nat) (floor : Nat) : Prop :=
  started = true ∧ position = some floor

def refreshOrdinal (held : Option Nat) (requested : Nat) (changed : Bool) : Prop :=
  changed = true ∧ held = some requested

/-- A sibling handle that has already advanced past a commit cannot reopen it.
At the same commit, a changed ordinal still needs validation. -/
theorem covered_cursor_refresh (current requested : Nat) (covered : requested ≤ current) :
    (refreshOrdinal (some current) requested true ↔ ¬ requested < current) ∧
      ¬ refreshOrdinal (some current) requested false := by
  simp [refreshOrdinal] <;> omega

#print axioms covered_cursor_refresh

def endFloorCommit (namesKeys allDone : Bool) : Prop :=
  namesKeys = true ∧ allDone = true

/-- Every cursor still inside the floor commit keeps its erased addresses readable. -/
theorem unfinished_cursor_keeps_floor {started done namesKeys allDone : Bool}
    {position : Option Nat} {floor : Nat}
    (completion : allDone = true → cursorAtFloor started position floor → done = true)
    (standing : cursorAtFloor started position floor) (unfinished : done = false) :
    ¬ endFloorCommit namesKeys allDone := by
  intro ended
  have finished := completion ended.2 standing
  simp [unfinished] at finished

#print axioms fork_is_binding
#print axioms unfinished_cursor_keeps_floor

/-- A remaining image has no deletion count.
Erased events and deletes without dependencies have count zero. -/
def rowEndStep (terminal : Bool) (position told : Nat) (units : Option Nat) : Option Bool :=
  match units with
  | none => none
  | some count => if position < told then some (terminal || count == 0) else none

def rowEnd (told : Nat) (terminal : Bool) : List (Nat × Option Nat) → Option Bool
  | [] => some terminal
  | (position, units) :: rest =>
    match rowEndStep terminal position told units with
    | none => none
    | some seen => rowEnd told seen rest

theorem row_end_exact (told : Nat) (terminal : Bool) (events : List (Nat × Option Nat)) :
    rowEnd told terminal events = some true ↔
      (∀ e ∈ events, e.1 < told ∧ e.2 ≠ none) ∧
      (terminal = true ∨ ∃ e ∈ events, e.2 = some 0) := by
  induction events generalizing terminal with
  | nil => simp [rowEnd]
  | cons event rest ih =>
    obtain ⟨position, units⟩ := event
    cases units with
    | none => simp [rowEnd, rowEndStep]
    | some count =>
      by_cases earlier : position < told
      · simp [rowEnd, rowEndStep, earlier, ih, or_assoc]
      · simp [rowEnd, rowEndStep, earlier]

#print axioms row_end_exact

def needsCollection (held recorded : Nat) : Prop := held < recorded

def restoredFloor (observed recorded : Nat) : Prop := observed = recorded

/-- A firing accounts for at least one slot, consumes its payload and cannot also be read as a different control. -/
theorem firing_cannot_change_kind {action firing other : UInt8} {sameParent sameWitness : Bool}
    {changed trailing : Nat}
    (header : controlHeader action firing sameParent sameWitness)
    (payload : firingPayload changed trailing) (different : other ≠ firing) :
    0 < changed ∧ trailing = 0 ∧ ¬ controlHeader action other sameParent sameWitness := by
  exact ⟨payload.1, payload.2, fun second => different (second.1.symm.trans header.1)⟩

def collectionAdmitted (observed recorded : Nat) (sameClamp : Bool) : Prop :=
  observed = recorded ∧ sameClamp = true

def advancesClock (prior : Option Int) (offered : Int) : Prop :=
  match prior with
  | none => True
  | some lower => lower < offered

def clockRecord (prior : Option Int) (offered : Int) : Option Int :=
  match prior with
  | none => some offered
  | some held => if held < offered then some offered else none

def clockRegister (snapshot : Option Int) (time : Int) : Prop :=
  snapshot = some time

theorem installed_clock_cannot_repeat {prior snapshot : Option Int} {offered time : Int}
    (record : clockRecord prior offered = some time)
    (register : clockRegister snapshot time) :
    advancesClock prior offered ∧ time = offered ∧ clockRecord snapshot offered = none := by
  unfold clockRegister at register
  subst snapshot
  cases prior with
  | none => simp [clockRecord] at record; subst time; simp [advancesClock, clockRecord]
  | some held =>
    by_cases newer : held < offered
    · simp [clockRecord, newer] at record
      subst time
      simp [advancesClock, clockRecord, newer]
    · simp [clockRecord, newer] at record

def clockWitness (lower ordered : Option Int) : Option Int :=
  match lower with
  | some bound => some bound
  | none => ordered

def expiryStamp (witness : Int) (ordered : Option Int) (stamp : Int) : Prop :=
  match ordered with
  | none => stamp = witness
  | some last => last < 9223372036854775807 ∧ stamp = max witness (last + 1)

/-- Every feasible assignment bounds the expiry stamp from above.
The physical witness remains the one presented by the sweep. -/
theorem expiry_stamp_is_least {witness last stamp other : Int}
    (plan : expiryStamp witness (some last) stamp)
    (observed : witness ≤ other) (advances : last < other) :
    witness ≤ stamp ∧ last < stamp ∧ stamp ≤ other ∧
      clockWitness (some witness) (some stamp) = some witness := by
  simp [expiryStamp] at plan
  simp [clockWitness]
  omega

/-- The window belongs to the host. Expiry compares the cut against a
witnessed lower bound in mathematical time, including before the epoch. -/
def windowElapsed (recorded lower : Int) (micros : Nat) : Prop :=
  recorded + (micros : Int) ≤ lower

/-- Input is the surviving history strictly above the retained floor. -/
def elapsedPrefix (lower : Int) (micros : Nat) : List (Option Int) → List (Option Int)
  | [] => []
  | none :: _ => []
  | some stamp :: tail =>
    if stamp + (micros : Int) ≤ lower then some stamp :: elapsedPrefix lower micros tail else []

theorem elapsed_prefix_safe (lower : Int) (micros : Nat) (cuts : List (Option Int)) :
    ∀ cut ∈ elapsedPrefix lower micros cuts,
      ∃ stamp, cut = some stamp ∧ windowElapsed stamp lower micros := by
  induction cuts with
  | nil => simp [elapsedPrefix]
  | cons head tail ih =>
    cases head with
    | none => simp [elapsedPrefix]
    | some stamp =>
      simp only [elapsedPrefix]
      split
      · rename_i eligible
        intro cut member
        rcases List.mem_cons.mp member with rfl | later
        · exact ⟨stamp, rfl, eligible⟩
        · exact ih cut later
      · simp

/-- Exactly the expired prefix is eligible. No suffix after a missing or
fresh cut can change the target, even if its stamps would qualify. -/
theorem elapsed_prefix_exact (lower : Int) (micros : Nat) (prior rest : List (Option Int))
    (eligible : ∀ cut ∈ prior, ∃ stamp, cut = some stamp ∧ windowElapsed stamp lower micros)
    (closed : elapsedPrefix lower micros rest = []) :
    elapsedPrefix lower micros (prior ++ rest) = prior := by
  induction prior with
  | nil => exact closed
  | cons head tail ih =>
    obtain ⟨stamp, rfl, elapsed⟩ := eligible head (by simp)
    have suffix := ih (fun cut h => eligible cut (List.mem_cons.mpr (.inr h)))
    unfold windowElapsed at elapsed
    simp [elapsedPrefix, elapsed, suffix]

theorem elapsed_monotone {stamp lower later : Int} {micros : Nat}
    (elapsed : windowElapsed stamp lower micros) (h : lower ≤ later) :
    windowElapsed stamp later micros := Int.le_trans elapsed h

def laterTime (prior : Option Int) (offered : Int) : Int :=
  match prior with
  | none => offered
  | some held => max held offered

def childStamp (inherited parent : Option Int) (stamp : Int) : Prop :=
  stamp = laterTime parent (match inherited with
    | none => 0
    | some held => held + 1)

/-- A branch above a retained cut cannot decrease the parent's order.
Adding its stamp to the family therefore gives that stamp in either visit order. -/
theorem child_dominates_parent {held parent stamp : Int}
    (birth : childStamp (some held) (some parent) stamp) :
    held < stamp ∧ parent ≤ stamp ∧
      laterTime (some parent) stamp = stamp ∧ laterTime (some stamp) parent = stamp := by
  simp [childStamp, laterTime] at birth
  simp [laterTime] <;> omega

def windowAdmits (stamp : Int) (opens : Option Int) : Prop :=
  match opens with
  | none => True
  | some start => start ≤ stamp

/-- A sibling may open a window without moving the physical witness.
At the exact endpoint admission no longer waits. -/
theorem sibling_order_at_opening {candidate start : Int} (early : candidate < start)
    (sibling lower : Int) :
    (windowAdmits (laterTime (some sibling) candidate) (some start) ↔ start ≤ sibling) ∧
      windowAdmits (laterTime (some start) candidate) (some start) ∧
      clockWitness (some lower) (some (laterTime (some sibling) candidate)) = some lower := by
  simp [windowAdmits, laterTime, clockWitness] <;> omega

/-- Folding a physical witness preserves the greatest offered lower bound.
Even an arbitrarily late assigned order cannot authorize expiry beyond it. -/
theorem physical_witness_after_order (prior : Option Int) (offered : Int) (ordered : Option Int) :
    let folded := laterTime prior offered
    clockWitness (some folded) ordered = some folded ∧ offered ≤ folded ∧
      ¬ advancesClock (some folded) offered ∧
      (advancesClock prior offered ↔ prior ≠ some folded) := by
  cases prior <;> simp [clockWitness, laterTime, advancesClock] <;> omega

theorem logical_witness_at_empty_order : clockWitness none none = none := rfl

/-- Replaying the same witness or an earlier one cannot retire more receipts. -/
theorem folded_clock_refuses_older {folded offered : Int} (older : offered ≤ folded) :
    ¬ advancesClock (some folded) offered := Int.not_lt.mpr older

theorem advanced_entry_has_parent (expected : Bool) (time : Option Int) (stamp : Int) :
    advancedEntry expected time = some stamp ↔ expected = true ∧ time = some stamp := by
  cases expected <;> simp [advancedEntry]

def head (previous : Option Nat) (checkpoint : Nat) : Nat :=
  max checkpoint (previous.getD 0)

/-- Replaying from an older checkpoint can encounter an earlier retained floor. -/
def registerFloor (retained recorded through : Nat) : Prop :=
  retained ≤ recorded ∧ recorded ≤ through

theorem restore_once {held recorded through observed : Nat}
    (bounded : registerFloor held recorded through)
    (collected : needsCollection held recorded → restoredFloor observed recorded) :
    let installed := if held < recorded then observed else held
    installed = recorded ∧ registerFloor installed recorded through ∧ ¬ needsCollection installed recorded := by
  unfold registerFloor at *
  unfold needsCollection restoredFloor at collected
  simp only [needsCollection]
  split <;> omega

/-- A stationary pin edit reopens under the same head and recorded floor. -/
theorem stationary_register_replays {sameDatabase sameWitness : Bool} {prior current retained through : Nat}
    (basis : registerBasis sameDatabase sameWitness prior current)
    (fits : registerFloor retained prior through) :
    registerFloor retained current (registerHead through none) := by
  rw [← basis.2.2]
  exact fits

def collectionFits (retained recorded requested through trailing : Nat) : Prop :=
  registerFloor retained recorded through ∧ requested ≤ through ∧ trailing = 0

theorem replay_keeps_recorded_floor {retained recorded requested through trailing observed : Nat}
    {sameClamp : Bool}
    (fits : collectionFits retained recorded requested through trailing)
    (admitted : collectionAdmitted observed recorded sameClamp) :
    retained ≤ observed ∧ observed ≤ through ∧ sameClamp = true ∧ trailing = 0 := by
  rw [admitted.1]
  exact ⟨fits.1.1, fits.1.2, admitted.2, fits.2.2⟩

/-- Every checkpoint with extra retained history admits the same collection bounds.
Its reconstruction target covers the recorded floor without passing the head. -/
theorem older_checkpoint_replays_collection {earlier retained recorded requested through trailing : Nat}
    (old : earlier ≤ retained)
    (fits : collectionFits retained recorded requested through trailing) :
    collectionFits earlier recorded requested through trailing ∧
      recorded ≤ max requested recorded ∧ max requested recorded ≤ through := by
  obtain ⟨⟨kept, bounded⟩, asked, consumed⟩ := fits
  exact ⟨⟨⟨Nat.le_trans old kept, bounded⟩, asked, consumed⟩,
    Nat.le_max_right _ _, Nat.max_le.mpr ⟨asked, bounded⟩⟩

theorem advance {previous : Option Nat} {number checkpoint : Nat}
    (valid : follows previous number checkpoint) :
    head (some number) checkpoint = head previous checkpoint + 1 := by
  cases previous <;> simp [follows, head] at * <;> omega

inductive Scan (checkpoint : Nat) : Option Nat → List Nat → Option Nat → Prop where
  | empty {previous} : Scan checkpoint previous [] previous
  | step {previous number rest last} :
      follows previous number checkpoint →
      Scan checkpoint (some number) rest last →
      Scan checkpoint previous (number :: rest) last

/-- Each suffix decision advances the sequence once, even when it leaves
the native database position unchanged. -/
theorem replay_count {checkpoint : Nat} {previous last : Option Nat} {frames : List Nat}
    (scan : Scan checkpoint previous frames last) :
    head last checkpoint = head previous checkpoint + frames.length := by
  induction scan with
  | empty => simp
  | @step previous number rest last valid _ ih =>
    rw [ih, advance valid, List.length_cons]
    omega

/-- The identities here are fresh allocations under the exclusive lock.
A turn is spent by deferral. Starting the next turn supersedes a lost one,
even when neither turn appends to the WAL. -/
def canDefer (active : Option Nat) (turn : Nat) (stopped pending : Bool) : Prop :=
  active = some turn ∧ stopped = false ∧ pending = false

theorem single_deferred_turn {active : Option Nat} {turn other : Nat} {stopped pending : Bool}
    (issued : canDefer active turn stopped pending) :
    (canDefer active other stopped pending ↔ other = turn) ∧
      ¬ canDefer none turn stopped pending := by
  obtain ⟨rfl, rfl, rfl⟩ := issued
  simp [canDefer, eq_comm]

/-- The selected checkpoint and its replay suffix jointly cover the
through position acknowledged by the keeper. -/
def inPrefix (checkpoint number : Nat) (frames : List Nat) : Prop :=
  covered number checkpoint ∨ number ∈ frames.filter (fun n => decide (checkpoint < n))

theorem prefix_contains {checkpoint number : Nat} {previous last : Option Nat} {frames : List Nat}
    (scan : Scan checkpoint previous frames last)
    (after : head previous checkpoint < number)
    (reached : number ≤ head last checkpoint) : number ∈ frames := by
  induction scan with
  | empty => exact False.elim (Nat.not_lt_of_ge reached after)
  | @step previous first rest last valid _ ih =>
    by_cases later : head (some first) checkpoint < number
    · exact List.mem_cons.mpr (.inr (ih later reached))
    · have here : number = first := by
        cases previous <;> simp [head, follows] at valid after later <;> omega
      exact List.mem_cons.mpr (.inl here)

theorem barrier_prefix {checkpoint through number : Nat} {last : Option Nat} {frames : List Nat}
    (scan : Scan checkpoint none frames last)
    (synced : number ≤ through) (survived : through ≤ head last checkpoint) :
    inPrefix checkpoint number frames := by
  by_cases captured : number ≤ checkpoint
  · exact .inl captured
  · have live := Nat.lt_of_not_ge captured
    exact .inr (List.mem_filter.mpr ⟨prefix_contains scan
      (by simpa [head] using live) (Nat.le_trans synced survived), decide_eq_true live⟩)

theorem collection_across_rotation {old new through keeperEnd number : Nat}
    {last : Option Nat} {suffix : List Nat}
    (ready : coversPrefix old new through keeperEnd)
    (applied : number ≤ through)
    (after : Scan new none suffix last)
    (survived : keeperEnd ≤ head last new) :
    inPrefix new number suffix :=
  barrier_prefix after (Nat.le_trans applied (Nat.le_of_eq ready.2.2)) survived

/-- A recorded page is issued as a unit after the exclusive writer barrier.
The prefix law assumes a valid recovered scan through the acknowledged number. -/
def publishAnswers {α : Type} (stopped grouped : Bool) (number : Nat)
    (synced : Option Nat) (batch : List α) : Option (List α) :=
  match synced with
  | none => none
  | some through =>
    if (stopped = false ∧ grouped = false) ∧ number ≤ through then some batch else none

theorem released_observations_survive {α : Type} {stopped grouped : Bool}
    {checkpoint through number : Nat} {last : Option Nat} {frames : List Nat} {page issued : List α}
    (released : publishAnswers stopped grouped number (some through) page = some issued)
    (scan : Scan checkpoint none frames last) (survived : through ≤ head last checkpoint) :
    issued = page ∧ permitsReply .direct grouped stopped ∧ inPrefix checkpoint number frames := by
  by_cases ok : (stopped = false ∧ grouped = false) ∧ number ≤ through
  · have eq : page = issued := by simpa [publishAnswers, ok] using released
    exact ⟨eq.symm, ok.1, barrier_prefix scan ok.2 survived⟩
  · simp [publishAnswers, ok] at released

namespace FamilyJournal

/- Authentication, file barriers and the exact slot named by the marker
are premises. The model starts at decoded spans. All copies refer to the
same predecessor record at the same manifest key. -/
inductive Span where
  | literal (bytes : List UInt8)
  | copy (start size : Nat)

def materialize (base : List UInt8) : List Span → List UInt8
  | [] => []
  | .literal bytes :: rest => bytes ++ materialize base rest
  | .copy start size :: rest => (base.drop start).take size ++ materialize base rest

/-- A source check rules out a short take. The output check charges exactly the bytes obtained. -/
theorem checked_span {base pending : List UInt8} {offset count used length : Nat}
    (source : deltaSource offset count base.length pending.length)
    (room : deltaExtent used count length) :
    let span := if offset = 4294967295 then Span.literal (pending.take count) else Span.copy offset count
    let bytes := materialize base [span]
    bytes.length = count ∧ used < used + bytes.length ∧ used + bytes.length ≤ length := by
  by_cases literal : offset = 4294967295 <;>
    simp [deltaSource, deltaExtent, literal, materialize] at source room ⊢ <;> omega

theorem moved_member (before member after fresh extra : List UInt8) :
    materialize (before ++ member ++ after)
      [.literal fresh, .copy before.length member.length, .literal extra] =
    fresh ++ member ++ extra := by
  simp [materialize, List.append_assoc]

/-- A key includes the record kind, member slot and cut. Each decoded
update is relative to that key alone. Missing and empty records differ. -/
inductive Edit where
  | reuse
  | remove
  | replace (spans : List Span)

abbrev Manifest := Nat → Option (List UInt8)

def patch (prior : Manifest) (edit : Nat → Edit) : Manifest := fun k =>
  match edit k with
  | .reuse => prior k
  | .remove => none
  | .replace spans => some (materialize ((prior k).getD []) spans)

def decodedEdit (encoded : Nat) (spans : List Span) : Edit :=
  if encoded = 0 then .remove else .replace spans

theorem absent_after_edit (prior : Manifest) (k encoded : Nat) (spans : List Span) :
    patch prior (fun _ => decodedEdit encoded spans) k = none ↔ dropsRecord true encoded := by
  by_cases h : encoded = 0 <;> simp [patch, decodedEdit, h, dropsRecord]

theorem empty_replacement (prior : Manifest) (k : Nat) :
    ¬ dropsRecord false 0 ∧ patch prior (fun _ => decodedEdit 4 []) k = some [] := by
  simp [dropsRecord, patch, decodedEdit, materialize]

theorem record_local {left right : Manifest} {edit : Nat → Edit} {k : Nat}
    (same : left k = right k) : patch left edit k = patch right edit k := by
  simp only [patch, same]

theorem intact_record {prior : Manifest} {edit : Nat → Edit} {k : Nat}
    (unchanged : edit k = .reuse) : patch prior edit k = prior k := by
  simp [patch, unchanged]

/-- Sparse updates need no census of unchanged keys. The producer owes
coverage of every difference and exact decoding at each reported key. -/
theorem sparse_changes_exact {prior intended : Manifest} {edit : Nat → Edit}
    (reported : List Nat)
    (coverage : ∀ k, prior k ≠ intended k → k ∈ reported)
    (untouched : ∀ k, k ∉ reported → edit k = .reuse)
    (decoded : ∀ k, k ∈ reported → patch prior edit k = intended k) :
    patch prior edit = intended := by
  funext k
  by_cases changed : k ∈ reported
  · exact decoded k changed
  · rw [intact_record (untouched k changed)]
    exact Classical.byContradiction fun differs => changed (coverage k differs)

structure Image where
  sequence : Nat
  records : Manifest

def turn (prior : Image) (change : Nat → Edit) : Image :=
  ⟨prior.sequence + 1, patch prior.records change⟩

def recover (base : Image) (frames : List (Nat → Edit)) : Image :=
  frames.foldl turn base

theorem consecutive (base : Image) (frames : List (Nat → Edit)) :
    (recover base frames).sequence = base.sequence + frames.length := by
  induction frames generalizing base with
  | nil => simp [recover]
  | cons change rest ih =>
    change (recover (turn base change) rest).sequence = _
    rw [ih, List.length_cons]
    simp only [turn]
    omega

/-- At each opening a fresh identity represents the selected generation.
Every existing member and the roster must name this predecessor. Birth
and retirement admission are separate premises of the caller. -/
structure Generation where
  opening : Nat
  sequence : Nat
  deriving DecidableEq

def followsGeneration (current roster : Generation) (existing : List Generation) : Prop :=
  roster = current ∧ ∀ prior ∈ existing, prior = current

theorem stale_member {current roster prior : Generation} {members : List Generation}
    (member : prior ∈ members)
    (stale : prior.opening ≠ current.opening ∨ prior.sequence < current.sequence) :
    ¬ followsGeneration current roster members := by
  intro valid
  have same := valid.2 prior member
  subst prior
  simp at stale

theorem stale_after_turn (opening : Nat) (base : Image) (change : Nat → Edit)
    (members : List Generation) :
    ¬ followsGeneration ⟨opening, (turn base change).sequence⟩ ⟨opening, base.sequence⟩ members := by
  intro h
  have impossible := congrArg Generation.sequence h.1
  change base.sequence = base.sequence + 1 at impossible
  omega

/-- Ignoring uncommitted bytes cannot extend a generation. Replacing the
selected prefix by its exact recovered image preserves every future turn. -/
theorem marker_and_compaction (base : Image)
    (committed abandoned future : List (Nat → Edit)) :
    recover base ((committed ++ abandoned).take committed.length ++ future) =
      recover (recover base committed) future := by
  rw [List.take_left]
  simp [recover, List.foldl_append]

/-- A receipt may follow only the selected replacement, once the previous
slot has disappeared and both directory operations have settled. -/
def date (base : Image) (change : Nat → Edit)
    (retired synced : Bool) (atBase alreadyDated : Bool) : Option Image :=
  if retired && synced && atBase && !alreadyDated
  then some ⟨base.sequence, patch base.records change⟩ else none

theorem receipt_barrier {base finalImage : Image} {change : Nat → Edit}
    {retired synced atBase alreadyDated : Bool}
    (recorded : date base change retired synced atBase alreadyDated = some finalImage) :
    retired = true ∧ synced = true ∧ atBase = true ∧ alreadyDated = false ∧
      finalImage.sequence = base.sequence := by
  unfold date at recorded
  split at recorded
  · rename_i ok
    cases Option.some.inj recorded
    cases retired <;> cases synced <;> cases atBase <;> cases alreadyDated <;> simp_all
  · contradiction

/-- Physical addresses count the base checkpoint, the optional receipt,
and every turn. Only turns advance the logical generation. -/
def nextOrdinal (base prior : Nat) (dated : Bool) : Nat :=
  prior - base + if dated then 3 else 2

theorem recorded_turn_address (base : Image) (dated : Bool)
    (committed abandoned : List (Nat → Edit)) :
    nextOrdinal base.sequence (recover base ((committed ++ abandoned).take committed.length)).sequence dated =
      committed.length + (if dated then 3 else 2) := by
  rw [List.take_left, consecutive]
  simp [nextOrdinal]

theorem stationary_receipt_changes_address {base finalImage : Image} {change : Nat → Edit}
    {retired synced atBase alreadyDated : Bool}
    (receipt : date base change retired synced atBase alreadyDated = some finalImage)
    (future : List (Nat → Edit)) :
    (recover finalImage future).sequence = (recover base future).sequence ∧
    nextOrdinal base.sequence (recover finalImage future).sequence true =
      nextOrdinal base.sequence (recover base future).sequence false + 1 := by
  have same := (receipt_barrier receipt).2.2.2.2
  rw [consecutive, consecutive, same]
  simp [nextOrdinal]

theorem recorded_address_unique {base prior other : Nat} {dated earlier : Bool}
    : (nextOrdinal base prior dated = nextOrdinal base other earlier ∧ prior = other) ↔
      (prior = other ∧ dated = earlier) := by
  cases dated <;> cases earlier <;> simp [nextOrdinal] <;> omega

/-- A register revision is a physical address, independent of the logical
sequence. The compare and publication happen in one exclusive turn. -/
def publishAgainst (observed : Nat) (current : Nat × Image) (candidate : Image) :
    Option (Nat × Image) :=
  if observed = current.1 then some (current.1 + 1, candidate) else none

theorem takeover_fences_stationary_writer (old : Nat) (selected candidate : Image) :
    publishAgainst old (old, selected) selected = some (old + 1, selected) ∧
    ∀ later : Nat, publishAgainst old (old + 1 + later, selected) candidate = none := by
  constructor
  · simp [publishAgainst]
  · intro later
    have stale : old ≠ old + 1 + later := by omega
    simp [publishAgainst, stale]

#print axioms takeover_fences_stationary_writer
#print axioms recorded_turn_address
#print axioms stationary_receipt_changes_address
#print axioms recorded_address_unique
#print axioms record_local
#print axioms intact_record
#print axioms stale_member
#print axioms stale_after_turn
#print axioms moved_member
#print axioms consecutive
#print axioms marker_and_compaction
#print axioms receipt_barrier

end FamilyJournal


namespace WriterRecovery

/-- A fence denotes all authenticated suspension fields, including its writer,
key and sealed cut. A receipt denotes all fields except the lift's own order
key. Distinct retry keys can repeat a lift without replacing it. -/
inductive Mode where
  | serving
  | held (fence : Nat)
  | lifted (fence receipt : Nat)
  deriving DecidableEq

structure Register where
  epoch : Nat
  through : Nat
  mode : Mode
  deriving DecidableEq

/-- The family directory supplies the exact birth of the named copy, live or
retired. The authenticated order supplies the displaced source. -/
structure Source where
  database : Nat
  position : Nat
  reading : Option Int
  deriving DecidableEq

def matchesCopy (source : Source) (copy : Option Source) : Bool :=
  decide (copy = none ∨ copy = some source)

inductive Decision where
  | suspend (epoch position fence : Nat)
  | resume (epoch position fence receipt : Nat)
  | keep (epoch fence cap : Nat) (source : Source) (copy : Option Source)
  | rewind (epoch marker fence cap : Nat) (source : Source) (copy : Option Source)

def step (r : Register) (d : Decision) : Option Register :=
  match d with
  | .suspend e p f =>
    match r.mode with
    | .held _ => none
    | .serving | .lifted _ _ =>
      if e = r.epoch ∧ r.through ≤ p then some ⟨e, p, .held f⟩ else none
  | .resume e p f a =>
    if r.mode = .held f ∧ e = r.epoch ∧ r.through ≤ p then some ⟨e + 1, p, .lifted f a⟩
    else if r = ⟨e + 1, p, .lifted f a⟩ then some r else none
  | .keep e f cap source copy =>
    if r.epoch = e ∧ r.mode = .held f ∧ r.through = cap ∧ cap = source.position ∧ matchesCopy source copy
    then some r else none
  | .rewind e p f cap source copy =>
    if r.epoch = e ∧ r.mode = .held f ∧ cap ≤ r.through ∧ r.through ≤ source.position ∧ cap < source.position ∧
        p = source.position + 1 ∧ matchesCopy source copy
    then some ⟨e + 1, p, .serving⟩ else none

structure Entry where
  key : Nat
  outcome : Decision

abbrev Ledger := Nat → Option Decision

/-- The order comes from the authenticated journal. The retained retry map
may enumerate entries in any order. -/
def reopen (saved : Ledger) (r : Register) : List Nat → Option Register
  | [] => some r
  | k :: ks => do
    let d ← saved k
    let next ← step r d
    reopen saved next ks

inductive Published : Register → List Entry → Register → Prop
  | nil (r : Register) : Published r [] r
  | cons {r next last : Register} {e : Entry} {es : List Entry} :
      step r e.outcome = some next → Published next es last → Published r (e :: es) last

/-- Exact coverage of the journal by the saved answers is sufficient for
recovery to reproduce every intermediate transition and the final standing. -/
theorem reopen_published {r last : Register} {entries : List Entry} (saved : Ledger)
    (committed : Published r entries last)
    (covers : ∀ e ∈ entries, saved e.key = some e.outcome) :
    reopen saved r (entries.map Entry.key) = some last := by
  induction committed with
  | nil => rfl
  | @cons r next last e es accepted _ ih =>
    have here := covers e (by simp)
    have rest := ih (fun x hx => covers x (by simp [hx]))
    simp [reopen, here, accepted, rest]

/-- Conversely no reopening under the same evidence can invent a turn. -/
theorem published_of_reopen {r last : Register} {entries : List Entry} (saved : Ledger)
    (covers : ∀ e ∈ entries, saved e.key = some e.outcome)
    (opened : reopen saved r (entries.map Entry.key) = some last) :
    Published r entries last := by
  induction entries generalizing r with
  | nil =>
    simp [reopen] at opened
    subst last
    exact .nil r
  | cons e es ih =>
    have here := covers e (by simp)
    cases accepted : step r e.outcome with
    | none => simp [reopen, here, accepted] at opened
    | some next =>
      exact .cons accepted (ih (r := next) (fun x hx => covers x (by simp [hx]))
        (by simpa [reopen, here, accepted] using opened))

theorem recovery_iff {r last : Register} {entries : List Entry} (saved : Ledger)
    (covers : ∀ e ∈ entries, saved e.key = some e.outcome) :
    reopen saved r (entries.map Entry.key) = some last ↔ Published r entries last :=
  ⟨published_of_reopen saved covers, fun h => reopen_published saved h covers⟩

theorem missing_refused (saved : Ledger) (r : Register) (k : Nat) (ks : List Nat)
    (missing : saved k = none) : reopen saved r (k :: ks) = none := by
  simp [reopen, missing]

theorem alias_keeps_writer (e p f a : Nat) :
    step ⟨e + 1, p, .lifted f a⟩ (.resume e p f a) = some ⟨e + 1, p, .lifted f a⟩ := by
  simp [step]

theorem rewind_retires_lift (e p f a : Nat) :
    step ⟨e + 1, p, .serving⟩ (.resume e p f a) = none := by
  simp [step]

/-- Even if an erase advanced the suspended member, the actual birth must
match the displaced head exactly. An older fence cannot stand in for it. -/
theorem rewind_copy_iff (e held f cap marker : Nat) (source birth : Source) :
    step ⟨e, held, .held f⟩ (.rewind e marker f cap source (some birth)) =
        some ⟨e + 1, marker, .serving⟩ ↔
      cap ≤ held ∧ held ≤ source.position ∧ cap < source.position ∧ marker = source.position + 1 ∧ birth = source := by
  simp [step, matchesCopy]

theorem advanced_head_cannot_stay_unchanged (e held f : Nat) (source : Source)
    (copy : Option Source) (advanced : held < source.position) :
    step ⟨e, held, .held f⟩ (.keep e f held source copy) = none := by
  simp [step, Nat.ne_of_lt advanced]

#print axioms rewind_copy_iff
#print axioms advanced_head_cannot_stay_unchanged
#print axioms recovery_iff
#print axioms missing_refused
#print axioms alias_keeps_writer
#print axioms rewind_retires_lift

end WriterRecovery

end RTDB.Recovery.EmbeddedWal
