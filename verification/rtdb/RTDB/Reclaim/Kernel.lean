import Std
import Logkeeper.WitnessedTime
import Logkeeper.Admission

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass D reclaim decision kernel (`rust/crates/reclaim`, d2aee7a227, d32114ef7d, 16e14987a5): the sequence laws.

The kernel's per-call contracts are owed in Verus on its pure functions (PROOF-TASKS.md, "Pass D reclaim decision
kernel"). This module states the laws whose meaning is a sequence of steps: certified coverage across a sequence of
cert-compactions, a dropped database's terminal retention hold lapsing over keeper-witnessed time across disposer
passes, and the loss-path disposal order. It models the kernel functions those laws run through, clause for clause.

Production correspondence (each clause is pinned by the named thin-shell rule). Since dx-wire the clause bodies live
in `reclaim/src/kernel_step.rs` over integers and booleans (`project_step`, `compact_through`, `removal_step`,
`claim_collectable_step`, `retention_hold_step`, `skips_coverage_step`, `disposal_step`, `lost_step`), the named rules
bind those bodies, and `shells/reclaim-kernel-step.json` binds each function below delegating to its step:
- `reclaim/src/evidence.rs`:
  - `CertifiedGenerations::project` is `project` (`shells/reverse-birth.json`, "uncertified generation ranges project
    to Unknown"). `certified_frames.range((after + 1)..=through).count()` is `countIn`; a `BTreeSet` holds each
    generation once, so its range count is the filtered length of `List.range' (after + 1) (through - after)`.
  - `CertifiedGenerations::compact` is `compact` (`shells/disposal-tombstone.json`, "cert-compact pins certified
    generations at any active RH hold floor"); `split_off(&(through + 1))` keeps the frames at or above `through + 1`.
  - `EndingKind`, `CheckedEnding::{lost, unsealed_fork}` are `EndingKind`, `Ending.lost`, `Ending.unsealedFork`
    (`shells/disposal-tombstone.json`, "only EndingKind::Dropped carries a retention hold and UnsealedFork requires end
    == inherited cut", "a declared loss without a successor constructs no CheckedEnding").
- `reclaim/src/removal.rs`: `decide_object_removal`'s guards in order are `decideRemoval`
  (`shells/reverse-birth.json`, "decide_object_removal deletes only when no kept root reaches the object and aborts on
  missing evidence"). Its reachability answer (`reach(..)?`), its retirement guard (`roots.holds_before`) and its claim
  guards are inputs here; their own contracts are the Verus half of the task.
- `reclaim/src/disposal.rs`: `retention_hold_active` is `retentionHoldActive`, `ending_skips_coverage` is
  `endingSkipsCoverage`, and `disposal_verdict` is `verdict` (`shells/disposal-tombstone.json`, "disposal_verdict
  enforces drop retention holds strictly on keeper-witnessed lower bounds", "every EndKind awaits its coverage
  before Retire, only Unborn and UnsealedFork skip it, and only a drop is excused",
  "disposal_verdict yields Gone only with complete swept evidence and no active holds", "disposal_verdict never reads a
  local clock"). `LineageEvidence::has_lineage_holds()` is the field `lineageHolds`; only
  `condemned::CondemnedSeries::decide` can name the private field of a `CondemnedSeries`, and its Verus contract forms one
  exactly where the kernel step answers `Gone`.
- `reclaim/src/due.rs`: `due_items` is `dueItems` (`shells/disposal-tombstone.json`, "RH hold never defers erasure and
  attaches hold deadlines only to Dropped endings"); its per-issuer earliest erase list, which reads only
  `owed_erases`, is the input `erases`.
- `Collector::drive_disposal` and `Reclamation::admit_loss` record retirement before writing a tombstone.
  `collect_after_head` may finish the tombstone after a crash.
  `Run.written` tracks entry into either recorded state, not adjacency of the two writes.

Databases are naturals, times integers, positions and generations naturals.
-/

namespace RTDB.Reclaim.Kernel

abbrev Db := Nat
abbrev Time := Int

/-! ## Evidence values -/

/-- `Coverage`. -/
inductive Coverage where
  | known
  | unknown
  deriving DecidableEq

def coverageKnown : Coverage → Bool
  | .known => true
  | .unknown => false

/-- `CertifiedGenerations`: generations at or below `certifiedPrefix` were folded by cert-compact; `frames` holds the
generations certified one by one. -/
structure Certified where
  certifiedPrefix : Nat
  frames : Nat → Bool

/-- `certified_frames.range((after + 1)..=through).count()`. -/
def countIn (frames : Nat → Bool) (after through : Nat) : Nat :=
  ((List.range' (after + 1) (through - after)).filter frames).length

/-- `CertifiedGenerations::project(after, through)`. -/
def project (c : Certified) (after through : Nat) : Coverage :=
  if after < c.certifiedPrefix ∨ through < after then .unknown
  else if after = through then .known
  else if countIn c.frames after through = through - after then .known
  else .unknown

def compactFloor (retainedFrom : Nat) (pin : Option Nat) : Nat :=
  match pin with
  | some p => min retainedFrom p
  | none => retainedFrom

/-- `floor.saturating_sub(1).min(punctured_through).min(settled_through)`. -/
def compactThrough (retainedFrom puncturedThrough settledThrough : Nat) (pin : Option Nat) : Nat :=
  min (min (compactFloor retainedFrom pin - 1) puncturedThrough) settledThrough

/-- `CertifiedGenerations::compact(retained_from, punctured_through, settled_through, rh_hold_pin)`. -/
def compact (c : Certified) (retainedFrom puncturedThrough settledThrough : Nat) (pin : Option Nat) : Certified :=
  if compactThrough retainedFrom puncturedThrough settledThrough pin ≤ c.certifiedPrefix then c
  else
    { certifiedPrefix := compactThrough retainedFrom puncturedThrough settledThrough pin
      frames := fun g => c.frames g && decide (compactThrough retainedFrom puncturedThrough settledThrough pin + 1 ≤ g) }

/-! The keeper witness is `Logkeeper.WitnessedTime.Witness`: `disposal.rs`'s `Option<Witness>` is its floor
(`lower`) and ceiling (`upper`), and no witness is `⟨none, none⟩`. A hold lapses only by `Witness.passed`
(`logkeeper_law::witness_passed`, judged at the floor); this module has no lapse of its own. -/

open Logkeeper.WitnessedTime (Witness)

/-- `EndingKind`. -/
inductive EndingKind where
  | dropped (retainUntil : Option Time)
  | lost (successor : Db)
  | unborn
  | unsealedFork (inheritedCut : Nat)
  deriving DecidableEq

/-- `CheckedEnding`. -/
structure Ending where
  database : Db
  endPosition : Nat
  kind : EndingKind
  deriving DecidableEq

/-- `CheckedEnding::lost`: `let successor = successor?;`. -/
def Ending.lost (database : Db) (endPosition : Nat) (successor : Option Db) : Option Ending :=
  match successor with
  | some s => some ⟨database, endPosition, .lost s⟩
  | none => none

/-- `CheckedEnding::unsealed_fork`. -/
def Ending.unsealedFork (database : Db) (endPosition inheritedCut : Nat) : Option Ending :=
  if endPosition = inheritedCut then some ⟨database, endPosition, .unsealedFork inheritedCut⟩ else none

def isLost : EndingKind → Bool
  | .lost _ => true
  | _ => false

/-! ## Removal -/

/-- The `KeepReason`s `decide_object_removal` returns. -/
inductive KeepReason where
  | unknownCoverage
  | unsettledRetirement
  | reachableBy (reader : Db)
  | liveClaim
  deriving DecidableEq

/-- `RemovalDecision`. -/
inductive Removal where
  | keep (reason : KeepReason)
  | delete
  deriving DecidableEq

/-- `decide_object_removal`'s guards in order. `unsettled` is `retirement_at` with `roots.holds_before`, `reached` is
`reach(..)` (an error is `MissingEvidence`), `unrootedTail` is `claims.unrooted_tail.contains(key)` and `liveClaim` is
some claim on the object that `claim_collectable` does not release. -/
def decideRemoval {Missing : Type} (coverage : Coverage) (unsettled : Bool) (reached : Except Missing (Option Db))
    (unrootedTail liveClaim : Bool) : Except Missing Removal :=
  match coverage with
  | .unknown => .ok (.keep .unknownCoverage)
  | .known =>
    if unsettled then .ok (.keep .unsettledRetirement)
    else
      match reached with
      | .error m => .error m
      | .ok (some reader) => .ok (.keep (.reachableBy reader))
      | .ok none => if unrootedTail || liveClaim then .ok (.keep .liveClaim) else .ok .delete

/-! ## Disposal -/

/-- `AwaitReason`, the variants `disposal_verdict` returns. -/
inductive AwaitReason where
  | uncertifiedCoverage
  | successorUnrooted (successor : Db)
  | retentionHeld (deadline : Time)
  | forkStagingActive
  | lineageHoldsRemain
  | holdInstanceStands
  deriving DecidableEq

/-- `FinalRetirementPlan`. -/
structure Plan where
  database : Db
  includeRootObjects : Bool
  parentForTombstone : Option (Option Db)
  deriving DecidableEq

/-- `DisposalVerdict`; `gone d` carries the database of its `CondemnedSeries`. -/
inductive Verdict where
  | await (reason : AwaitReason)
  | recordUnread (database : Db)
  | retire (plan : Plan)
  | sweep
  | gone (database : Db)
  deriving DecidableEq

/-- `kernel_step::FamilyReaders`: who else of the fork family can still read. -/
inductive FamilyReaders where
  | unknown
  | nobody
  | living
  deriving DecidableEq

/-- `kernel_step::LaterHolds`: whether a hold acknowledged after the decision in a drop's order can cover the database.
The value for a disposal that was already admitted is left out: `later_holds_step` never answers it. -/
inductive LaterHolds where
  | possible
  | closedBeforeOrder
  | branchEndedFirst
  | originalDroppedFirst
  deriving DecidableEq

/-- `kernel_step::EndedBranch`: the branch that the order says had ended, and the database that recorded the end. -/
structure EndedBranch where
  branch : Db
  original : Db

/-- `kernel_step::HoldRuling`: which read of which list of holds a decision rests on. -/
inductive HoldRuling where
  | noneStands (ledger : Db) (position : Nat)
  | released (statement : Nat)
  deriving DecidableEq

/-- `kernel_step::DroppedOriginal`: the recorded drop of the database that a branch was forked from. -/
structure DroppedOriginal where
  database : Db
  founder : Option Db
  parent : Option Db
  ruling : HoldRuling
  writerEpoch : Option Nat
  fence : Option Nat

/-- `kernel_step::HoldOrigin`. -/
structure HoldOrigin where
  database : Db
  founder : Option Db
  parent : Option Db
  ended : Option EndedBranch
  /-- The writer epoch that the order names. -/
  writerEpoch : Option Nat
  ruling : Option HoldRuling
  original : Option DroppedOriginal

/-- `original_dropped_first`: whether the drop of the original settles the order of its branch. -/
def originalDroppedFirst (parent founder : Db) (ruling : HoldRuling) (original : DroppedOriginal) : Bool :=
  decide (original.database = parent ∧ founder = parent ∧ original.founder = some parent ∧ original.parent = none ∧
    original.writerEpoch.isSome = true ∧ original.fence.isSome = true ∧ ruling = original.ruling)

/-- `later_holds_step`: the one decision that the hold decision of a drop's order is still true. -/
def laterHolds (o : HoldOrigin) : LaterHolds :=
  match o.ended, o.parent, o.founder, o.writerEpoch with
  | some ended, some parent, _, _ =>
    if ended.branch = o.database ∧ ended.original = parent then .branchEndedFirst else .possible
  | none, none, some founder, some _ => if founder = o.database then .closedBeforeOrder else .possible
  | none, some parent, some founder, some _ =>
    match o.ruling, o.original with
    | some ruling, some original =>
      if originalDroppedFirst parent founder ruling original = true then .originalDroppedFirst else .possible
    | _, _ => .possible
  | _, _, _, _ => .possible

/-- `drop_writer_step`: whether the writer epoch that a drop's order names still stands. `current` is the epoch of the head, and
`suspended` the one that its suspension froze. `barred` says that nothing can suspend the head. -/
def dropWriter (named current : Nat) (suspended : Option Nat) (barred : Bool) : Bool :=
  suspended == some named || (barred && named == current)

/-- `drop_fence_step`: whether a hold decision was taken over the suspension that stands. `told` is the fence that the decision
carries, `read` where the holds were read if that was the dropped database, and `fence` the one that the suspension keeps. -/
def dropFence (told read fence : Option Nat) (barred : Bool) : Bool :=
  match told, fence, read with
  | none, _, _ => barred
  | some _, none, _ => false
  | some told, some fence, none => told == fence
  | some told, some fence, some read => told == fence && decide (told ≤ read)

/-- `kernel_step::SuspendWriter`. -/
inductive SuspendWriter where
  | frozen
  | newer
  | retired
  deriving DecidableEq

/-- `suspend_writer_step`: whether a suspension may name an epoch over a head at `current`, after a resume retired every epoch
through `retired`. -/
def suspendWriter (named current retired : Nat) : SuspendWriter :=
  if named ≤ retired then .retired else if current < named then .newer else .frozen

/-- `kernel_step::UnreadFacts`: what was established about a range that nothing certifies. -/
structure Unread where
  recorded : Bool
  noHold : Bool
  holdCurrent : Bool
  readers : FamilyReaders
  accounted : Bool
  deriving DecidableEq

inductive UnreadStep where
  | keep
  | record
  | excused
  deriving DecidableEq

/-- `unread_step`: the one decision that an uncertified range no longer keeps a dropped database. -/
def unreadStep (dropped staging : Bool) (u : Unread) : UnreadStep :=
  if !dropped || !u.noHold || !u.holdCurrent || staging then .keep
  else
    match u.readers with
    | .unknown => .keep
    | .nobody | .living => if !u.accounted then .keep else if u.recorded then .excused else .record

/-- `kernel_step::OwedFacts`: what is known, before the masking mark closes, about the erase an ended log may still owe. -/
structure Owed where
  readers : FamilyReaders
  masked : Bool
  published : Bool
  openedClear : Bool
  impossible : Bool
  recorded : Bool
  deriving DecidableEq

inductive OwedStep where
  | close
  | record
  | wait
  deriving DecidableEq

/-- `owed_step`: the one decision that the masking mark of an ended database closes. -/
def owedStep (o : Owed) : OwedStep :=
  if o.readers = .nobody ∨ o.masked = false ∨ o.published = true ∨ o.openedClear = true then .close
  else if o.impossible = false ∨ o.readers = .unknown then .wait
  else if o.recorded then .close else .record

/-- `DisposalEvidence`, with `lineage.parent` as `parent` and `lineage.has_lineage_holds()` as `lineageHolds`. -/
structure Evidence where
  ending : Ending
  witness : Witness
  lineageDestroyed : Bool
  successorRootedOrEnded : Bool
  coverage : Coverage
  hasRootObjects : Bool
  hasRootRegister : Bool
  hasFinalRetirement : Bool
  tombstone : Bool
  hasForkStagingWriters : Bool
  parent : Option Db
  lineageHolds : Bool
  inventoryEmpty : Bool
  issuedInstance : Bool := false
  unread : Unread := ⟨false, false, false, .unknown, false⟩
  deriving DecidableEq

/-- `retention_hold_active`: the drop's hold, released by a tombstone, a destroyed lineage, or the keeper witness
having passed its deadline (`Witness.passed`). -/
def retentionHoldActive (ending : Ending) (tombstonePresent lineageDestroyed : Bool) (witness : Witness) :
    Option Time :=
  match ending.kind with
  | .dropped (some deadline) =>
    if tombstonePresent || lineageDestroyed || witness.passed deadline then none else some deadline
  | _ => none

/-- `ending_skips_coverage`. -/
def endingSkipsCoverage (ending : Ending) : Bool :=
  match ending.kind with
  | .unborn => true
  | .unsealedFork inheritedCut => decide (ending.endPosition = inheritedCut)
  | .dropped _ => false
  | .lost _ => false

/-- The storage driver has completed all three listings, including unsettled admissions.
The executor retains their classes for deletion. Only this observation crosses into the verdict. -/
def inventoryEmpty {α : Type} (objects progress ledger : List α) : Bool :=
  objects.isEmpty && progress.isEmpty && ledger.isEmpty

def admitted (e : Evidence) : Bool := e.tombstone || e.hasFinalRetirement

def isDropped : EndingKind → Bool
  | .dropped _ => true
  | _ => false

def unreadOf (e : Evidence) : UnreadStep := unreadStep (isDropped e.ending.kind) e.hasForkStagingWriters e.unread

/-- `coverage_settled`: certified, nothing of its own to certify, or an excused unread range. -/
def coverageSettled (e : Evidence) : Bool :=
  coverageKnown e.coverage || endingSkipsCoverage e.ending || decide (unreadOf e = .excused)

/-- The `swept` conjunction of `disposal_verdict`. -/
def swept (e : Evidence) : Bool :=
  e.tombstone && coverageSettled e
    && !e.hasRootObjects && !e.hasRootRegister && !e.lineageHolds && e.inventoryEmpty

/-- `if let EndingKind::Lost { successor } = kind && !successor_rooted_or_ended`. -/
def successorWait (e : Evidence) : Option Db :=
  match e.ending.kind with
  | .lost s => if e.hasFinalRetirement || e.successorRootedOrEnded then none else some s
  | _ => none

/-- A recorded loss already took its roots and cleared its successor gate. -/
def initialLoss (e : Evidence) : Bool := !e.hasFinalRetirement && isLost e.ending.kind

def retireStep (e : Evidence) : Verdict :=
  match successorWait e with
  | some s => .await (.successorUnrooted s)
  | none =>
    if !coverageSettled e then
      if unreadOf e = .record then .recordUnread e.ending.database else .await .uncertifiedCoverage
    else
      .retire
        { database := e.ending.database
          includeRootObjects := initialLoss e
          parentForTombstone := if initialLoss e && e.lineageHolds then none else some e.parent }

/-- `disposal_verdict` over a hold judgement; production's is `retentionHoldActive` on the keeper witness. -/
def verdictWith (hold : Evidence → Option Time) (e : Evidence) : Verdict :=
  match hold e with
  | some deadline => .await (.retentionHeld deadline)
  | none =>
    if admitted e && e.hasForkStagingWriters then .await .forkStagingActive
    else if e.issuedInstance then .await .holdInstanceStands
    else if !e.tombstone then
      if e.hasFinalRetirement && e.lineageHolds then .await .lineageHoldsRemain
      else retireStep e
    else if swept e then .gone e.ending.database
    else .sweep

def witnessedHold (e : Evidence) : Option Time :=
  retentionHoldActive e.ending (admitted e) e.lineageDestroyed e.witness

/-- `disposal_verdict`. -/
def verdict (e : Evidence) : Verdict := verdictWith witnessedHold e

/-! ## Due items -/

/-- `DueItem`. -/
inductive DueItem where
  | erase (issuer : Db) (due : Time)
  | collect (database : Db)
  | dispose (database : Db) (due : Option Time)
  deriving DecidableEq

/-- The `Dispose` item's due time. -/
def disposeDue : EndingKind → Option Time
  | .dropped retainUntil => retainUntil
  | _ => none

/-- `due_items`; `erases` is its per-issuer earliest erase list, computed from `owed_erases` alone. -/
def dueItems (database : Db) (erases : List DueItem) (collectionPending : Bool) (ending : Option Ending)
    (disposalRemaining : Bool) : List DueItem :=
  erases ++ (if collectionPending then [.collect database] else [])
    ++ (match ending with
        | some e => if disposalRemaining then [.dispose database (disposeDue e.kind)] else []
        | none => [])

/-! ## Obligation 4: Unknown is Keep -/

theorem filter_length_eq_length_iff {f : Nat → Bool} (l : List Nat) :
    (l.filter f).length = l.length ↔ ∀ g, g ∈ l → f g = true := by
  induction l with
  | nil => simp
  | cons a l ih =>
    have hlen : (l.filter f).length ≤ l.length := List.length_filter_le ..
    cases hf : f a with
    | true =>
      simp [List.filter_cons, hf, ih]
    | false =>
      constructor
      · intro h
        simp [List.filter_cons, hf] at h <;> omega
      · intro h
        have ha := h a (by simp)
        rw [hf] at ha
        cases ha

/-- A range projects to `Known` exactly when it starts at or above the certified prefix, is not inverted, and every
generation in `(after, through]` is certified. -/
theorem project_known_iff (c : Certified) (after through : Nat) :
    project c after through = .known ↔
      c.certifiedPrefix ≤ after ∧ after ≤ through ∧ ∀ g, after < g → g ≤ through → c.frames g = true := by
  unfold project
  by_cases hb : after < c.certifiedPrefix ∨ through < after
  · rw [ite_eq_left hb]
    constructor
    · intro h
      cases h
    · intro ⟨h1, h2, _⟩
      exfalso
      omega
  · rw [ite_eq_right hb]
    by_cases he : after = through
    · rw [ite_eq_left he]
      subst he
      constructor
      · intro _
        refine ⟨by omega, Nat.le_refl _, ?_⟩
        intro g h1 h2
        exfalso
        omega
      · intro _
        rfl
    · rw [ite_eq_right he]
      have hc := filter_length_eq_length_iff (f := c.frames) (List.range' (after + 1) (through - after))
      rw [List.length_range'] at hc
      unfold countIn
      by_cases hk : ((List.range' (after + 1) (through - after)).filter c.frames).length = through - after
      · rw [ite_eq_left hk]
        have hall := hc.mp hk
        constructor
        · intro _
          refine ⟨by omega, by omega, ?_⟩
          intro g h1 h2
          apply hall
          rw [List.mem_range'_1]
          omega
        · intro _
          rfl
      · rw [ite_eq_right hk]
        constructor
        · intro h
          cases h
        · intro ⟨_, _, hf⟩
          exfalso
          apply hk
          apply hc.mpr
          intro g hg
          rw [List.mem_range'_1] at hg
          exact hf g (by omega) (by omega)

/-- A verified opening advances the cursor by exactly one position. -/
def opensFrom (next : Nat) : List Nat → Option Nat
  | [] => some next
  | p :: rest => if p = next then opensFrom (next + 1) rest else none

theorem opened_positions (opened : List Nat) (first stop g : Nat)
    (walk : opensFrom first opened = some stop) (lo : first ≤ g) (hi : g < stop) : g ∈ opened := by
  induction opened generalizing first with
  | nil =>
    simp [opensFrom] at walk
    omega
  | cons p rest ih =>
    simp only [opensFrom] at walk
    split at walk
    · rename_i eq
      by_cases here : g = p
      · exact List.mem_cons.mpr (.inl here)
      · exact List.mem_cons.mpr (.inr (ih (first + 1) walk (by omega)))
    · cases walk

/-- The checked tail only discharges its own interval.
Every earlier generation above the compacted prefix still needs stored evidence. -/
theorem held_tail_coverage (c : Certified) (first last : Nat) (opened : List Nat)
    (walk : opensFrom first opened = some (last + 1))
    (prior : project c c.certifiedPrefix (max c.certifiedPrefix (first - 1)) = .known)
    (g : Nat) (lo : c.certifiedPrefix < g) (hi : g ≤ last) : c.frames g = true ∨ g ∈ opened := by
  by_cases tail : first ≤ g
  · exact .inr (opened_positions opened first (last + 1) g walk tail (by omega))
  · exact .inl (((project_known_iff _ _ _).mp prior).2.2 g lo (by omega))

example : opensFrom 4 [4, 6] = none := by decide
example : opensFrom 4 [4, 4, 5] = none := by decide

theorem a_gap_projects_unknown {c : Certified} {after through g : Nat}
    (h1 : after < g) (h2 : g ≤ through) (gap : c.frames g = false) : project c after through = .unknown := by
  cases hp : project c after through with
  | unknown => rfl
  | known =>
    have hk := ((project_known_iff c after through).mp hp).2.2 g h1 h2
    rw [gap] at hk
    cases hk

/-- Even a complete opened tail cannot fill a missing predecessor. -/
theorem held_tail_missing_predecessor {c : Certified} {first g : Nat}
    (lo : c.certifiedPrefix < g) (before : g < first) (gap : c.frames g = false) :
    project c c.certifiedPrefix (max c.certifiedPrefix (first - 1)) = .unknown :=
  a_gap_projects_unknown lo (by omega) gap

theorem a_range_below_the_certified_prefix_projects_unknown {c : Certified} {after through : Nat}
    (h : after < c.certifiedPrefix) : project c after through = .unknown := by
  unfold project
  rw [ite_eq_left (Or.inl h)]

theorem an_inverted_range_projects_unknown {c : Certified} {after through : Nat}
    (h : through < after) : project c after through = .unknown := by
  unfold project
  rw [ite_eq_left (Or.inr h)]

/-- `Coverage::Unknown => Keep(UnknownCoverage)`, whatever the rest of the evidence says, including evidence that is
missing. -/
theorem unknown_coverage_is_kept {Missing : Type} (unsettled : Bool) (reached : Except Missing (Option Db))
    (unrootedTail liveClaim : Bool) :
    decideRemoval .unknown unsettled reached unrootedTail liveClaim = .ok (.keep .unknownCoverage) := rfl

/-- A deleted object's range was certified in full: every generation of `(after, through]` is certified, and the range
neither starts below the certified prefix nor is inverted. -/
theorem a_deleted_object_had_every_generation_certified {Missing : Type} {c : Certified} {after through : Nat}
    {unsettled : Bool} {reached : Except Missing (Option Db)} {unrootedTail liveClaim : Bool}
    (h : decideRemoval (project c after through) unsettled reached unrootedTail liveClaim = .ok .delete) :
    c.certifiedPrefix ≤ after ∧ after ≤ through ∧ ∀ g, after < g → g ≤ through → c.frames g = true := by
  cases hp : project c after through with
  | known => exact (project_known_iff c after through).mp hp
  | unknown =>
    rw [hp] at h
    simp [decideRemoval] at h

/-- With known coverage, `Delete` only when the retirement is settled, reachability evidence was complete and found no
reader, and no claim protects the object. -/
theorem a_deletion_is_settled_unreached_and_unclaimed {Missing : Type} {coverage : Coverage} {unsettled : Bool}
    {reached : Except Missing (Option Db)} {unrootedTail liveClaim : Bool}
    (h : decideRemoval coverage unsettled reached unrootedTail liveClaim = .ok .delete) :
    coverage = .known ∧ unsettled = false ∧ reached = .ok none ∧ unrootedTail = false ∧ liveClaim = false := by
  cases coverage with
  | unknown => simp [decideRemoval] at h
  | known =>
    cases hu : unsettled with
    | true =>
      simp [decideRemoval, hu] at h
    | false =>
      cases reached with
      | error m =>
        simp [decideRemoval, hu] at h
      | ok r =>
        cases r with
        | some reader =>
          simp [decideRemoval, hu] at h
        | none =>
          cases ht : unrootedTail <;> cases hl : liveClaim <;> simp [decideRemoval, hu, ht, hl] at h ⊢

/-! ## Obligation 6: cert-compact keeps a held floor certified, across every compaction -/

theorem compact_through_below_pin (retainedFrom puncturedThrough settledThrough p : Nat) :
    compactThrough retainedFrom puncturedThrough settledThrough (some p) ≤ p - 1 := by
  simp only [compactThrough, compactFloor]
  omega

/-- While an RH hold pins cert-compact at `p`, a compaction keeps `(p, through]` `Known` if it was. -/
theorem a_held_floor_stays_known_through_compaction {c : Certified} {p through : Nat}
    (retainedFrom puncturedThrough settledThrough : Nat) (h : project c p through = .known) :
    project (compact c retainedFrom puncturedThrough settledThrough (some p)) p through = .known := by
  rw [project_known_iff] at h ⊢
  obtain ⟨h1, h2, h3⟩ := h
  have hb := compact_through_below_pin retainedFrom puncturedThrough settledThrough p
  unfold compact
  by_cases hle : compactThrough retainedFrom puncturedThrough settledThrough (some p) ≤ c.certifiedPrefix
  · rw [ite_eq_left hle]
    exact ⟨h1, h2, h3⟩
  · rw [ite_eq_right hle]
    refine ⟨?_, h2, ?_⟩
    · show compactThrough retainedFrom puncturedThrough settledThrough (some p) ≤ p
      omega
    intro g hg1 hg2
    show (c.frames g && decide (compactThrough retainedFrom puncturedThrough settledThrough (some p) + 1 ≤ g)) = true
    rw [h3 g hg1 hg2, Bool.true_and, decide_eq_true_eq]
    omega

/-- A sequence of cert-compactions, each `(retained_from, punctured_through, settled_through, rh_hold_pin)`. -/
def compactAll (c : Certified) : List (Nat × Nat × Nat × Option Nat) → Certified
  | [] => c
  | (r, pu, st, pin) :: rest => compactAll (compact c r pu st pin) rest

/-- However many compactions run while the hold pins `p`, `(p, through]` stays `Known`. -/
theorem a_held_floor_stays_known_through_every_compaction {p through : Nat} :
    ∀ (steps : List (Nat × Nat × Nat × Option Nat)) (c : Certified),
      (∀ step, step ∈ steps → step.2.2.2 = some p) → project c p through = .known →
        project (compactAll c steps) p through = .known := by
  intro steps
  induction steps with
  | nil =>
    intro c _ h
    exact h
  | cons step rest ih =>
    intro c pins h
    obtain ⟨r, pu, st, pin⟩ := step
    have hpin : pin = some p := pins (r, pu, st, pin) (by simp)
    subst hpin
    exact ih (compact c r pu st (some p)) (fun s hs => pins s (by simp [hs]))
      (a_held_floor_stays_known_through_compaction r pu st h)

/-! ## Obligation 6: the RH hold -/

/-- An active hold belongs to a dropped database with a retention deadline, no tombstone, no destroyed lineage and no
keeper witness whose lower bound has reached the deadline. -/
theorem a_hold_is_dropped_only_and_unlapsed {ending : Ending} {tombstonePresent lineageDestroyed : Bool}
    {witness : Witness} {deadline : Time}
    (h : retentionHoldActive ending tombstonePresent lineageDestroyed witness = some deadline) :
    ending.kind = .dropped (some deadline) ∧ tombstonePresent = false ∧ lineageDestroyed = false ∧
      witness.passed deadline = false := by
  cases hk : ending.kind with
  | lost s => simp [retentionHoldActive, hk] at h
  | unborn => simp [retentionHoldActive, hk] at h
  | unsealedFork cut => simp [retentionHoldActive, hk] at h
  | dropped r =>
    cases r with
    | none => simp [retentionHoldActive, hk] at h
    | some u =>
      have hu : u = deadline := by
        cases ht : tombstonePresent <;> cases hd : lineageDestroyed <;> cases hl : witness.passed u <;>
          simp [retentionHoldActive, hk, ht, hd, hl] at h
        exact h
      subst deadline
      cases ht : tombstonePresent <;> cases hd : lineageDestroyed <;> cases hl : witness.passed u <;>
        simp [retentionHoldActive, hk, ht, hd, hl] at h ⊢

/-- Only the keeper witness's lower bound lapses a hold; an upper bound past the deadline does not. -/
theorem an_upper_bound_never_lapses_a_hold (deadline lower : Time) (upper : Option Time) (below : lower < deadline) :
    Logkeeper.WitnessedTime.Witness.passed ⟨some lower, upper⟩ deadline = false :=
  Bool.eq_false_iff.mpr fun passed =>
    Int.not_le.mpr below ((Logkeeper.WitnessedTime.Witness.passed_some lower upper deadline).mp passed)

/-- Whole-database destroy releases the hold early. -/
theorem a_destroyed_lineage_releases_the_hold (ending : Ending) (tombstonePresent : Bool)
    (witness : Witness) : retentionHoldActive ending tombstonePresent true witness = none := by
  cases hk : ending.kind with
  | dropped r =>
    cases r with
    | none => simp [retentionHoldActive, hk]
    | some u => simp [retentionHoldActive, hk]
  | lost s => simp [retentionHoldActive, hk]
  | unborn => simp [retentionHoldActive, hk]
  | unsealedFork cut => simp [retentionHoldActive, hk]

theorem a_held_database_awaits {e : Evidence} {deadline : Time} (h : witnessedHold e = some deadline) :
    verdict e = .await (.retentionHeld deadline) := by
  simp only [verdict, verdictWith, h]

/-- The hold never defers erasure: the erase items lead the due list for every ending. -/
theorem the_hold_never_defers_erasure (database : Db) (erases : List DueItem) (collectionPending : Bool)
    (ending : Option Ending) (disposalRemaining : Bool) :
    erases <+: dueItems database erases collectionPending ending disposalRemaining := by
  unfold dueItems
  exact ⟨_, (List.append_assoc _ _ _).symm⟩

/-- Only a dropped ending gives its `Dispose` item a hold deadline. -/
theorem only_a_drop_dispose_carries_a_deadline {kind : EndingKind} {t : Time} (h : disposeDue kind = some t) :
    kind = .dropped (some t) := by
  cases kind with
  | dropped r =>
    simp [disposeDue] at h
    rw [h]
  | lost s => simp [disposeDue] at h
  | unborn => simp [disposeDue] at h
  | unsealedFork cut => simp [disposeDue] at h

/-! ## Obligations 3 and 5: what `Gone` and `Retire` need -/

theorem coverageSettled_cases {e : Evidence} (h : coverageSettled e = true) :
    coverageKnown e.coverage = true ∨ endingSkipsCoverage e.ending = true ∨ unreadOf e = .excused := by
  unfold coverageSettled at h
  rw [Bool.or_eq_true, Bool.or_eq_true, or_assoc, decide_eq_true_eq] at h
  exact h

theorem retireStep_ne_gone (e : Evidence) (d : Db) : retireStep e ≠ .gone d := by
  intro h
  unfold retireStep at h
  split at h
  · cases h
  · split at h
    · split at h <;> cases h
    · cases h

theorem gone_cases {e : Evidence} {d : Db} (h : verdict e = .gone d) :
    d = e.ending.database ∧ witnessedHold e = none ∧
      e.hasForkStagingWriters = false ∧ swept e = true := by
  simp only [verdict, verdictWith] at h
  split at h
  · cases h
  · split at h
    · cases h
    · split at h
      · cases h
      · split at h
        · split at h
          · cases h
          · exact absurd h (retireStep_ne_gone e d)
        · split at h
          · cases h
            simp_all [admitted]
          · cases h

/-- The sole series grant requires a tombstone even for a drop with no objects. The evidence may be incomplete in one way: an
excused drop goes with a range that nothing certifies. `UnreadDisposal` says what excuses it. -/
theorem gone_only_with_certified_or_excused_evidence {e : Evidence} {d : Db} (h : verdict e = .gone d) :
    d = e.ending.database ∧ witnessedHold e = none ∧ e.tombstone = true ∧
      (coverageKnown e.coverage = true ∨ endingSkipsCoverage e.ending = true ∨ unreadOf e = .excused) ∧
      e.hasForkStagingWriters = false ∧ e.hasRootObjects = false ∧ e.hasRootRegister = false ∧
      e.lineageHolds = false ∧ e.inventoryEmpty = true := by
  obtain ⟨hd, hold, hst, hsw⟩ := gone_cases h
  simp only [swept, Bool.and_eq_true, Bool.or_eq_true, Bool.not_eq_true'] at hsw
  obtain ⟨⟨⟨⟨⟨ht, hc⟩, ho⟩, hr⟩, hl⟩, hi⟩ := hsw
  exact ⟨hd, hold, ht, coverageSettled_cases hc, hst, ho, hr, hl, hi⟩

/-- While the family's slot holds an instance the ended database issued, nothing of it is recorded, retired, swept or
destroyed. -/
theorem an_own_hold_instance_keeps_the_database {e : Evidence} (h : e.issuedInstance = true) :
    ∃ reason, verdict e = .await reason := by
  cases hold : witnessedHold e with
  | some t => exact ⟨_, a_held_database_awaits hold⟩
  | none =>
    by_cases staging : (admitted e && e.hasForkStagingWriters) = true
    · exact ⟨.forkStagingActive, by simp only [verdict, verdictWith, hold]; rw [ite_eq_left staging]⟩
    · exact ⟨.holdInstanceStands, by simp only [verdict, verdictWith, hold]; rw [ite_eq_right staging, ite_eq_left h]⟩

/-- At fixed admission and other observations, no verdict distinguishes two nonempty inventories.
The sweeper reads names afresh, so this substitution grants no authority to reuse a deletion list. -/
theorem same_inventory_observation {α : Type} (e : Evidence) (o p l o' p' l' : List α)
    (same : (o = [] ∧ p = [] ∧ l = []) ↔ (o' = [] ∧ p' = [] ∧ l' = [])) :
    verdict { e with inventoryEmpty := inventoryEmpty o p l } =
      verdict { e with inventoryEmpty := inventoryEmpty o' p' l' } := by
  have clear (a b c : List α) : inventoryEmpty a b c = true ↔ a = [] ∧ b = [] ∧ c = [] := by
    cases a <;> cases b <;> cases c <;> simp [inventoryEmpty]
  have equal : inventoryEmpty o p l = inventoryEmpty o' p' l' := by
    apply Bool.eq_iff_iff.mpr
    rw [clear, clear, same]
  rw [equal]

theorem grant_inventory {α : Type} {e : Evidence} {d : Db} (objects progress ledger : List α)
    (grant : verdict { e with inventoryEmpty := inventoryEmpty objects progress ledger } = .gone d) :
    objects = [] ∧ progress = [] ∧ ledger = [] := by
  obtain ⟨_, _, _, _, _, _, _, _, clear⟩ := gone_only_with_certified_or_excused_evidence grant
  cases objects <;> cases progress <;> cases ledger <;> simp [inventoryEmpty] at clear ⊢

theorem retire_cases {e : Evidence} {p : Plan} (h : verdict e = .retire p) :
    witnessedHold e = none ∧ e.tombstone = false ∧
      (e.hasFinalRetirement = true → e.hasForkStagingWriters = false ∧ e.lineageHolds = false) ∧
      retireStep e = .retire p := by
  simp only [verdict, verdictWith] at h
  split at h
  · cases h
  · split at h
    · cases h
    · split at h
      · cases h
      · split at h
        · split at h
          · cases h
          · cases hf : e.hasFinalRetirement <;> simp_all [admitted]
        · split at h <;> cases h

theorem successorWait_none {e : Evidence} (h : successorWait e = none) :
    ∀ s, e.ending.kind = .lost s → e.hasFinalRetirement = false → e.successorRootedOrEnded = true := by
  intro s hs hf
  cases hr : e.successorRootedOrEnded with
  | true => rfl
  | false => simp [successorWait, hs, hf, hr] at h

theorem retireStep_retire {e : Evidence} {p : Plan} (h : retireStep e = .retire p) :
    (coverageKnown e.coverage = true ∨ endingSkipsCoverage e.ending = true ∨ unreadOf e = .excused) ∧
      (∀ s, e.ending.kind = .lost s → e.hasFinalRetirement = false → e.successorRootedOrEnded = true) ∧
      p = { database := e.ending.database
            includeRootObjects := initialLoss e
            parentForTombstone := if initialLoss e && e.lineageHolds then none else some e.parent } := by
  unfold retireStep at h
  split at h
  · cases h
  · rename_i hw
    split at h
    · split at h <;> cases h
    · rename_i settled
      cases h
      exact ⟨coverageSettled_cases (by simpa using settled), successorWait_none hw, rfl⟩

/-- A failed observation returns before a verdict. Successful retirement needs coverage, a checked exemption, or an
excused unread range (`RTDB.Reclaim.UnreadDisposal` says what that takes). -/
theorem retire_requires_observation {Error : Type} {read : Except Error Evidence} {p : Plan}
    (h : read.map verdict = .ok (.retire p)) :
    ∃ e, read = .ok e ∧
      (coverageKnown e.coverage = true ∨ endingSkipsCoverage e.ending = true ∨ unreadOf e = .excused) := by
  cases read with
  | error err => simp [Except.map] at h
  | ok e =>
    have hr : verdict e = .retire p := by simpa [Except.map] using h
    exact ⟨e, rfl, (retireStep_retire (retire_cases hr).2.2.2).1⟩

theorem ending_skips_coverage_iff (ending : Ending) :
    endingSkipsCoverage ending = true ↔
      ending.kind = .unborn ∨ ∃ cut, ending.kind = .unsealedFork cut ∧ ending.endPosition = cut := by
  cases hk : ending.kind with
  | unborn => simp [endingSkipsCoverage, hk]
  | unsealedFork cut => simp [endingSkipsCoverage, hk]
  | dropped r => simp [endingSkipsCoverage, hk]
  | lost s => simp [endingSkipsCoverage, hk]

theorem an_unsealed_fork_ends_at_its_inherited_cut {database : Db} {endPosition inheritedCut : Nat} {e : Ending}
    (h : Ending.unsealedFork database endPosition inheritedCut = some e) :
    e.kind = .unsealedFork inheritedCut ∧ e.endPosition = inheritedCut := by
  unfold Ending.unsealedFork at h
  by_cases he : endPosition = inheritedCut
  · rw [ite_eq_left he] at h
    cases h
    exact ⟨rfl, he⟩
  · rw [ite_eq_right he] at h
    cases h

/-! ## Disposer runs

Track the first durable admission, even if a crash delays the tombstone across many observations.
Runs include the originating retirement decision for this database.
Newly visible records come from an earlier authorized write, possibly delayed across other attempts.
The converse is deliberately absent. A plan need never land.
A restart that starts with an existing record needs its earlier history for the time claim. -/

structure Run (passes : Nat → Evidence) : Prop where
  database : ∀ i, (passes i).ending.database = (passes 0).ending.database
  start : admitted (passes 0) = false
  written : ∀ i, admitted (passes (i + 1)) = true →
    admitted (passes i) = true ∨ ∃ j p, j ≤ i ∧ verdict (passes j) = .retire p

theorem admission_origin {passes : Nat → Evidence} (hrun : Run passes) :
    ∀ k, admitted (passes k) = true →
      ∃ j, j < k ∧ admitted (passes j) = false ∧ ∃ p, verdict (passes j) = .retire p := by
  intro k
  induction k using Nat.strongRecOn with
  | ind k ih =>
    cases k with
    | zero => simp [hrun.start]
    | succ k =>
      intro h
      rcases hrun.written k h with prior | ⟨i, p, bound, hr⟩
      · obtain ⟨j, hj, rest⟩ := ih k (Nat.lt_succ_self k) prior
        exact ⟨j, Nat.lt_succ_of_lt hj, rest⟩
      · have earlier : i < k + 1 := Nat.lt_succ_of_le bound
        cases prior : admitted (passes i) with
        | false => exact ⟨i, earlier, prior, p, hr⟩
        | true =>
          obtain ⟨j, hj, rest⟩ := ih i earlier prior
          exact ⟨j, Nat.lt_trans hj earlier, rest⟩

theorem grant_origin {passes : Nat → Evidence} (hrun : Run passes) {k : Nat} {d : Db}
    (grant : verdict (passes k) = .gone d) :
    ∃ j, j < k ∧ admitted (passes j) = false ∧ ∃ p, verdict (passes j) = .retire p ∧ p.database = d := by
  obtain ⟨hd, _, ht, _⟩ := gone_only_with_certified_or_excused_evidence grant
  obtain ⟨j, hj, fresh, p, hr⟩ := admission_origin hrun k (by simp [admitted, ht])
  obtain ⟨_, _, hp⟩ := retireStep_retire (retire_cases hr).2.2.2
  refine ⟨j, hj, fresh, p, hr, ?_⟩
  rw [hp, hd]
  exact (hrun.database j).trans (hrun.database k).symm

theorem a_released_hold_was_destroyed_or_lapsed {e : Evidence} {deadline : Time}
    (hk : e.ending.kind = .dropped (some deadline)) (ht : admitted e = false) (h : witnessedHold e = none) :
    e.lineageDestroyed = true ∨ e.witness.passed deadline = true := by
  cases hd : e.lineageDestroyed with
  | true => exact Or.inl rfl
  | false =>
    cases hl : e.witness.passed deadline with
    | true => exact Or.inr rfl
    | false =>
      exfalso
      simp [witnessedHold, retentionHoldActive, hk, ht, hd, hl] at h

/-- Obligations 3 and 6 over a run: a held drop's keys are destroyed (`Gone`) only after some pass, strictly before it,
saw its whole lineage destroyed or a keeper witness whose lower bound reached the deadline.
Only the first retirement needs that witness. -/
theorem keys_are_destroyed_only_after_the_hold_lapses_on_witnessed_time {passes : Nat → Evidence} {deadline : Time}
    (hrun : Run passes) (held : ∀ i, admitted (passes i) = false → (passes i).ending.kind = .dropped (some deadline)) :
    ∀ k d, verdict (passes k) = .gone d →
      ∃ j, j < k ∧ admitted (passes j) = false ∧ ((passes j).lineageDestroyed = true ∨ (passes j).witness.passed deadline = true) := by
  intro k d h
  obtain ⟨j, hj, fresh, p, hr, _⟩ := grant_origin hrun h
  exact ⟨j, hj, fresh, a_released_hold_was_destroyed_or_lapsed (held j fresh) fresh (retire_cases hr).1⟩

/-! ## Obligation 8: a loss without a successor constructs no ending, and the loss-path disposal order -/

theorem a_loss_without_a_successor_constructs_no_ending (database : Db) (endPosition : Nat) :
    Ending.lost database endPosition none = none := rfl

theorem a_lost_ending_names_its_successor {database : Db} {endPosition : Nat} {successor : Option Db} {e : Ending}
    (h : Ending.lost database endPosition successor = some e) :
    ∃ s, successor = some s ∧ e = ⟨database, endPosition, .lost s⟩ := by
  cases successor with
  | none => cases h
  | some s =>
    cases h
    exact ⟨s, rfl, rfl⟩

/-- A loss retires only once its successor has a root or has ended, and its retirement takes its root objects. -/
theorem a_loss_retires_after_its_successor_roots {e : Evidence} {p : Plan} {s : Db}
    (hk : e.ending.kind = .lost s) (fresh : admitted e = false) (h : verdict e = .retire p) :
    e.successorRootedOrEnded = true ∧ p.includeRootObjects = true ∧
      (e.lineageHolds = true → p.parentForTombstone = none) := by
  obtain ⟨_, _, _, hr⟩ := retire_cases h
  obtain ⟨_, hw, hp⟩ := retireStep_retire hr
  have hf : e.hasFinalRetirement = false := by
    cases hf : e.hasFinalRetirement <;> simp_all [admitted]
  refine ⟨hw s hk hf, ?_, ?_⟩
  · rw [hp]
    simp [initialLoss, hf, isLost, hk]
  · intro hl
    rw [hp]
    simp [initialLoss, hf, isLost, hk, hl]

/-- The loss-path disposal order over a run: a lost database is `Gone` only after an earlier pass retired it, with
its successor rooted or ended, taking its root objects. -/
theorem a_loss_is_gone_only_after_its_successor_roots_and_it_retires {passes : Nat → Evidence} {s : Db}
    (hrun : Run passes) (hlost : ∀ i, admitted (passes i) = false → (passes i).ending.kind = .lost s) :
    ∀ k d, verdict (passes k) = .gone d →
      ∃ j p, j < k ∧ verdict (passes j) = .retire p ∧ (passes j).successorRootedOrEnded = true ∧
        p.includeRootObjects = true := by
  intro k d h
  obtain ⟨j, hj, fresh, p, hr, _⟩ := grant_origin hrun h
  obtain ⟨hw, hi, _⟩ := a_loss_retires_after_its_successor_roots (hlost j fresh) fresh hr
  exact ⟨j, p, hj, hr, hw, hi⟩

/-! ## Controls

Each control is one rule with its guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

/-- A pending drop with empty listings and a hold through 100. -/
def heldDrop (witness : Witness) : Evidence :=
  { ending := ⟨1, 5, .dropped (some 100)⟩
    witness := witness
    lineageDestroyed := false
    successorRootedOrEnded := true
    coverage := .known
    hasRootObjects := false
    hasRootRegister := false
    hasFinalRetirement := false
    tombstone := false
    hasForkStagingWriters := false
    parent := none
    lineageHolds := false
    inventoryEmpty := true }

theorem interrupted_retirement :
    let pending := heldDrop ⟨some 100, none⟩
    let retired := { pending with witness := ⟨none, none⟩, hasFinalRetirement := true }
    verdict pending = .retire ⟨1, false, some none⟩ ∧
      verdict retired = .retire ⟨1, false, some none⟩ ∧
      verdict { retired with coverage := .unknown } = .await .uncertifiedCoverage ∧
      verdict { retired with hasFinalRetirement := false, tombstone := true, inventoryEmpty := false } = .sweep ∧
      verdict { retired with hasFinalRetirement := false, tombstone := true } = .gone 1 := by
  decide

/-- Mutation (obligation 3): the hold is judged on the local clock `now`. -/
def localHold (now : Time) (e : Evidence) : Option Time :=
  match e.ending.kind with
  | .dropped (some deadline) =>
    if admitted e || e.lineageDestroyed || decide (deadline ≤ now) then none else some deadline
  | _ => none

/-- A local clock would authorize premature retirement. -/
theorem retire_with_a_hold_lapsed_on_local_time :
    verdictWith (localHold 150) (heldDrop ⟨none, none⟩) = .retire ⟨1, false, some none⟩ ∧
      (heldDrop ⟨none, none⟩).witness.passed 100 = false ∧ (heldDrop ⟨none, none⟩).lineageDestroyed = false ∧
      verdict (heldDrop ⟨none, none⟩) = .await (.retentionHeld 100) := by
  decide

/-- Mutation (obligation 6): the hold lapses on the witness's upper bound. -/
def upperHold (e : Evidence) : Option Time :=
  match e.ending.kind with
  | .dropped (some deadline) =>
    if admitted e || e.lineageDestroyed ||
        (match e.witness.ceiling with | some hi => decide (deadline ≤ hi) | none => false) then none
    else some deadline
  | _ => none

theorem retire_with_a_hold_lapsed_on_the_upper_bound :
    verdictWith upperHold (heldDrop ⟨some 99, some 150⟩) = .retire ⟨1, false, some none⟩ ∧
      verdict (heldDrop ⟨some 99, some 150⟩) = .await (.retentionHeld 100) := by
  decide

/-- Mutation (obligation 6): cert-compact ignores the RH hold pin. -/
def compactIgnoringPin (c : Certified) (retainedFrom puncturedThrough settledThrough : Nat) (pin : Option Nat) :
    Certified :=
  compact c retainedFrom puncturedThrough settledThrough none

/-- Generations 1..10 certified one by one. -/
def tenFrames : Certified := { certifiedPrefix := 0, frames := fun g => decide (1 ≤ g ∧ g ≤ 10) }

theorem compaction_ignoring_the_pin_loses_the_held_floor :
    project (compactIgnoringPin tenFrames 9 10 10 (some 5)) 5 10 = .unknown ∧
      project (compact tenFrames 9 10 10 (some 5)) 5 10 = .known := by
  decide

/-- Mutation (obligation 4): `project` drops its count, so a gapped range projects to `Known`. -/
def projectIgnoringGaps (c : Certified) (after through : Nat) : Coverage :=
  if after < c.certifiedPrefix ∨ through < after then .unknown else .known

/-- Generations 1 and 3 certified; generation 2 is a gap. -/
def gapped : Certified := { certifiedPrefix := 0, frames := fun g => g == 1 || g == 3 }

/-- Unknown projected to Known: the mutant deletes an unreached object whose range has an uncertified generation;
`project` keeps it. -/
theorem unknown_projected_to_known_deletes_across_a_gap :
    decideRemoval (Missing := Unit) (projectIgnoringGaps gapped 0 3) false (.ok none) false false = .ok .delete ∧
      decideRemoval (Missing := Unit) (project gapped 0 3) false (.ok none) false false =
        .ok (.keep .unknownCoverage) :=
  ⟨rfl, rfl⟩

/-- Mutation (obligation 4): `decide_object_removal` reads `Unknown` as `Known`. -/
def decideIgnoringCoverage {Missing : Type} (coverage : Coverage) (unsettled : Bool)
    (reached : Except Missing (Option Db)) (unrootedTail liveClaim : Bool) : Except Missing Removal :=
  decideRemoval .known unsettled reached unrootedTail liveClaim

theorem unknown_read_as_known_deletes :
    decideIgnoringCoverage (Missing := Unit) .unknown false (.ok none) false false = .ok .delete ∧
      decideRemoval (Missing := Unit) .unknown false (.ok none) false false = .ok (.keep .unknownCoverage) :=
  ⟨rfl, rfl⟩

/-- Mutation (obligation 5): a dropped ending skips coverage. -/
def skipsCoverageOnDrop (ending : Ending) : Bool :=
  match ending.kind with
  | .dropped _ => true
  | _ => endingSkipsCoverage ending

def retireSkippingOnDrop (e : Evidence) : Verdict :=
  match successorWait e with
  | some s => .await (.successorUnrooted s)
  | none =>
    if !skipsCoverageOnDrop e.ending && !coverageKnown e.coverage then .await .uncertifiedCoverage
    else .retire { database := e.ending.database, includeRootObjects := false, parentForTombstone := some e.parent }

/-- An undisposed drop on uncertified coverage, its hold released. -/
def uncertifiedDrop : Evidence :=
  { heldDrop ⟨none, none⟩ with
    ending := ⟨1, 5, .dropped none⟩, coverage := .unknown, hasRootObjects := true, hasRootRegister := true,
    inventoryEmpty := false }

theorem a_drop_skipping_coverage_retires_uncertified :
    retireSkippingOnDrop uncertifiedDrop = .retire ⟨1, false, some none⟩ ∧
      verdict uncertifiedDrop = .await .uncertifiedCoverage := by
  decide

/-- Mutation (obligation 8): a loss with no successor names itself, the pre-fix `successor.unwrap_or(database)`. -/
def lostNamingItself (database : Db) (endPosition : Nat) (successor : Option Db) : Option Ending :=
  some ⟨database, endPosition, .lost (successor.getD database)⟩

/-- An undisposed loss whose ending names the database itself: having ended, it counts as its own ended successor. -/
def selfSuccessorLoss : Evidence :=
  { heldDrop ⟨none, none⟩ with
    ending := ⟨1, 5, .lost 1⟩, hasRootObjects := true, hasRootRegister := true, inventoryEmpty := false }

theorem a_loss_without_a_successor_retires_its_roots :
    lostNamingItself 1 5 none = some ⟨1, 5, .lost 1⟩ ∧ Ending.lost 1 5 none = none ∧
      verdict selfSuccessorLoss = .retire ⟨1, true, some none⟩ := by
  decide

end Controls

/- One key under one retirement identity. A successful reserve CAS
changes the pending register. Compatible joins retain that bit. A collector
can remove the record only after provider erase.
The physical gate below outlives that record. -/
namespace Reservation
inductive State where
  | available | added | reserved | erased
  deriving DecidableEq

def reserve : State → Option State
  | .available | .reserved => some .reserved
  | _ => none

def publish (s : State) : Bool :=
  let compatible := decide (s ≠ .reserved)
  let freshHead := decide (s ≠ .erased)
  compatible && freshHead

inductive During : State → State → Prop where
  | compatible (s) : During s s
  | finish : During .reserved .erased

inductive History : State → Prop where
  | start : History .reserved
  | next {s t} : History s → During s t → History t

theorem paused_collector {s : State} (h : History s) :
    publish s = false := by
  induction h with
  | start => rfl
  | next _ step ih =>
    cases step with
    | compatible => exact ih
    | finish => rfl

theorem readmission_wins_first : reserve .added = none := rfl

theorem revision_check_alone_fails :
    reserve .available = some .reserved ∧ publish .available = true ∧
    publish .reserved = false ∧ decide (State.erased ≠ .reserved) = true ∧
    publish .erased = false := by decide

/- The physical key indexes this history independently of the retirement record.
Absence projects to available 0 0 and initial probe creation stutters.
UnitStore.change_admission changes the revision on every successful CAS.
RetirementProbe.close consumes exactly the revision from before the reach probe.
A pending send counts even if its process vanished. -/
inductive Gate where
  | available (revision sends : Nat)
  | closed
  deriving DecidableEq

inductive Change : Gate → Gate → Prop where
  | admit (r n) : Change (.available r n) (.available (r + 1) n)
  | send (r n) : Change (.available r n) (.available (r + 1) (n + 1))
  | answer (r n) : Change (.available r (n + 1)) (.available (r + 1) n)
  | close (r) : Change (.available r 0) .closed
  | unchanged (g) : Change g g

def closeAt (observed : Nat) : Gate → Bool
  | .available r 0 => decide (observed = r)
  | _ => false

theorem closed_stays {g : Gate} (h : Change .closed g) : g = .closed := by
  cases h
  rfl

theorem lost_send_blocks (r n : Nat) :
    closeAt r (.available r (n + 1)) = false := rfl

/-- Unsealed roots also reserve a send. Even an identical retry that
receives a definite occupied response can release only its own slot. -/
theorem unanswered_root_retry (r n : Nat) :
    Change (.available r n) (.available (r + 1) (n + 1)) ∧
    Change (.available (r + 1) (n + 1)) (.available (r + 2) (n + 2)) ∧
    Change (.available (r + 2) (n + 2)) (.available (r + 3) (n + 1)) ∧
    (∀ observed, closeAt observed (.available (r + 3) (n + 1)) = false) ∧
    (∀ next, Change .closed next → next = .closed) := by
  exact ⟨.send _ _, .send _ _, .answer _ _, fun _ => rfl, fun _ step => closed_stays step⟩

theorem other_root_invalidates (r n : Nat) :
    closeAt r (.available (r + 1) n) = false := by
  cases n <;> simp [closeAt]

def AtLeast (floor : Nat) : Gate → Prop
  | .available r _ => floor ≤ r
  | .closed => True

theorem revision_floor {state : Nat → Gate}
    (steps : ∀ t, Change (state t) (state (t + 1)))
    {a b floor : Nat} (order : a ≤ b) (initial : AtLeast floor (state a)) :
    AtLeast floor (state b) := by
  induction order with
  | refl => exact initial
  | step h ih =>
    have advance : ∀ {g g'}, Change g g' → AtLeast floor g → AtLeast floor g' := by
      intro g g' change bound
      cases change with
      | admit _ _ => exact Nat.le.step bound
      | send _ _ => exact Nat.le.step bound
      | answer _ _ => exact Nat.le.step bound
      | close _ => exact True.intro
      | unchanged _ => exact bound
    exact advance (steps _) ih

/-- Even after an arbitrary suffix (including definite replies and reopen),
a collector cannot close the revision sampled before this root create. -/
theorem stale_root_close {state : Nat → Gate}
    (steps : ∀ t, Change (state t) (state (t + 1)))
    {sent finish revision sends : Nat}
    (installed : state sent = .available (revision + 1) (sends + 1))
    (later : sent ≤ finish) : closeAt revision (state finish) = false := by
  have bound := revision_floor steps (floor := revision + 1) later
    (by rw [installed]; exact Nat.le_refl _)
  generalize state finish = finalGate at bound ⊢
  cases finalGate with
  | closed => rfl
  | available r n =>
    change revision + 1 ≤ r at bound
    have different : revision ≠ r := by omega
    cases n <;> simp [closeAt, different]

/-- At the same open revision there was no intervening send or answer.
The sampled debt is determined by the CAS preimage. -/
theorem same_revision_debt {state : Nat → Gate}
    (steps : ∀ t, Change (state t) (state (t + 1)))
    {a b revision sends : Nat} (order : a ≤ b)
    (sample : state a = .available revision sends) :
    state b = .available revision sends ∨ AtLeast (revision + 1) (state b) := by
  induction order with
  | refl => exact Or.inl sample
  | @step t h ih =>
    rcases ih with same | higher
    · have advance : ∀ {g g'}, Change g g' → g = .available revision sends →
          g' = .available revision sends ∨ AtLeast (revision + 1) g' := by
        intro g g' change equal
        cases change with
        | unchanged => exact Or.inl equal
        | close => exact Or.inr True.intro
        | admit | send | answer =>
          right
          simp only [Gate.available.injEq] at equal
          simp only [AtLeast]
          omega
      exact advance (steps t) same
    · exact Or.inr (revision_floor steps (Nat.le_succ t) higher)

/- A successful admission is indexed by the revision it installs.
The correspondence premise for earlier admissions is explicit: a still-live
root or claim is visible to the scan, or its provider send is outstanding.
Neither an erased response nor a second send discharges that premise. -/
theorem physical_retirement {I : Type} (state : Nat → Gate)
    (steps : ∀ t, Change (state t) (state (t + 1)))
    (admit : I → Nat) (acquired settled reached : I → Prop)
    (sample fence revision sends : Nat)
    (sampled : state sample = .available revision sends)
    (beforeClose : state (fence - 1) = .available revision 0)
    (sealedAt : state fence = .closed)
    (ordered : sample ≤ fence - 1)
    (negative : ∀ i, ¬ reached i)
    (accepted : ∀ i, acquired i → ∃ r n m,
      state (admit i - 1) = .available r n ∧ state (admit i) = .available (r + 1) m)
    (seen : ∀ i, acquired i → admit i ≤ sample → ¬ settled i → reached i ∨ 0 < sends)
    (i : I) (live : acquired i) : admit i < fence ∧ settled i := by
  have drained : sends = 0 := by
    have debt := same_revision_debt steps ordered sampled
    rw [beforeClose] at debt
    simp [AtLeast] at debt
    omega
  have persistent : ∀ t, state t = .closed → state (t + 1) = .closed := by
    intro t h
    have step := steps t
    rw [h] at step
    exact closed_stays step
  have excludes : ∀ j, fence ≤ admit j → ¬ acquired j := by
    intro j late
    refine Logkeeper.Admission.sealed_excludes (closed := fun t => state t = .closed)
      sealedAt persistent ?_ late
    intro yes
    obtain ⟨_, _, _, _, opened⟩ := accepted j yes
    simp [opened]
  have drain : ∀ j, admit j < fence → acquired j → settled j := by
    intro j early yes
    by_cases prior : admit j ≤ sample
    · apply Classical.byContradiction
      intro active
      rcases seen j yes prior active with hit | pending
      · exact negative j hit
      · omega
    · obtain ⟨r, n, m, prev, next⟩ := accepted j yes
      have lo := revision_floor steps (show sample ≤ admit j - 1 by omega)
        (floor := revision) (by rw [sampled]; exact Nat.le_refl _)
      have hi := revision_floor steps (show admit j ≤ fence - 1 by omega)
        (floor := r + 1) (by rw [next]; exact Nat.le_refl _)
      rw [prev] at lo
      rw [beforeClose] at hi
      simp only [AtLeast] at lo hi
      omega
  exact Logkeeper.Admission.retired (admit := admit) (conflicts := acquired)
    (settled := settled) (fence := fence) excludes drain i live

/-- The second field is the recovery namespace in this physical name's
admission register. Only a successful transfer CAS permits a provider send. -/
def registerTransfer (bucket : Nat) : Gate × Option Nat → Option (Gate × Option Nat)
  | (.closed, _) => none
  | (.available r n, prior) =>
    if prior = none ∨ prior = some bucket then some (.available (r + 1) n, some bucket)
    else none

inductive CustodyChange : Gate × Option Nat → Gate × Option Nat → Prop where
  | ordinary {before after target} (step : Change before after) :
      CustodyChange (before, target) (after, target)
  | ship {before after bucket} (cas : registerTransfer bucket before = some after) :
      CustodyChange before after

theorem transfer_installs {before after : Gate × Option Nat} {bucket : Nat}
    (cas : registerTransfer bucket before = some after) :
    Change before.1 after.1 ∧ after.2 = some bucket ∧
      (before.2 = none ∨ before.2 = some bucket) := by
  obtain ⟨gate, target⟩ := before
  cases gate with
  | closed => simp [registerTransfer] at cas
  | available r n =>
    simp only [registerTransfer] at cas
    split at cas
    · rename_i allowed
      cases Option.some.inj cas
      exact ⟨.admit r n, rfl, allowed⟩
    · contradiction

/-- All the same-revision and reach arguments still apply after adding transfers. -/
theorem CustodyChange.gate {a b} (step : CustodyChange a b) : Change a.1 b.1 := by
  cases step with
  | ordinary change => exact change
  | ship cas => exact (transfer_installs cas).1

def canRetire (mounted : Option Nat) : Gate × Option Nat → Bool
  | (.closed, none) => true
  | (.closed, some bucket) => decide (mounted = some bucket)
  | (.available _ _, _) => false

theorem transfer_retained (state : Nat → Gate × Option Nat)
    (steps : ∀ t, CustodyChange (state t) (state (t + 1)))
    {t finish bucket : Nat}
    (sent : registerTransfer bucket (state t) = some (state (t + 1)))
    (later : t + 1 ≤ finish) : (state finish).2 = some bucket := by
  induction later with
  | refl => exact (transfer_installs sent).2.1
  | @step i _ ih =>
    have retain : ∀ {a b}, CustodyChange a b → a.2 = some bucket → b.2 = some bucket := by
      intro a b step prior
      cases step with
      | ordinary => exact prior
      | ship cas =>
        obtain ⟨_, installed, allowed⟩ := transfer_installs cas
        rcases allowed with empty | same
        · simp [prior] at empty
        · exact installed.trans (same.symm.trans prior)
    exact retain (steps i) ih

/-- A closed local record rules out even an unanswered earlier registration.
The current mount alone cannot authorize installing a tombstone there. -/
theorem local_close_excludes_transfer (state : Nat → Gate × Option Nat)
    (steps : ∀ t, CustodyChange (state t) (state (t + 1)))
    {t finish bucket : Nat} (later : t + 1 ≤ finish)
    (localOnly : state finish = (.closed, none)) :
    registerTransfer bucket (state t) ≠ some (state (t + 1)) := by
  intro sent
  have kept := transfer_retained state steps sent later
  simp [localOnly] at kept

/-- Includes cancellation, lost replies, another root's admission, pending
local writes, restart and retries after a partial purge. Only the successful
registration is needed. A matching mount still owes the actual tombstone. -/
theorem transfer_survives_close (state : Nat → Gate × Option Nat)
    (steps : ∀ t, CustodyChange (state t) (state (t + 1)))
    {t finish bucket : Nat} {mounted : Option Nat}
    (sent : registerTransfer bucket (state t) = some (state (t + 1)))
    (later : t + 1 ≤ finish) (erase : canRetire mounted (state finish) = true) :
    mounted = some bucket := by
  have kept := transfer_retained state steps sent later
  generalize state finish = finalState at kept erase
  obtain ⟨gate, target⟩ := finalState
  change target = some bucket at kept
  subst target
  cases gate with
  | available => simp [canRetire] at erase
  | closed => simpa [canRetire] using erase

/-- The irreversible closed register pays only on the last CAS. A cut
before its reply may expose either side of that CAS. The three observations
come from the recovery tombstone, all-version erase and fresh local head. -/
def paidAt (gate : Gate × Option Nat) (mounted : Option Nat)
    (remote localErase absent installed : Bool) : Bool :=
  (((canRetire mounted gate && (gate.2.isNone || remote)) && localErase) && absent) && installed

/-- Prefix union, per physical name. An open send or an unpaid close is
discoverable in the permanent register directory without any payload. -/
def sweepNames (objects : List Nat) (rows : List (Nat × Bool)) : List Nat :=
  objects ++ (rows.filter fun row => !row.2).map Prod.fst

theorem omitted_transfer_paid (state : Nat → Gate × Option Nat)
    (steps : ∀ t, CustodyChange (state t) (state (t + 1)))
    {t finish bucket name : Nat} {mounted : Option Nat}
    (sent : registerTransfer bucket (state t) = some (state (t + 1)))
    (later : t + 1 ≤ finish) (objects : List Nat) (rows : List (Nat × Bool))
    (remote localErase absent installed : Bool)
    (listed : (name, paidAt (state finish) mounted remote localErase absent installed) ∈ rows)
    (skipped : name ∉ sweepNames objects rows) :
    mounted = some bucket ∧ remote = true ∧ localErase = true ∧ absent = true ∧ installed = true := by
  have paid : paidAt (state finish) mounted remote localErase absent installed = true := by
    cases h : paidAt (state finish) mounted remote localErase absent installed with
    | true => rfl
    | false =>
      rw [h] at listed
      exact False.elim (skipped (List.mem_append.mpr (Or.inr
        (List.mem_map.mpr ⟨(name, false), List.mem_filter.mpr ⟨listed, rfl⟩, rfl⟩))))
  have target := transfer_retained state steps sent later
  simp only [paidAt, target, Option.isNone_some, Bool.false_or, Bool.and_eq_true] at paid
  obtain ⟨⟨⟨⟨closed, tombstone⟩, erased⟩, missing⟩, recorded⟩ := paid
  exact ⟨transfer_survives_close state steps sent later closed, tombstone, erased, missing, recorded⟩

/-- A grant itself excludes an outstanding registered name.
The provider still owes visibility of this particular row at the inventory cut.
The sweep unions keys into a set, which preserves emptiness even across duplicate names. -/
theorem grant_transfer_paid (state : Nat → Gate × Option Nat)
    (steps : ∀ t, CustodyChange (state t) (state (t + 1)))
    {t finish bucket name : Nat} {mounted : Option Nat}
    (sent : registerTransfer bucket (state t) = some (state (t + 1)))
    (later : t + 1 ≤ finish) (objects progress ledger : List Nat) (rows : List (Nat × Bool))
    (remote localErase absent installed : Bool)
    (listed : (name, paidAt (state finish) mounted remote localErase absent installed) ∈ rows)
    {e : Evidence} {d : Db}
    (grant : verdict { e with inventoryEmpty := inventoryEmpty (sweepNames objects rows) progress ledger } = .gone d) :
    mounted = some bucket ∧ remote = true ∧ localErase = true ∧ absent = true ∧ installed = true := by
  have empty := (grant_inventory (e := e) (sweepNames objects rows) progress ledger grant).1
  exact omitted_transfer_paid state steps sent later objects rows remote localErase absent installed listed
    (by simp [empty])

/-- An empty primary directory hides the unpaid admission if the register read is omitted. -/
theorem missing_register_changes_grant :
    let e := { Controls.heldDrop ⟨none, none⟩ with tombstone := true }
    let unpaid := paidAt (.closed, some 2) (some 2) true true true false
    verdict { e with inventoryEmpty := inventoryEmpty (sweepNames [] [(7, unpaid)]) [] [] } = .sweep ∧
      verdict { e with inventoryEmpty := inventoryEmpty (sweepNames [] []) [] [] } = .gone 1 := by
  decide

theorem interrupted_sweep_control :
    sweepNames [] [(7, paidAt (.closed, some 2) (some 2) true true true false),
                    (8, paidAt (.closed, some 2) (some 2) true true true true)] = [7] := by decide

theorem transfer_remount_control :
    registerTransfer 7 (.available 4 0, none) = some (.available 5 0, some 7) ∧
    closeAt 4 (.available 5 0) = false ∧
    registerTransfer 8 (.available 5 0, some 7) = none ∧
    canRetire none (.closed, some 7) = false ∧
    canRetire (some 8) (.closed, some 7) = false ∧
    canRetire (some 7) (.closed, some 7) = true := by decide

/-- The gate belongs to one object key. Checkout compares the provider
namespace and the register prefix before publishing its claim. The send CAS
can follow other roots' intervening admissions on the same gate. -/
def checkout (claim destination : Nat × Nat) (key : Nat) (published : Bool) :
    Gate → Option (Nat × Gate)
  | .closed => none
  | .available r n =>
    if claim = destination ∧ published = true then some (key, .available (r + 1) (n + 1))
    else none

theorem checkout_debt {claim destination key published before sent after}
    (issued : checkout claim destination key published before = some (sent, after)) :
    claim = destination ∧ published = true ∧ key = sent ∧
      Change before after ∧ ∀ sample, closeAt sample after = false := by
  cases before with
  | closed => simp [checkout] at issued
  | available r n =>
    simp only [checkout] at issued
    split at issued
    · rename_i allowed
      obtain ⟨same, gate⟩ := Prod.mk.inj (Option.some.inj issued)
      subst after
      exact ⟨allowed.1, allowed.2, same, .send r n, fun _ => rfl⟩
    · contradiction

theorem sibling_mount_refused (provider root sibling key : Nat) (different : root ≠ sibling)
    (before : Gate) :
    checkout (provider, root) (provider, sibling) key true before = none := by
  cases before <;> simp [checkout, different]

theorem record_only_misses_another_root :
    publish .available = true ∧ closeAt 4 (.available 4 0) = true ∧
    closeAt 4 (.available 5 0) = false ∧ closeAt 5 (.available 5 1) = false := by decide
end Reservation

end RTDB.Reclaim.Kernel
