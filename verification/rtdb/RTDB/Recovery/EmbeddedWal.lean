import Std

namespace RTDB.Recovery.EmbeddedWal

/-- A WAL may start inside a checkpointed prefix or at the first new decision.
Every later frame must be contiguous, including frames skipped during recovery. -/
def follows (previous : Option Nat) (number checkpoint : Nat) : Prop :=
  match previous with
  | none => number ≠ 0 ∧ number ≤ checkpoint + 1
  | some prior => number = prior + 1

def covered (number checkpoint : Nat) : Prop := number ≤ checkpoint

def familySuccessor (stopped : Bool) (current next : Nat) : Prop :=
  stopped = false ∧ next = current + 1

def familyPublished (sequence : Nat) : Prop := 0 < sequence

def familyRoster (members tokens live : Nat) : Prop := members = tokens ∧ tokens = live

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

inductive Publication where
  | copying
  | uncertain
  | settled
  deriving DecidableEq

def mayInstall (phase : Publication) : Prop := phase = .copying

def switches (phase : Publication) : Prop := phase = .uncertain ∨ phase = .settled

def mustStop (phase : Publication) (mirrored : Bool) : Prop :=
  mirrored = false ∨ phase = .uncertain

def publishedCheckpoint (phase : Publication) (previous captured : Nat) : Nat :=
  match phase with
  | .settled => captured
  | .copying | .uncertain => previous

/-- Once a rename is possible the mirror becomes primary.
Only a settled publication with a mirror may continue serving after the switch. -/
theorem continued_after_switch (phase : Publication) (mirrored : Bool) :
    (switches phase ↔ ¬ mayInstall phase) ∧
      (switches phase ∧ ¬ mustStop phase mirrored ↔ phase = .settled ∧ mirrored = true) := by
  cases phase <;> cases mirrored <;> simp [switches, mustStop, mayInstall]

/-- An in-memory handle has no journal.
A directory-backed handle can serve only while its journal is live. -/
def canServe (stopped : Option Bool) : Prop :=
  stopped = none ∨ stopped = some false

theorem serve_after_turn (prior failed : Bool) :
    canServe (some (prior || failed)) ↔ prior = false ∧ failed = false := by
  cases prior <;> cases failed <;> simp [canServe]

theorem served_after_switch {phase : Publication} {mirrored stopped : Bool}
    (switched : switches phase) (fenced : mustStop phase mirrored → stopped = true)
    (served : canServe (some stopped)) : phase = .settled ∧ mirrored = true := by
  apply (continued_after_switch phase mirrored).2.mp
  refine ⟨switched, fun stop => ?_⟩
  simp [canServe, fenced stop] at served

/-- The newly covered frames form exactly the captured suffix of a settled publication. -/
theorem newly_covered (phase : Publication) (previous captured number : Nat) :
    covered number (publishedCheckpoint phase previous captured) ∧ ¬ covered number previous ↔
      phase = .settled ∧ previous < number ∧ number ≤ captured := by
  cases phase <;> simp [covered, publishedCheckpoint] <;> omega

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
    head (some number) checkpoint =
      head previous checkpoint + (if number ≤ checkpoint then 0 else 1) := by
  cases previous <;> simp [follows, head] at * <;> split <;> omega

theorem covered_keeps_head {previous : Option Nat} {number checkpoint : Nat}
    (valid : follows previous number checkpoint) (skip : covered number checkpoint) :
    head (some number) checkpoint = head previous checkpoint := by
  unfold covered at skip
  rw [advance valid, if_pos skip, Nat.add_zero]

inductive Scan (checkpoint : Nat) : Option Nat → List Nat → Option Nat → Prop where
  | empty {previous} : Scan checkpoint previous [] previous
  | step {previous number rest last} :
      follows previous number checkpoint →
      Scan checkpoint (some number) rest last →
      Scan checkpoint previous (number :: rest) last

/-- A covered prefix contributes nothing and every live decision advances the
sequence once, even when it leaves the native database position unchanged. -/
theorem replay_count {checkpoint : Nat} {previous last : Option Nat} {frames : List Nat}
    (scan : Scan checkpoint previous frames last) :
    head last checkpoint =
      head previous checkpoint + (frames.filter fun n => decide (checkpoint < n)).length := by
  induction scan with
  | empty => simp
  | @step previous number rest last valid _ ih =>
    rw [ih, advance valid]
    by_cases h : checkpoint < number
    · simp [h, Nat.not_le.mpr h] <;> omega
    · simp [h, Nat.le_of_not_gt h]

end RTDB.Recovery.EmbeddedWal
