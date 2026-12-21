import RTDB.Reclaim.ReaderDuty
import RTDB.System.Multi.LawfulReclamation

/-!
Multi-reader census on the second deployment of `LawfulReclamation`:
replacement writer epoch two, published checkpoint eleven, applied head fifteen.

Three readers with distinct rights are live at once beside the recovery root:
the old session at predecessor zero, a writer-granted history hold from six,
and a new session from the checkpoint. The hold enters after the old reader
and still vetoes trim past six once the old reader leaves. The two old
releases commute and leave the new reader, which never vetoes the checkpoint.
Spent IDs make stale releases identity steps, and an interrupted new session
can neither re-enrol nor hand its ID to a successor session.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.ReaderCensus

open RTDB.Reclaim
open RTDB.Reclaim.Replacement (recoveryRoot pinned handoff remaining_pin)
open LawfulReclamation (heldGraph releasedGraph release_reader)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable (db fresh : Core.Incarnation)

/-- The old session reader, enrolled at the first checkpoint's predecessor. -/
def oldReader : Reclaim.Root := ⟨.session db, replayTarget 0⟩

/-- A history hold granted by the replacement writer from predecessor six. -/
def hold : Reclaim.Root := ⟨.hold 3, replayTarget 6⟩

/-- A new session reader, enrolled at the second checkpoint. -/
def newReader : Reclaim.Root := ⟨.session fresh, replayTarget 11⟩

def basis : Reclaim.Root := recoveryRoot ⟨db, 11⟩ 11

def withHold : Reclaim.State :=
  let s := heldGraph db
  { s with roots := put 3 (some hold) s.roots }

/-- Recovery root 0, old reader 1, hold 3 and new reader 4 are all live. -/
def census : Reclaim.State :=
  let s := withHold db
  { s with roots := put 4 (some (newReader fresh)) s.roots }

def oldLeft : Reclaim.State :=
  let s := census db fresh
  { s with released := put 1 (some .released) s.released }

def holdLeft : Reclaim.State :=
  let s := census db fresh
  { s with released := put 3 (some .released) s.released }

def vacated : Reclaim.State :=
  let s := oldLeft db fresh
  { s with released := put 3 (some .released) s.released }

/-- Completion projected onto the graph: the inclusive floor is the checkpoint. -/
def successor : Reclaim.State := { vacated db fresh with floor := 11 }

theorem held_inv : (heldGraph db).inv :=
  (apply_sound (ReaderDuty.succession ⟨db, 11⟩ 0 11 15 (by decide) (by decide)).transfer).1

/-- Any state whose recovery root is live already reaches the suffix a reader
at the checkpoint asks for, so such a reader adds no reachability. -/
theorem suffix_covered {s : Reclaim.State} (live : s.live 0 (basis db)) :
    Subset (s.expand (replayTarget 11)) s.reach := by
  intro x expanded
  rcases expanded with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
  · cases x <;> simp [Reclaim.State.explicitName, replayTarget] at direct
  · simp [replayTarget] at bad
  · have eq : 12 = first := Option.some.inj start
    exact .seed (.inr (.inr ⟨0, basis db, live, .inr (.inr ⟨12, p, rfl, rfl, by omega, hi⟩)⟩))

theorem enter_hold :
    Reclaim.apply (heldGraph db) (some 2) (.retain hold.owner 3 hold.target) =
      .ok (withHold db) := by
  have covered : Subset ((heldGraph db).expand hold.target) (heldGraph db).reach := by
    intro x expanded
    rcases expanded with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
    · cases x <;> simp [Reclaim.State.explicitName, hold, replayTarget] at direct
    · simp [hold, replayTarget] at bad
    · have eq : 7 = first := Option.some.inj start
      exact .seed (.inr (.inr ⟨1, oldReader db, ⟨rfl, rfl, rfl⟩,
        .inr (.inr ⟨1, p, rfl, rfl, by omega, hi⟩)⟩))
  have valid : hold.target.valid (heldGraph db) := by
    refine ⟨?_, by simp [hold, replayTarget], by simp [hold, replayTarget]⟩
    intro p same
    have eq : 7 = p := Option.some.inj same
    subst p
    exact (by decide : 0 < 7)
  exact held_targets_admit (heldGraph db) hold.owner 3 hold.target (some 2) (held_inv db)
    rfl rfl rfl valid rfl (by intro bad; cases bad) covered

/-- A reader session needs no writer epoch. -/
theorem enter_new :
    Reclaim.apply (withHold db) none (.retain (.session fresh) 4 (replayTarget 11)) =
      .ok (census db fresh) := by
  have valid : (replayTarget 11).valid (withHold db) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : 12 = p := Option.some.inj same
    subst p
    exact (by decide : 0 < 12)
  exact held_targets_admit (withHold db) (.session fresh) 4 (replayTarget 11) none
    (apply_sound (enter_hold db)).1 rfl rfl rfl valid rfl (by intro bad; cases bad)
    (suffix_covered db ⟨rfl, rfl, rfl⟩)

/-- While the old reader is live nothing can be trimmed. -/
theorem census_bound : trimBound (census db fresh) = 0 :=
  Nat.eq_zero_of_le_zero (Nat.le_of_lt_succ
    (remaining_pin (s := census db fresh) (id := 1) (root := oldReader db) (first := 1)
      ⟨rfl, rfl, rfl⟩ rfl (by decide) (show 1 ≤ 15 by decide)))

theorem leave_old :
    Reclaim.apply (census db fresh) none (.release 1 .released) = .ok (oldLeft db fresh) :=
  release_reader (r := oldReader db) (apply_sound (enter_new db fresh)).1 ⟨rfl, rfl, rfl⟩ rfl

theorem leave_hold :
    Reclaim.apply (oldLeft db fresh) none (.release 3 .released) = .ok (vacated db fresh) :=
  release_reader (r := hold) (apply_sound (leave_old db fresh)).1 ⟨rfl, rfl, rfl⟩ rfl

theorem leave_hold_first :
    Reclaim.apply (census db fresh) none (.release 3 .released) = .ok (holdLeft db fresh) :=
  release_reader (r := hold) (apply_sound (enter_new db fresh)).1 ⟨rfl, rfl, rfl⟩ rfl

/-- The reverse arrival order reaches the identical census. -/
theorem leave_old_second :
    Reclaim.apply (holdLeft db fresh) none (.release 1 .released) = .ok (vacated db fresh) := by
  have step := release_reader (i := 1) (r := oldReader db)
    (apply_sound (leave_hold_first db fresh)).1 ⟨rfl, rfl, rfl⟩ rfl
  have same : ({ holdLeft db fresh with
      released := put 1 (some .released) (holdLeft db fresh).released } : Reclaim.State) =
      vacated db fresh := by
    show ({ census db fresh with released :=
        put 1 (some Reclaim.Reason.released) (put 3 (some .released) (census db fresh).released) } :
          Reclaim.State) =
      { census db fresh with released :=
        put 3 (some Reclaim.Reason.released) (put 1 (some .released) (census db fresh).released) }
    rw [ReaderDuty.put_comm (by decide : (1 : Nat) ≠ 3)]
  rw [← same]
  exact step

/-- Delayed veto: the hold entered after the old reader, so releasing the old
reader moves the bound only to six. The bound is exact. -/
theorem old_left_bound : trimBound (oldLeft db fresh) = 6 := by
  let s := oldLeft db fresh
  let cmp := pinned ⟨db, 11⟩ 6 11 15
  have seeds : Subset s.seeds cmp.reach := by
    intro x seed
    rcases seed with a | b | ⟨j, r, alive, target⟩
    · exact .seed (.inl a)
    · exact .seed (.inr (.inl b))
    · by_cases three : j = 3
      · subst j
        have eq : hold = r := Option.some.inj alive.1
        subst r
        exact .seed (.inr (.inr ⟨1, ⟨.session db, replayTarget 6⟩, ⟨rfl, rfl, rfl⟩, target⟩))
      · by_cases four : j = 4
        · subst j
          have eq : newReader fresh = r := Option.some.inj alive.1
          subst r
          exact suffix_covered db (s := cmp) ⟨rfl, rfl, rfl⟩ x target
        · by_cases one : j = 1
          · subst j
            have bad := alive.2.2
            cases bad
          · by_cases zero : j = 0
            · subst j
              exact .seed (.inr (.inr ⟨0, r, ⟨alive.1, rfl, rfl⟩, target⟩))
            · have entry := alive.1
              simp [s, oldLeft, census, withHold, heldGraph, ReaderDuty.seat, pinned,
                Replacement.reading, Replacement.staged, put, three, four, one, zero] at entry
  have six : TrimSafe cmp 6 :=
    (trim_bound_iff (s := cmp) (through := 6) (show 6 ≤ 15 by decide)).mp
      (Nat.le_of_eq (handoff ⟨db, 11⟩ 6 11 15 (by decide) (by decide)).heldBound.symm)
  have safe : TrimSafe s 6 := fun p pos hi reached =>
    six p pos hi (closure_least seeds (fun _ _ h e => .edge h e) _ reached)
  have veto : trimBound s ≤ 6 :=
    ReaderDuty.delayed_veto (leave_old db fresh) (by decide : (3 : Nat) ≠ 1)
      (root := hold) ⟨rfl, rfl, rfl⟩ rfl (show 7 ≤ 15 by decide)
  exact Nat.le_antisymm veto (trim_bound_max (show 6 ≤ 15 by decide) safe)

/-- After both old releases the bound is exactly the checkpoint. The new reader
is live and stops it at eleven, but never below. -/
theorem vacated_bound : trimBound (vacated db fresh) = 11 := by
  let s := vacated db fresh
  let r := releasedGraph db
  have path := ReaderDuty.succession ⟨db, 11⟩ 0 11 15 (by decide) (by decide)
  have seeds : Subset s.seeds r.reach := by
    intro x seed
    rcases seed with a | b | ⟨j, root, alive, target⟩
    · exact .seed (.inl a)
    · exact .seed (.inr (.inl b))
    · by_cases four : j = 4
      · subst j
        have eq : newReader fresh = root := Option.some.inj alive.1
        subst root
        exact suffix_covered db (s := r) ⟨rfl, rfl, rfl⟩ x target
      · by_cases zero : j = 0
        · subst j
          exact .seed (.inr (.inr ⟨0, root, ⟨alive.1, rfl, rfl⟩, target⟩))
        · by_cases one : j = 1
          · subst j
            have bad := alive.2.2
            cases bad
          · by_cases three : j = 3
            · subst j
              have bad := alive.2.2
              cases bad
            · have entry := alive.1
              simp [s, vacated, oldLeft, census, withHold, heldGraph, ReaderDuty.seat, pinned,
                Replacement.reading, Replacement.staged, put, three, four, one, zero] at entry
  have safe : TrimSafe s 11 := fun p pos hi reached =>
    trim_bound_safe r p pos (Nat.le_trans hi (Nat.le_of_eq path.releasedBound.symm))
      (closure_least seeds (fun _ _ h e => .edge h e) _ reached)
  have cap := remaining_pin (s := s) (id := 4) (root := newReader fresh) (first := 12)
    ⟨rfl, rfl, rfl⟩ rfl (by decide) (show 12 ≤ 15 by decide)
  exact Nat.le_antisymm (Nat.le_of_lt_succ cap) (trim_bound_max (show 11 ≤ 15 by decide) safe)

theorem successor_inv : (successor db fresh).inv := by
  have legal := (apply_sound (leave_hold db fresh)).1
  have safe : TrimSafe (vacated db fresh) 11 :=
    (trim_bound_iff (s := vacated db fresh) (through := 11) (show 11 ≤ 15 by decide)).mp
      (Nat.le_of_eq (vacated_bound db fresh).symm)
  exact ⟨legal.1, fun p pos hi => safe p pos hi, legal.2.2⟩

/-- The successor census handed to lanes 11, 12 and 22: exactly the recovery
root and the new reader survive, at floor and bound eleven, under epoch two. -/
theorem successor_live_iff (j : RootId) (r : Reclaim.Root) :
    (successor db fresh).live j r ↔ (j = 0 ∧ r = basis db) ∨ (j = 4 ∧ r = newReader fresh) := by
  constructor
  · intro live
    by_cases zero : j = 0
    · subst j
      exact .inl ⟨rfl, (Option.some.inj live.1).symm⟩
    · by_cases four : j = 4
      · subst j
        exact .inr ⟨rfl, (Option.some.inj live.1).symm⟩
      · by_cases one : j = 1
        · subst j
          exact absurd live.2.2 (by intro h; cases h)
        · by_cases three : j = 3
          · subst j
            exact absurd live.2.2 (by intro h; cases h)
          · have entry := live.1
            simp [successor, vacated, oldLeft, census, withHold, heldGraph, ReaderDuty.seat,
              pinned, Replacement.reading, Replacement.staged, put, three, four, one, zero] at entry
  · rintro (⟨rfl, rfl⟩ | ⟨rfl, rfl⟩)
    · exact ⟨rfl, rfl, rfl⟩
    · exact ⟨rfl, rfl, rfl⟩

theorem successor_shape :
    (successor db fresh).database = db ∧ (successor db fresh).head = 15 ∧
    (successor db fresh).floor = 11 ∧ (successor db fresh).epoch = some 2 ∧
    trimBound (successor db fresh) = 11 :=
  ⟨rfl, rfl, rfl, rfl, vacated_bound db fresh⟩

/-- Rights an observer holds in the census, for lane 15. -/
inductive Observer where
  | previous
  | history
  | current
  deriving DecidableEq

def Observer.id : Observer → RootId
  | .previous => 1
  | .history => 3
  | .current => 4

def Observer.root (db fresh : Core.Incarnation) : Observer → Reclaim.Root
  | .previous => oldReader db
  | .history => hold
  | .current => newReader fresh

def Observer.first : Observer → Nat
  | .previous => 1
  | .history => 7
  | .current => 12

/-- Every observer is live at once with its own first readable position, each
vetoes trim past its predecessor, and only the current observer survives the
handover. -/
theorem observer_map (o : Observer) :
    (census db fresh).live o.id (o.root db fresh) ∧
    (o.root db fresh).target.suffix = some o.first ∧
    trimBound (census db fresh) < o.first ∧
    ((successor db fresh).live o.id (o.root db fresh) ↔ o = .current) := by
  have zero := census_bound db fresh
  cases o
  · refine ⟨⟨rfl, rfl, rfl⟩, rfl, by rw [zero]; decide, fun live => ?_, fun h => by cases h⟩
    exact absurd live.2.2 (by intro h; cases h)
  · refine ⟨⟨rfl, rfl, rfl⟩, rfl, by rw [zero]; decide, fun live => ?_, fun h => by cases h⟩
    exact absurd live.2.2 (by intro h; cases h)
  · exact ⟨⟨rfl, rfl, rfl⟩, rfl, by rw [zero]; decide, fun _ => rfl, fun _ => ⟨rfl, rfl, rfl⟩⟩

/-- Stale release: a delayed duplicate of either old release is the identity
step on the successor census. -/
theorem stale_releases :
    Reclaim.apply (successor db fresh) none (.release 1 .released) = .ok (successor db fresh) ∧
    Reclaim.apply (successor db fresh) none (.release 3 .released) = .ok (successor db fresh) :=
  ⟨ReaderDuty.stale_release (successor_inv db fresh) (.inr (by intro h; cases h)),
    ReaderDuty.stale_release (successor_inv db fresh) (.inr (by intro h; cases h))⟩

def rejoined : Reclaim.State :=
  let s := successor db fresh
  { s with roots := put 5 (some ⟨.session db, replayTarget 11⟩) s.roots }

/-- Separating history. The old session asks again: the delayed request for its
original offset is refused, a request at the checkpoint under a new ID is
admitted, and the stale release of ID 1 then leaves that new root in force,
still vetoing trim past eleven. Release names an ID, never a session. -/
theorem rejoin :
    Reclaim.apply (successor db fresh) none (.retain (.session db) 5 (replayTarget 0)) =
      .error .belowFloor ∧
    Reclaim.apply (successor db fresh) none (.retain (.session db) 5 (replayTarget 11)) =
      .ok (rejoined db fresh) ∧
    Reclaim.apply (rejoined db fresh) none (.release 1 .released) = .ok (rejoined db fresh) ∧
    ReaderDuty.Due (rejoined db fresh) 5 db 11 ∧
    trimBound (rejoined db fresh) ≤ 11 := by
  have valid : (replayTarget 11).valid (successor db fresh) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : 12 = p := Option.some.inj same
    subst p
    exact (by decide : 11 < 12)
  have enter : Reclaim.apply (successor db fresh) none (.retain (.session db) 5 (replayTarget 11)) =
      .ok (rejoined db fresh) :=
    held_targets_admit (successor db fresh) (.session db) 5 (replayTarget 11) none
      (successor_inv db fresh) rfl rfl rfl valid rfl (by intro bad; cases bad)
      (suffix_covered db ⟨rfl, rfl, rfl⟩)
  have due : ReaderDuty.Due (rejoined db fresh) 5 db 11 := ⟨rfl, rfl, rfl⟩
  refine ⟨stale_reacquire (s := successor db fresh) (after := 0) (show 0 < 11 by decide)
      db 5 rfl rfl rfl, enter,
    ReaderDuty.stale_release (apply_sound enter).1 (.inr (by intro h; cases h)), due, ?_⟩
  exact Nat.le_of_lt_succ (remaining_pin (first := 12) due rfl (by decide)
    (show 12 ≤ 15 by decide))

def interrupted : Reclaim.State :=
  let s := successor db fresh
  { s with ended := put (.session fresh) (some .sessionExpired) s.ended }

theorem interrupted_ended (o : Reclaim.Owner) (other : o ≠ .session fresh) :
    (interrupted db fresh).ended o = (successor db fresh).ended o := by
  show put (Reclaim.Owner.session fresh) (some Reclaim.Reason.sessionExpired)
    (successor db fresh).ended o = _
  simp only [put]
  rw [ite_eq_right other]

/-- Interrupted reacquisition. The new session expires after enrolment. Its
reader stops counting, it cannot enrol again under any ID, and a successor
session can neither take over ID 4 nor its predecessor's old offset, but is
admitted at the checkpoint under a fresh ID. -/
theorem interruption (next : Core.Incarnation) (distinct : next ≠ fresh) :
    Reclaim.apply (successor db fresh) none (.endOwner (.session fresh) .sessionExpired) =
      .ok (interrupted db fresh) ∧
    ¬ (interrupted db fresh).live 4 (newReader fresh) ∧
    (interrupted db fresh).live 0 (basis db) ∧
    Reclaim.apply (interrupted db fresh) none (.retain (.session fresh) 6 (replayTarget 11)) =
      .error (.ended .sessionExpired) ∧
    Reclaim.apply (interrupted db fresh) none (.retain (.session next) 4 (replayTarget 11)) =
      .error .reused ∧
    Reclaim.apply (interrupted db fresh) none (.retain (.session next) 6 (replayTarget 0)) =
      .error .belowFloor ∧
    Reclaim.apply (interrupted db fresh) none (.retain (.session next) 6 (replayTarget 11)) =
      .ok { interrupted db fresh with
        roots := put 6 (some ⟨.session next, replayTarget 11⟩) (interrupted db fresh).roots } := by
  have stop := ReaderDuty.end_session (epoch := none) (why := .sessionExpired)
    (successor_inv db fresh) (show (successor db fresh).ended (.session fresh) = none from rfl)
  have legal := (apply_sound stop).1
  have gone : (interrupted db fresh).ended (.session fresh) = some .sessionExpired := by
    simp [interrupted, put]
  have active : (interrupted db fresh).ended (.session next) = none :=
    (interrupted_ended db fresh (.session next) (fun h => distinct (Reclaim.Owner.session.inj h))).trans rfl
  have kept : (interrupted db fresh).live 0 (basis db) :=
    ⟨rfl, (interrupted_ended db fresh (.recovery 11) (by simp)).trans rfl, rfl⟩
  have valid : (replayTarget 11).valid (interrupted db fresh) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : 12 = p := Option.some.inj same
    subst p
    exact (by decide : 11 < 12)
  refine ⟨stop, ?_, kept, ReaderDuty.ended_refuses gone,
    ReaderDuty.reused_refuses active (by intro h; cases h),
    stale_reacquire (s := interrupted db fresh) (after := 0) (show 0 < 11 by decide)
      next 6 active rfl rfl,
    held_targets_admit (interrupted db fresh) (.session next) 6 (replayTarget 11) none legal
      active rfl rfl valid rfl (by intro bad; cases bad) (suffix_covered db kept)⟩
  intro live
  have off := live.2.1
  rw [show (newReader fresh).owner = .session fresh from rfl, gone] at off
  cases off

/-!
The replica offsets carry the same census, one slot per reader ID.
The old offset fences the gate at zero, the hold at six after the old release,
and the new reader never below the checkpoint. Authorization then refuses the
old offset before completion, and a successor slot enters at the checkpoint.
-/
namespace Offsets

open ReplicaTrimAdmission

def published : ReplicaTrimAdmission.State Nat :=
  { Replacement.predecessor 0 with checkpoint := 11 }

def slots : ReplicaTrimAdmission.State Nat :=
  setHold (setHold (setHold published 1 (some 0)) 3 (some 6)) 4 (some 11)

def slotsOld : ReplicaTrimAdmission.State Nat := setHold slots 1 none

def slotsVacated : ReplicaTrimAdmission.State Nat := setHold slotsOld 3 none

def authorized : ReplicaTrimAdmission.State Nat := { slotsVacated with authorized := 11 }

def completed : ReplicaTrimAdmission.State Nat := { authorized with floor := 11 }

theorem gate :
    ReplicaTrimAdmission.Reachable slots ∧
    (∀ k, mayAuthorize slots k ↔ k ≤ 0) ∧
    ReplicaTrimAdmission.Step slots slotsOld ∧
    (∀ k, mayAuthorize slotsOld k ↔ k ≤ 6) ∧
    ReplicaTrimAdmission.Step slotsOld slotsVacated ∧
    (∀ k, mayAuthorize slotsVacated k ↔ k ≤ 11) ∧
    ReplicaTrimAdmission.Step slotsVacated authorized ∧
    ¬ mayAcquire authorized 0 ∧
    ReplicaTrimAdmission.Step authorized completed ∧
    ReplicaTrimAdmission.Reachable (setHold completed 6 (some 11)) := by
  have start : ReplicaTrimAdmission.Reachable published :=
    .next .start (.publish _ 11 (by decide))
  have one : ReplicaTrimAdmission.Reachable (setHold published 1 (some 0)) :=
    start.next (.acquire _ 1 0 rfl (Nat.zero_le _) (Nat.le_refl _))
  have three : ReplicaTrimAdmission.Reachable (setHold (setHold published 1 (some 0)) 3 (some 6)) :=
    one.next (.acquire _ 3 6 rfl (by decide) (Nat.zero_le _))
  have all : ReplicaTrimAdmission.Reachable slots :=
    three.next (.acquire _ 4 11 rfl (Nat.le_refl _) (Nat.zero_le _))
  have oldIff : ∀ k, mayAuthorize slotsOld k ↔ k ≤ 6 := by
    intro k
    refine ⟨fun h => h 3 6 rfl, fun hk j n live => ?_⟩
    by_cases four : j = 4
    · subst j
      have eq : 11 = n := Option.some.inj live
      omega
    · by_cases three : j = 3
      · subst j
        have eq : 6 = n := Option.some.inj live
        omega
      · by_cases one : j = 1
        · subst j
          cases live
        · simp [slotsOld, slots, published, Replacement.predecessor, setHold, four, three, one]
            at live
  have vacatedIff : ∀ k, mayAuthorize slotsVacated k ↔ k ≤ 11 := by
    intro k
    refine ⟨fun h => h 4 11 rfl, fun hk j n live => ?_⟩
    by_cases four : j = 4
    · subst j
      have eq : 11 = n := Option.some.inj live
      omega
    · by_cases three : j = 3
      · subst j
        cases live
      · by_cases one : j = 1
        · subst j
          cases live
        · simp [slotsVacated, slotsOld, slots, published, Replacement.predecessor, setHold, four,
            three, one] at live
  have auth : ReplicaTrimAdmission.Step slotsVacated authorized :=
    .authorize _ 11 (Nat.zero_le _) (Nat.le_refl _) ((vacatedIff 11).mpr (Nat.le_refl _))
  have done : ReplicaTrimAdmission.Step authorized completed :=
    .complete _ 11 (Nat.le_refl _)
  have finished : ReplicaTrimAdmission.Reachable completed :=
    (((all.next (.release _ 1)).next (.release _ 3)).next auth).next done
  refine ⟨all, fun k => ⟨fun h => h 1 0 rfl, fun hk _ n _ => Nat.le_trans hk (Nat.zero_le n)⟩,
    .release _ 1, oldIff, .release _ 3, vacatedIff, auth,
    fun h => absurd h (by decide : ¬ 11 ≤ 0), done, ?_⟩
  exact finished.next (.acquire _ 6 11 rfl (Nat.le_refl _) (Nat.le_refl _))

end Offsets

end

#print axioms enter_hold
#print axioms enter_new
#print axioms census_bound
#print axioms leave_old_second
#print axioms old_left_bound
#print axioms vacated_bound
#print axioms successor_live_iff
#print axioms successor_shape
#print axioms observer_map
#print axioms stale_releases
#print axioms rejoin
#print axioms interruption
#print axioms Offsets.gate

end RTDB.System.Multi.ReaderCensus
