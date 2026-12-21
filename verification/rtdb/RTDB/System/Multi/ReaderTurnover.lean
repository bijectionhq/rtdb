import RTDB.System.Multi.RewriteDrain
import RTDB.Reclaim.Process

set_option autoImplicit false

namespace RTDB.System.Multi.ReaderTurnover

noncomputable section

open RTDB.Reclaim
open RewriteDrain (successorSession)
open RewriteDrain.OrdinarySlot

set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

def successor : Native.Ledger := { registered with revision := 8, epoch := some 4 }

def slow : LocalRoot := ⟨24, 1, true, 1⟩
def table : RootTable := ⟨[slow], ⟨24, []⟩, none⟩
def offer := table.propose 28 1
def waiting : RootTable := { table with pending := some offer }

/-- Encode an exact exception before the suffix, using the same session.
An acknowledgement here is indexed by the actual committed replacement. -/
def replace (c : Cover) : Native.CAS :=
  ⟨16, 8, 9, some 4, 28, .session successorSession (.replace
    ⟨9, c.exact.map (fun p => ⟨p, some p⟩) ++ [⟨c.first, none⟩]⟩)⟩

def renewed : Native.Ledger :=
  { successor with revision := 9, sessions :=
    [(successorSession, .active ⟨9, [⟨24, some 24⟩, ⟨28, none⟩]⟩)] }

def committed (c : Cover) : Prop := successor.commit (replace c) = .ok renewed

theorem adoption :
    registered.commit ⟨15, 7, 8, some 4, 28, .install⟩ = .ok successor ∧
    offer = ⟨28, [24]⟩ ∧ acknowledge waiting offer committed ∧
    ({ waiting with published := offer, pending := none } : RootTable).valid ∧
    renewed.checkLocalCoverage (row 17 .admitSlot (some ⟨9, 24⟩)) ⟨9, 24⟩ = .ok () ∧
    (renewed.checkLocalCoverage (row 17 .admitSlot (some ⟨9, 25⟩)) ⟨9, 25⟩).toOption = none ∧
    ¬ ({ waiting with pending := some ⟨28, []⟩ } : RootTable).valid := by
  have valid : waiting.valid := by
    intro root h
    have eq : root = slow := List.mem_singleton.mp h
    subst root
    refine ⟨.inl (Nat.le_refl _), ?_⟩
    intro c pendingEq
    have same : offer = c := Option.some.inj pendingEq
    rw [← same]
    exact proposal_covers_local (table := table) (root := slow) (by simp [table])
  have ack : acknowledge waiting offer committed := ⟨rfl, rfl⟩
  refine ⟨rfl, rfl, ack, (adopt_sound valid ack).1, rfl, rfl, ?_⟩
  intro bad
  have includes := (bad slow (by simp [waiting, table])).2 ⟨28, []⟩ rfl
  simp [Cover.includes, slow] at includes

theorem drop_iff (root : LocalRoot) :
    dropLocal root = none ↔ root.inFlight = 0 :=
  ⟨drop_local_waits_for_drain, fun h => by simp [dropLocal, h]⟩

def expire (revision : Nat) : Native.CAS :=
  ⟨18, 9, 10, some 4, 28, .session successorSession (.expire revision)⟩

def expired : Native.Ledger :=
  { renewed with revision := 10, sessions := [(successorSession, .expired)] }

/-- Fix every other CAS field, including the session and installed epoch.
The committed renewal is the unique successful comparison. -/
theorem expiry_iff (observed : Nat) (after : Native.Ledger) :
    renewed.commit (expire observed) = .ok after ↔ observed = 9 ∧ after = expired := by
  -- Expose only the variable guard in the two nested Except binds.
  let outcome (ok : Bool) : Except String Native.Ledger := do
    let edit : Except String (Option Native.SessionState) := do
      Native.guard ok "session expiry compares an old renewal"
      return some .expired
    let current ← edit
    return { renewed with revision := 10, sessions :=
      current.elim [] (fun state => [(successorSession, state)]) }
  change outcome (9 == observed) = .ok after ↔ _
  constructor
  · intro accepted
    cases cmp : (9 == observed) with
    | false =>
      rw [cmp] at accepted
      have refused : outcome false = .error "session expiry compares an old renewal" := rfl
      rw [refused] at accepted
      cases accepted
    | true =>
      rw [cmp] at accepted
      have success : outcome true = .ok expired := rfl
      exact ⟨(beq_iff_eq.mp cmp).symm, Except.ok.inj (accepted.symm.trans success)⟩
  · rintro ⟨rfl, rfl⟩
    rfl

/-- The successor compares the acknowledged renewal, not the revision
at enrollment. The CAS does not observe elapsed time or local IO. -/
theorem expiryAfterRenewal :
    committed offer ∧ (renewed.commit (expire 7)).toOption = none ∧
    renewed.commit (expire 9) = .ok expired ∧
    (expired.checkLocalCoverage (row 19 .admitSlot (some ⟨10, 24⟩)) ⟨10, 24⟩).toOption = none ∧
    dropLocal slow = some slow ∧
    (Native.verifyLocal (pending ++ [row 19 .drop])).toOption = none ∧
    Native.verifyLocal (pending ++ [row 19 .drain, row 20 .drop]) = .ok () :=
  ⟨adoption.2.2.1.2, rfl, (expiry_iff 9 expired).mpr ⟨rfl, rfl⟩, rfl, rfl, rfl, rfl⟩

namespace Offset
open ReplicaTrimAdmission
def checkpoint : ReplicaTrimAdmission.State Nat :=
  { ReplicaTrimAdmission.initial with checkpoint := 24 }
def permitted24 : ReplicaTrimAdmission.State Nat := { checkpoint with authorized := 24 }

def held24 := setHold permitted24 2 (some 24)
def published28 : ReplicaTrimAdmission.State Nat := { held24 with checkpoint := 28 }
def released := setHold published28 2 none

/-- Publishing again does not advance this reader's held offset.
Only the offset gate is decided here, independently of graph reach. -/
theorem authorization :
    Reachable published28 ∧ published28.held 2 = some slow.cut ∧
    (∀ k, mayAuthorize published28 k ↔ k ≤ slow.cut) ∧
    ReplicaTrimAdmission.Step published28 released ∧
    ReplicaTrimAdmission.Step released { released with authorized := 28 } ∧
    released.floor = 0 := by
  have pub : Reachable checkpoint := .next .start (.publish _ 24 (by decide))
  have prev : Reachable permitted24 := pub.next (.authorize _ 24 (by decide)
    (Nat.le_refl _) (by intro i n h; cases h))
  have enter : ReplicaTrimAdmission.Step permitted24 held24 :=
    .acquire _ 2 24 rfl (Nat.le_refl _) (Nat.le_refl _)
  have reach : Reachable published28 := (prev.next enter).next (.publish _ 28 (by decide))
  have empty : ∀ i, released.held i = none := by
    intro i
    by_cases two : i = 2 <;>
      simp [released, published28, held24, permitted24, checkpoint,
        ReplicaTrimAdmission.initial, setHold, two]
  refine ⟨reach, rfl, ?_, .release _ 2, .authorize _ 28 (by decide) (Nat.le_refl _) ?_, rfl⟩
  · intro k
    exact ⟨fun h => h 2 24 rfl,
      fun h i n active => h.trans ((reachable_admission_is_safe reach).2.2 i n active)⟩
  · intro i n active
    rw [empty] at active
    cases active

end Offset
end
end RTDB.System.Multi.ReaderTurnover
