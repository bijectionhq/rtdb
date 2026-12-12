import RTDB.Recovery.Cursor

namespace RTDB.Recovery.Readiness

inductive Verdict where
  | regressed
  | writable (cut : Nat)
  | fresh (cut : Nat)
  | replaying (cut target : Nat)
  | atCut (cut : Nat)
  deriving DecidableEq, Repr

def readiness (cut head : Nat) (linearizable : Bool) (sealedMine : Option Nat)
    (target : Nat) (writer : Bool) : Verdict :=
  if linearizable = true ∧ head < cut then .regressed
  else if writer = true ∧ sealedMine = some cut then .writable cut
  else if linearizable = true ∧ cut = head then .fresh cut
  else if cut < target then .replaying cut target
  else .atCut cut

theorem readiness_regressed_iff_linearizable_below
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    readiness cut head linearizable sealedMine target writer = .regressed ↔
      linearizable = true ∧ head < cut := by
  unfold readiness
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all

theorem readiness_writable_iff
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    readiness cut head linearizable sealedMine target writer = .writable cut ↔
      ¬ (linearizable = true ∧ head < cut) ∧ writer = true ∧ sealedMine = some cut := by
  unfold readiness
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all

theorem readiness_fresh_iff
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    readiness cut head linearizable sealedMine target writer = .fresh cut ↔
      linearizable = true ∧ cut = head ∧ ¬ (writer = true ∧ sealedMine = some cut) := by
  unfold readiness
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all <;> omega

theorem readiness_honest
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    (∀ c, readiness cut head linearizable sealedMine target writer = .writable c →
      c = cut ∧ writer = true ∧ sealedMine = some c) ∧
    (∀ c, readiness cut head linearizable sealedMine target writer = .fresh c →
      linearizable = true ∧ c = cut ∧ c = head) ∧
    (readiness cut head linearizable sealedMine target writer = .regressed ↔
      linearizable = true ∧ head < cut) := by
  refine ⟨?_, ?_, readiness_regressed_iff_linearizable_below ..⟩
  · intro c verdict
    unfold readiness at verdict
    split at verdict
    · contradiction
    · split at verdict
      · simp_all
      · split at verdict
        · contradiction
        · split at verdict <;> contradiction
  · intro c verdict
    unfold readiness at verdict
    split at verdict
    · contradiction
    · split at verdict
      · contradiction
      · split at verdict
        · simp_all
        · split at verdict <;> contradiction

theorem activated_writer_uses_replayed_image
    (applyEntry : S → E → S) (init : S) (source : List E) (state : Cursor.Folded S)
    (head target served : Nat) (linearizable writer : Bool) (sealedMine : Option Nat)
    (installed : Cursor.Agrees applyEntry init source state)
    (ready : readiness state.cut head linearizable sealedMine target writer = .writable served) :
    writer = true ∧ sealedMine = some served ∧ served ≤ source.length ∧
      state.value = (source.take served).foldl applyEntry init := by
  obtain ⟨rfl, leading, sealed⟩ := (readiness_honest state.cut head target linearizable writer sealedMine).1 served ready
  exact ⟨leading, sealed, installed.1, installed.2⟩

/-- SHARD-v1 F1 (engine audit A49): `head` is the log head's frontier, `stream.version(head)`. Against the log head
`headLsn` under the aligned map `version = lsn + offset`, readiness reads the head as its version. -/
def readinessAtLogHead (cut headLsn offset : Nat) (linearizable : Bool) (sealedMine : Option Nat)
    (target : Nat) (writer : Bool) : Verdict :=
  readiness cut (headLsn + offset) linearizable sealedMine target writer

/-- With `d = 0` the existing statement is the instance. -/
theorem readiness_at_offset_zero_is_the_existing_statement (cut head : Nat) (linearizable : Bool)
    (sealedMine : Option Nat) (target : Nat) (writer : Bool) :
    readinessAtLogHead cut head 0 linearizable sealedMine target writer =
      readiness cut head linearizable sealedMine target writer := rfl

/-- Under `d > 0` a linearizable reader at the head's frontier is fresh, and passing the raw log head regresses it. -/
theorem a_reader_at_the_head_frontier_is_fresh (head offset : Nat) (positive : 0 < offset) :
    readinessAtLogHead (head + offset) head offset true none (head + offset) false = .fresh (head + offset) ∧
      readiness (head + offset) head true none (head + offset) false = .regressed := by
  constructor
  · unfold readinessAtLogHead readiness
    rw [ite_eq_right (fun held => Nat.lt_irrefl _ held.2), ite_eq_right (fun held => Bool.false_ne_true held.1),
      ite_eq_left ⟨rfl, rfl⟩]
  · have below : head < head + offset := by omega
    unfold readiness
    rw [ite_eq_left ⟨rfl, below⟩]

end RTDB.Recovery.Readiness
