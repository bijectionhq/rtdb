import RTDB.Writer.RecordCharge

/-!
# How many witnesses a sealed frame folds

A frame charges 24 bytes per witness it folds (`RTDB.Writer.RecordCharge.charge_whole`). The witnesses are the seat's
pending list, `WitnessedTime` (rust/crates/log/src/signed_time.rs):

* `carry n`: a frame sealed at `n` folds every pending witness and marks `n` on each (`unfolded_under`). It clears
  none, so each member of a group folds the same list again (`counts_eq`);
* `bare n`: a frame that folds none, a `RootPublish`, clears stale marks at `n` (`uncarry`);
* `ack first last`: an observed append first clears the witnesses carried in `first..=last`, then adds its own
  (`VerifiedGroupObservation::observe`, rust/crates/log/src/segment_log.rs: `committed`, then `observe_verified`);
* `discard head`: a refused or withdrawn preparation drops marks above `head` and keeps every witness
  (`discard_carried_above`).

The link area `carried_marks` binds `covers` to `signed_time/carried_marks.rs`.

A new seat starts with an empty list (rust/crates/writer/src/pipeline/seat.rs). An unknown append adds nothing here,
since only a verified acknowledgement does; recovery's `settle_recovered` only removes witnesses.

After a frame sealed behind every earlier acknowledgement is itself acknowledged, exactly one witness is pending
(`settle_one`), so the third row of a seat whose first two were sent in turn folds one (`third`). Pipelining the second
behind the first leaves two (`pipelined`), as does a `RootPublish` (`published`). A seat never holds more witnesses than
the acknowledgements it observed (`run_length`).
-/

namespace RTDB.Writer.FoldedCount

structure Pending where
  through : Nat
  carried : List Nat
  deriving DecidableEq, Repr

abbrev Held := List Pending

def carry (n : Nat) (s : Held) : Held := s.map fun p => ⟨p.through, n :: p.carried⟩

def bare (n : Nat) (s : Held) : Held := s.map fun p => ⟨p.through, p.carried.filter fun x => x != n⟩

def covers (first last : Nat) (p : Pending) : Bool :=
  p.carried.any fun x => decide (first ≤ x) && decide (x ≤ last)

def ack (first last : Nat) (s : Held) : Held := (s.filter fun p => !covers first last p) ++ [⟨last, []⟩]

def discard (head : Nat) (s : Held) : Held := s.map fun p => ⟨p.through, p.carried.filter fun x => decide (x ≤ head)⟩

theorem carry_length (n : Nat) (s : Held) : (carry n s).length = s.length := by simp [carry]

theorem bare_length (n : Nat) (s : Held) : (bare n s).length = s.length := by simp [bare]

/-- A refused preparation leaves the count, so the same frame sealed again folds as many. -/
theorem discard_length (head : Nat) (s : Held) : (discard head s).length = s.length := by simp [discard]

theorem ack_length (first last : Nat) (s : Held) : (ack first last s).length ≤ s.length + 1 := by
  have h := List.length_filter_le (fun p => !covers first last p) s
  simp only [ack, List.length_append, List.length_cons, List.length_nil]
  omega

theorem carried_cleared (n first last : Nat) (lo : first ≤ n) (hi : n ≤ last) : ∀ s : Held,
    (carry n s).filter (fun p => !covers first last p) = []
  | [] => rfl
  | p :: s => by
      have ih := carried_cleared n first last lo hi s
      have c : covers first last ⟨p.through, n :: p.carried⟩ = true := by simp [covers, lo, hi]
      show List.filter (fun p => !covers first last p) (⟨p.through, n :: p.carried⟩ :: carry n s) = []
      rw [List.filter_cons]
      simp only [c, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
      exact ih

/-- Acknowledging a group with a member sealed behind every pending witness leaves only the group's own. -/
theorem settle_one (n first last : Nat) (lo : first ≤ n) (hi : n ≤ last) (s : Held) :
    ack first last (carry n s) = [⟨last, []⟩] := by
  exact congrArg (fun rest : Held => rest ++ [⟨last, []⟩]) (carried_cleared n first last lo hi s)

inductive Event where
  | carry (n : Nat)
  | bare (n : Nat)
  | ack (first last : Nat)
  | discard (head : Nat)
  deriving DecidableEq, Repr

def step (s : Held) : Event → Held
  | .carry n => FoldedCount.carry n s
  | .bare n => FoldedCount.bare n s
  | .ack first last => FoldedCount.ack first last s
  | .discard head => FoldedCount.discard head s

def run : Held → List Event → Held
  | s, [] => s
  | s, e :: es => run (step s e) es

def acks : List Event → Nat
  | [] => 0
  | .ack _ _ :: es => 1 + acks es
  | .carry _ :: es => acks es
  | .bare _ :: es => acks es
  | .discard _ :: es => acks es

theorem run_length : ∀ (es : List Event) (s : Held), (run s es).length ≤ s.length + acks es
  | [], _ => Nat.le_refl _
  | .carry n :: es, s => by
      have ih := run_length es (carry n s)
      rw [carry_length] at ih
      exact ih
  | .bare n :: es, s => by
      have ih := run_length es (bare n s)
      rw [bare_length] at ih
      exact ih
  | .discard n :: es, s => by
      have ih := run_length es (discard n s)
      rw [discard_length] at ih
      exact ih
  | .ack first last :: es, s => by
      have ih := run_length es (ack first last s)
      have one := ack_length first last s
      show (run (ack first last s) es).length ≤ s.length + (1 + acks es)
      omega

/-- A boundary at `n + 1` and a claim at `n + 2`, each sent after the previous acknowledgement. -/
def inTurn (n : Nat) : List Event :=
  [.carry (n + 1), .ack (n + 1) (n + 1), .carry (n + 2), .ack (n + 2) (n + 2)]

/-- The row after them folds exactly one witness, whatever the seat held before. -/
theorem third (n : Nat) (s : Held) : (run s (inTurn n)).length = 1 := by
  have one := settle_one (n + 2) (n + 2) (n + 2) (Nat.le_refl _) (Nat.le_refl _)
    (ack (n + 1) (n + 1) (carry (n + 1) s))
  show (ack (n + 2) (n + 2) (carry (n + 2) (ack (n + 1) (n + 1) (carry (n + 1) s)))).length = 1
  exact congrArg List.length one

/-- The claim sealed before the boundary's acknowledgement does not carry its witness, so the third row folds two. -/
theorem pipelined : (run [] [.carry 21, .carry 22, .ack 21 21, .ack 22 22]).length = 2 := by decide

/-- A `RootPublish` folds none: the row after its acknowledgement folds two, and the row after that one. -/
theorem published :
    (run [] (inTurn 20 ++ [.bare 23, .ack 23 23])).length = 2 ∧
    (run [] (inTurn 20 ++ [.bare 23, .ack 23 23, .carry 24, .ack 24 24])).length = 1 := by
  decide

/-- The witnesses each member of a group sealed at `ns` folds. -/
def counts : List Nat → Held → List Nat
  | [], _ => []
  | n :: ns, s => s.length :: counts ns (carry n s)

/-- Every member folds the whole list, so a group of `m` frames charges its witnesses `m` times. -/
theorem counts_eq : ∀ (ns : List Nat) (s : Held), counts ns s = List.replicate ns.length s.length
  | [], _ => rfl
  | n :: ns, s => by
      have ih := counts_eq ns (carry n s)
      rw [carry_length] at ih
      show s.length :: counts ns (carry n s) = s.length :: List.replicate ns.length s.length
      rw [ih]

end RTDB.Writer.FoldedCount
