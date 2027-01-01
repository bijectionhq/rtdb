/-! One decision per retry key along one log.

A writer decides a keyed request only at a head that shows no receipt of the key and whose folded keeper bound has not
reached the key's horizon. Everything else that happens to a head replaces it: compaction, a fold of a keeper bound,
an in-place restore, a reopened root, a successor's takeover. Such a replacement may drop a receipt only where some
root it was planned at had reached the key's horizon, and it may not lower the bound.

`rust/crates/domain/src/retry_identity/ledger.rs#RetryIdentity::expired_horizon` and
`rust/crates/tx/src/transact/receipts/retained.rs#above_floor` judge the horizon before the row is read.
`rust/crates/domain/src/retry_identity/ledger.rs#retain_unexpired` drops only rows its planning root has reached.
`rust/crates/fold-persisted/src/witness.rs#HeadWitness::owes` gives the bound owed on replacement
(`verification/verus/decided_once/proof.rs#replace`).
`rust/crates/tx/src/transact/held.rs#Held::replaced` checks the cut.
`Run.judged` states the per-write check of `verification/verus/decided_once/proof.rs#decides_at_its_own_head`.

A state here is the head of one branch of the log. A crash that loses an unacknowledged suffix resumes from the state at
the surviving prefix, which is itself the end of a run. The theorem therefore holds of the journal and of each writer's
own log separately. -/

set_option autoImplicit false

namespace RTDB.Core.DecidedOnce

/-- Whether a folded bound has reached a horizon (`rust/crates/domain/src/retry_identity/ledger.rs#reached`).
A perpetual key has no horizon. -/
def Reached (horizon floor : Option Int) : Prop :=
  ∃ h lo, horizon = some h ∧ floor = some lo ∧ h ≤ lo

/-- Whether `next` refuses every key that `held` refuses (`rust/crates/fold-persisted/src/witness.rs#covering`). -/
def Covers (next held : Option Int) : Prop :=
  ∀ h, held = some h → ∃ n, next = some n ∧ h ≤ n

theorem Reached.mono {horizon next held : Option Int} (reached : Reached horizon held) (covers : Covers next held) :
    Reached horizon next := by
  obtain ⟨h, lo, hh, hlo, le⟩ := reached
  obtain ⟨n, hn, le'⟩ := covers lo hlo
  exact ⟨h, n, hh, hn, Int.le_trans le le'⟩

/-- The head at the end of one branch of the log. `decided p` is the slot decided at position `p`, a principal with its
key, and `present p` says that the head still shows the receipt of that decision, redacted or not. -/
structure State (K : Type) where
  next : Nat
  decided : Nat → Option K
  present : Nat → Prop
  floor : Option Int

inductive Step {K : Type} (horizon : K → Option Int) (s : State K) : State K → Prop
  /-- The lookup found no receipt, and the head's bound has not reached the horizon. -/
  | decide (k : K) (absent : ∀ p, s.present p → s.decided p ≠ some k) (live : ¬ Reached (horizon k) s.floor) :
      Step horizon s {
        next := s.next + 1
        decided := fun p => if p = s.next then some k else s.decided p
        present := fun p => p = s.next ∨ s.present p
        floor := s.floor }
  /-- A position that decides no keyed request, such as a control record or a stamped restore to the head. -/
  | other : Step horizon s { s with next := s.next + 1 }
  /-- Any replacement of the head at its own position. -/
  | install (present : Nat → Prop) (floor : Option Int) (covers : Covers floor s.floor)
      (dropped : ∀ p k, s.decided p = some k → s.present p → ¬ present p →
        ∃ planned, Reached (horizon k) planned ∧ Covers s.floor planned) :
      Step horizon s { s with present := present, floor := floor }

inductive Run {K : Type} (horizon : K → Option Int) : State K → Prop
  /-- A birth has decided nothing itself. What it inherits are receipts of another log. -/
  | birth (first : Nat) (floor : Option Int) :
      Run horizon { next := first, decided := fun _ => none, present := fun _ => False, floor := floor }
  | step {s t : State K} (run : Run horizon s) (step : Step horizon s t) : Run horizon t

structure Sound {K : Type} (horizon : K → Option Int) (s : State K) : Prop where
  fresh : ∀ p, s.next ≤ p → s.decided p = none
  /-- A decision whose receipt is gone is refused by its horizon at this head. -/
  kept : ∀ p k, s.decided p = some k → s.present p ∨ Reached (horizon k) s.floor
  once : ∀ i j k, s.decided i = some k → s.decided j = some k → i = j

theorem Step.sound {K : Type} {horizon : K → Option Int} {s t : State K} (step : Step horizon s t)
    (h : Sound horizon s) : Sound horizon t := by
  cases step with
  | decide k absent live =>
    have unseen : ∀ p, s.decided p ≠ some k := by
      intro p hp
      rcases h.kept p k hp with shown | reached
      · exact absent p shown hp
      · exact live reached
    refine ⟨?_, ?_, ?_⟩
    · intro p hp
      have hp : s.next + 1 ≤ p := hp
      have ne : p ≠ s.next := by omega
      show (if p = s.next then some k else s.decided p) = none
      rw [ite_eq_right ne]
      exact h.fresh p (by omega)
    · intro p k' hp
      have hp : (if p = s.next then some k else s.decided p) = some k' := hp
      by_cases here : p = s.next
      · exact Or.inl (Or.inl here)
      · rw [ite_eq_right here] at hp
        rcases h.kept p k' hp with shown | reached
        · exact Or.inl (Or.inr shown)
        · exact Or.inr reached
    · intro i j k' hi hj
      have hi : (if i = s.next then some k else s.decided i) = some k' := hi
      have hj : (if j = s.next then some k else s.decided j) = some k' := hj
      by_cases ei : i = s.next
      · by_cases ej : j = s.next
        · rw [ei, ej]
        · rw [ite_eq_left ei] at hi
          rw [ite_eq_right ej] at hj
          exact absurd (hj.trans hi.symm) (unseen j)
      · by_cases ej : j = s.next
        · rw [ite_eq_right ei] at hi
          rw [ite_eq_left ej] at hj
          exact absurd (hi.trans hj.symm) (unseen i)
        · rw [ite_eq_right ei] at hi
          rw [ite_eq_right ej] at hj
          exact h.once i j k' hi hj
  | other =>
    exact ⟨fun p hp => h.fresh p (Nat.le_of_succ_le hp), h.kept, h.once⟩
  | install present floor covers dropped =>
    refine ⟨h.fresh, ?_, h.once⟩
    intro p k hp
    have hp : s.decided p = some k := hp
    show present p ∨ Reached (horizon k) floor
    rcases h.kept p k hp with shown | reached
    · by_cases still : present p
      · exact Or.inl still
      · obtain ⟨planned, due, held⟩ := dropped p k hp shown still
        exact Or.inr ((due.mono held).mono covers)
    · exact Or.inr (reached.mono covers)

theorem Run.sound {K : Type} {horizon : K → Option Int} {s : State K} (run : Run horizon s) : Sound horizon s := by
  induction run with
  | birth first floor =>
    refine ⟨fun _ _ => rfl, fun p k hp => ?_, fun i j k hi _ => ?_⟩
    · have hp : (none : Option K) = some k := hp
      cases hp
    · have hi : (none : Option K) = some k := hi
      cases hi
  | step _ step ih => exact step.sound ih

/-- The same law over the records of a log: `f` is a log, `records` reads the decision a slot carries and `asked` is the
principal and key it answered. -/
theorem Run.one_in {K V R : Type} {horizon : K → Option Int} {s : State K} (run : Run horizon s)
    (records : V → Option R) (asked : R → K) (f : Nat → V) (n : Nat)
    (reads : ∀ i, 0 < i → i ≤ n → s.decided i = (records (f i)).map asked)
    (i j : Nat) (a b : R) (hi : 0 < i) (hin : i ≤ n) (hj : 0 < j) (hjn : j ≤ n)
    (ha : records (f i) = some a) (hb : records (f j) = some b) (same : asked a = asked b) : i = j := by
  apply run.sound.once i j (asked a)
  · rw [reads i hi hin, ha]
    rfl
  · rw [reads j hj hjn, hb, same]
    rfl

/-- What the head of a run shows when its writer decides `k`, in the terms of the log it ends. It is the check at each
write. The run need not contain the new decision, so this assumes nothing about it. -/
theorem Run.judged {K V R : Type} {horizon : K → Option Int} {s : State K} (run : Run horizon s)
    (records : V → Option R) (asked : R → K) (f : Nat → V) (n : Nat)
    (reads : ∀ i, 0 < i → i ≤ n → s.decided i = (records (f i)).map asked) {k : K}
    (absent : ∀ p, s.present p → s.decided p ≠ some k) (live : ¬ Reached (horizon k) s.floor) :
    ∃ (present : Nat → Prop) (floor : Option Int),
      (∀ i a, 0 < i → i ≤ n → records (f i) = some a → present i ∨ Reached (horizon (asked a)) floor) ∧
      (∀ i a, 0 < i → i ≤ n → records (f i) = some a → present i → asked a ≠ k) ∧
      ¬ Reached (horizon k) floor :=
  ⟨s.present, s.floor,
    fun i a pos within found =>
      run.sound.kept i (asked a) ((reads i pos within).trans (congrArg (Option.map asked) found)),
    fun i _ pos within found shown same =>
      absent i shown ((reads i pos within).trans
        ((congrArg (Option.map asked) found).trans (congrArg some same))),
    live⟩

/-- The bound is needed. After a compaction drops an expired receipt, the same head without its bound would pass both
tests and decide the key a second time. -/
theorem a_forgotten_floor_decides_twice :
    ∃ s : State Unit, Run (fun _ => some 5) s ∧ s.decided 1 = some () ∧
      (∀ p, s.present p → s.decided p ≠ some ()) ∧ ¬ Reached (some 5) none := by
  have born : Run (fun _ : Unit => some 5)
      { next := 1, decided := fun _ => none, present := fun _ => False, floor := none } := .birth 1 none
  have unreached : ¬ Reached (some 5) none := by
    intro reached
    obtain ⟨_, _, _, impossible, _⟩ := reached
    cases impossible
  have decided := born.step (.decide () (fun _ shown => False.elim shown) unreached)
  have folded := decided.step (.install (fun p => p = 1 ∨ False) (some 5)
    (fun h (held : none = some h) => by cases held)
    (fun _ _ _ shown gone => absurd shown gone))
  have compacted := folded.step (.install (fun _ => False) (some 5)
    (fun h held => ⟨h, held, Int.le_refl h⟩)
    (fun _ _ _ _ _ => ⟨some 5, ⟨5, 5, rfl, rfl, Int.le_refl 5⟩, fun h held => ⟨h, held, Int.le_refl h⟩⟩))
  exact ⟨_, compacted, rfl, fun _ shown => False.elim shown, unreached⟩

/-- A head's cut may pass only positions that decide nothing. Here the log decides the key at position 1, and a control
record moves the head past it as though it decided nothing. The head passes both tests and would decide the key a second
time. Production therefore moves the cut only by a checked decision or by the record of a stamped restore to the head,
and refuses it of any other control record (`Held::replaced`). -/
theorem a_cut_moved_over_a_decision_decides_twice :
    ∃ (s : State Unit) (log : Nat → Option Unit), Run (fun _ => none) s ∧ s.next = 2 ∧
      log 1 = some () ∧ s.decided 1 = none ∧
      (∀ p, s.present p → s.decided p ≠ some ()) ∧ ¬ Reached none s.floor := by
  have born : Run (fun _ : Unit => (none : Option Int))
      { next := 1, decided := fun _ => none, present := fun _ => False, floor := none } := .birth 1 none
  have passed := born.step .other
  refine ⟨_, fun _ => some (), passed, rfl, rfl, rfl, fun _ shown => False.elim shown, ?_⟩
  intro reached
  obtain ⟨_, _, impossible, _⟩ := reached
  cases impossible

end RTDB.Core.DecidedOnce
