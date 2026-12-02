import RTDB.Reclaim.Step

namespace RTDB.Reclaim

def TrimSafe (s : State) (through : Position) : Prop :=
  ∀ pos, 0 < pos → pos ≤ through → ¬ s.reach (.pos pos)

private noncomputable def maxPrefix (safe : Nat → Prop) : Nat → Nat
  | 0 => 0
  | n + 1 => by
    classical
    exact if safe (n + 1) then n + 1 else maxPrefix safe n

private theorem maxPrefix_safe (safe : Nat → Prop) (zero : safe 0) (n : Nat) :
    safe (maxPrefix safe n) := by
  classical
  induction n with
  | zero => exact zero
  | succ n ih =>
    by_cases h : safe (n + 1)
    · simp [maxPrefix, h]
    · simpa [maxPrefix, h] using ih

private theorem maxPrefix_max (safe : Nat → Prop) (n t : Nat) (bounded : t ≤ n)
    (eligible : safe t) : t ≤ maxPrefix safe n := by
  classical
  induction n with
  | zero => simpa [maxPrefix] using bounded
  | succ n ih =>
    by_cases h : safe (n + 1)
    · simpa [maxPrefix, h] using bounded
    · have ne : t ≠ n + 1 := fun same => h (same ▸ eligible)
      have lo : t ≤ n := by omega
      simpa [maxPrefix, h] using ih lo

noncomputable def trimBound (s : State) : Position := maxPrefix (TrimSafe s) s.head

theorem trim_bound_safe (s : State) : TrimSafe s (trimBound s) := by
  exact maxPrefix_safe (TrimSafe s)
    (fun n positive zero => False.elim (Nat.not_lt_zero 0 (Nat.lt_of_lt_of_le positive zero))) s.head

theorem trim_bound_max {s : State} {through : Position} (applied : through ≤ s.head)
    (safe : TrimSafe s through) : through ≤ trimBound s :=
  maxPrefix_max (TrimSafe s) s.head through applied safe

structure ClosureComplete (s : State) (id : RootId) (checkpoint : Position) : Prop where
  root : ∃ value ckpt, s.live id value ∧ value.owner = .recovery ckpt ∧
    value.target.suffix = some (checkpoint + 1) ∧ s.known value.target

theorem recovery_suffix_reached {s : State} {id : RootId} {checkpoint p : Position}
    (complete : ClosureComplete s id checkpoint) (later : checkpoint < p)
    (applied : p ≤ s.head) : s.reach (.pos p) := by
  obtain ⟨root, _, live, _, suffix, _⟩ := complete.root
  apply Reach.seed
  exact Or.inr (Or.inr ⟨id, root, live, Or.inr (Or.inr ⟨checkpoint + 1, p, suffix, rfl, Nat.succ_le_of_lt later, applied⟩)⟩)

theorem recovery_not_trimmed {s : State} {id : RootId} {checkpoint p : Position}
    (complete : ClosureComplete s id checkpoint) (later : checkpoint < p) (applied : p ≤ s.head) :
    ¬ p ≤ trimBound s := by
  intro trimmed
  exact trim_bound_safe s p (Nat.lt_of_le_of_lt (Nat.zero_le checkpoint) later) trimmed (recovery_suffix_reached complete later applied)

theorem authenticated_checkpoint_dependencies {s : State} {id : RootId} {root : Root}
    {image : Name} {required : Names} (live : s.live id root) (imagePinned : image ∈ root.target.names)
    (complete : ∀ name, required name → Reach s.edges (· = image) name) :
    Subset required s.reach := by
  intro name member
  have pin : s.reach image := .seed (Or.inr (Or.inr ⟨id, root, live, Or.inl imagePinned⟩))
  exact closure_least
    (edges := s.edges) (closed := s.reach)
    (fun x (here : x = image) => here.symm ▸ pin)
    (fun _ _ reaches edge => .edge reaches edge) name (complete name member)

theorem active_recovery_survives_trim {s : State} {id : RootId} {checkpoint : Position}
    (complete : ClosureComplete s id checkpoint) (inv : s.inv)
    (inHistory : checkpoint < s.head) : s.floor ≤ checkpoint := by
  apply Classical.byContradiction
  intro passed
  have reached := recovery_suffix_reached (p := checkpoint + 1) complete
    (Nat.lt_succ_self checkpoint) (Nat.succ_le_of_lt inHistory)
  have past := Nat.succ_le_of_lt (Nat.lt_of_not_ge passed)
  exact inv.2.1 (checkpoint + 1) (Nat.zero_lt_succ _) past reached

def trimBoundSrc (resolved firstReached : Option Nat) : Option Nat :=
  resolved.bind fun watermark =>
    match firstReached with
    | none => some watermark
    | some 0 => none
    | some (Nat.succ before) => some (min watermark before)

theorem trim_bound_src_safe {resolved firstReached : Option Nat} {through : Nat}
    (allowed : trimBoundSrc resolved firstReached = some through) :
    (∃ watermark, resolved = some watermark ∧ through ≤ watermark) ∧
      ∀ retained, firstReached = some retained → through < retained := by
  cases resolved with
  | none => simp [trimBoundSrc] at allowed
  | some watermark =>
    cases firstReached with
    | none =>
      simp [trimBoundSrc] at allowed
      subst through
      exact ⟨⟨watermark, rfl, Nat.le_refl _⟩, by simp⟩
    | some retained =>
      cases retained with
      | zero => simp [trimBoundSrc] at allowed
      | succ before =>
        simp [trimBoundSrc] at allowed
        subst through
        refine ⟨⟨watermark, rfl, Nat.min_le_left _ _⟩, ?_⟩
        intro retained same
        have eq := Option.some.inj same
        subst retained
        exact Nat.lt_succ_of_le (Nat.min_le_right _ _)

end RTDB.Reclaim
