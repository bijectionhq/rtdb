import Std

/-!
The bound of the placed reclaim certification register (`reclaim/src/collection/placed.rs`
`PlacedHistory::fold`, `PlacedReclaim::{complete_clip, fold_confirmed_floor}`).

The fold watermark `W` (`prefix.through`) only advances, to the least of the committed restorable floor's
predecessor, the completed clip, the settled applied cut and the newest certified catalog. A fold keeps every
frame and intake cut above `W` and every catalog anchor at or above it unchanged, drops the rest, and moves
each arm acknowledged at or below `W` into the folded erase floor. Every surviving frame lies in `(W, H]` at
certified head `H`, which bounds the frames, intake cuts and arms by `H - W` and the anchors by `H - W + 1`.
-/

namespace RTDB.Reclaim.PlacedRegister

variable {Obj : Type}

structure Arm where
  acknowledgement : Nat
  ledgerEntry : Nat

/-- The register fields a fold reads and writes. `newestCatalog` is the last catalog key. -/
structure History (Obj : Type) where
  prefixThrough : Nat
  lastErase : Nat
  punctured : Nat
  settled : Nat
  newestCatalog : Option Nat
  frames : Nat → Option Obj
  intake : Nat → Option Obj
  catalogs : Nat → Option Obj
  arms : List Arm

/-- `retained_from.saturating_sub(1).min(punctured).min(settled).min(catalog)`. -/
def foldTarget (h : History Obj) (retained : Nat) : Option Nat :=
  h.newestCatalog.map fun catalog => min (min (min (retained - 1) h.punctured) h.settled) catalog

/-- The arms `retain` moves into `prefix.last_erase`. -/
def foldErase (through : Nat) : Nat → List Arm → Nat
  | erase, [] => erase
  | erase, arm :: rest =>
    foldErase through (if arm.acknowledgement ≤ through then max erase arm.ledgerEntry else erase) rest

/-- The fold's effect at watermark `through`: `split_off(through + 1)` for frames and intake,
`split_off(through)` for catalogs, and `retain` of the arms acknowledged after it. -/
def foldAt (h : History Obj) (through : Nat) : History Obj :=
  { h with
    prefixThrough := through
    lastErase := foldErase through h.lastErase h.arms
    arms := h.arms.filter fun arm => through < arm.acknowledgement
    frames := fun p => if through < p then h.frames p else none
    intake := fun p => if through < p then h.intake p else none
    catalogs := fun c => if through ≤ c then h.catalogs c else none }

/-- `PlacedHistory::fold`. -/
def fold (h : History Obj) (retained : Nat) : History Obj :=
  match foldTarget h retained with
  | none => h
  | some through => if h.prefixThrough < through then foldAt h through else h

theorem fold_cases (h : History Obj) (retained : Nat) :
    fold h retained = h ∨
      ∃ through, foldTarget h retained = some through ∧ h.prefixThrough < through ∧
        fold h retained = foldAt h through := by
  unfold fold
  cases target : foldTarget h retained with
  | none => exact Or.inl rfl
  | some through =>
    by_cases advance : h.prefixThrough < through
    · exact Or.inr ⟨through, rfl, advance, if_pos advance⟩
    · exact Or.inl (if_neg advance)

theorem fold_of_target {h : History Obj} {retained through : Nat}
    (target : foldTarget h retained = some through) (advance : h.prefixThrough < through) :
    fold h retained = foldAt h through := by
  unfold fold
  simp only [target]
  exact if_pos advance

theorem fold_target_bounds {h : History Obj} {retained through : Nat}
    (target : foldTarget h retained = some through) :
    ∃ catalog, h.newestCatalog = some catalog ∧
      through = min (min (min (retained - 1) h.punctured) h.settled) catalog := by
  unfold foldTarget at target
  cases newest : h.newestCatalog with
  | none =>
    rw [newest] at target
    simp at target
  | some catalog =>
    rw [newest] at target
    exact ⟨catalog, rfl, (Option.some.inj target).symm⟩

theorem fold_target_is_below_the_floor {h : History Obj} {retained through : Nat}
    (target : foldTarget h retained = some through) : through ≤ retained - 1 := by
  obtain ⟨catalog, _, same⟩ := fold_target_bounds target
  rw [same]
  exact Nat.le_trans (Nat.min_le_left _ _) (Nat.le_trans (Nat.min_le_left _ _) (Nat.min_le_left _ _))

/-- `W` is monotone. -/
theorem fold_is_monotone (h : History Obj) (retained : Nat) :
    h.prefixThrough ≤ (fold h retained).prefixThrough := by
  rcases fold_cases h retained with same | ⟨through, _, advance, folded⟩
  · exact Nat.le_of_eq (congrArg History.prefixThrough same).symm
  · rw [folded]
    exact Nat.le_of_lt advance

/-- `W` stays strictly below a nonzero committed restorable floor. -/
theorem fold_stays_below_the_floor (h : History Obj) {retained : Nat} (below : h.prefixThrough < retained) :
    (fold h retained).prefixThrough < retained := by
  rcases fold_cases h retained with same | ⟨through, target, _, folded⟩
  · rw [same]
    exact below
  · rw [folded]
    show through < retained
    have bounded := fold_target_is_below_the_floor target
    omega

/-- A fold that advances reaches the least of its four bounds. -/
theorem fold_reaches_the_least_bound {h : History Obj} {retained catalog : Nat}
    (newest : h.newestCatalog = some catalog)
    (advance : h.prefixThrough < min (min (min (retained - 1) h.punctured) h.settled) catalog) :
    (fold h retained).prefixThrough = min (min (min (retained - 1) h.punctured) h.settled) catalog := by
  have target : foldTarget h retained = some (min (min (min (retained - 1) h.punctured) h.settled) catalog) := by
    unfold foldTarget
    rw [newest]
    rfl
  rw [fold_of_target target advance]
  rfl

/-- Frames and intake cuts above `W` are unchanged. -/
theorem fold_keeps_every_entry_above_its_watermark (h : History Obj) (retained p : Nat)
    (above : (fold h retained).prefixThrough < p) :
    (fold h retained).frames p = h.frames p ∧ (fold h retained).intake p = h.intake p := by
  rcases fold_cases h retained with same | ⟨through, _, _, folded⟩
  · rw [same]
    exact ⟨rfl, rfl⟩
  · rw [folded] at above ⊢
    have later : through < p := above
    exact ⟨if_pos later, if_pos later⟩

/-- Catalog anchors at or above `W` are unchanged. -/
theorem fold_keeps_every_anchor_at_its_watermark (h : History Obj) (retained c : Nat)
    (atOrAbove : (fold h retained).prefixThrough ≤ c) : (fold h retained).catalogs c = h.catalogs c := by
  rcases fold_cases h retained with same | ⟨through, _, _, folded⟩
  · rw [same]
  · rw [folded] at atOrAbove ⊢
    have later : through ≤ c := atOrAbove
    exact if_pos later

/-- Every frame lies above `W`. -/
def framesAbove (h : History Obj) : Prop :=
  ∀ p, (h.frames p).isSome = true → h.prefixThrough < p

theorem fold_keeps_frames_above_its_watermark (h : History Obj) (retained : Nat) (bounded : framesAbove h) :
    framesAbove (fold h retained) := by
  rcases fold_cases h retained with same | ⟨through, _, _, folded⟩
  · rw [same]
    exact bounded
  · rw [folded]
    intro p present
    show through < p
    by_cases later : through < p
    · exact later
    · have gone : (foldAt h through).frames p = none := if_neg later
      rw [gone] at present
      simp at present

theorem fold_erase_keeps (through : Nat) : ∀ (arms : List Arm) (erase : Nat), erase ≤ foldErase through erase arms
  | [], erase => Nat.le_refl erase
  | arm :: rest, erase => by
    simp only [foldErase]
    by_cases acked : arm.acknowledgement ≤ through
    · rw [if_pos acked]
      exact Nat.le_trans (Nat.le_max_left erase arm.ledgerEntry) (fold_erase_keeps through rest _)
    · rw [if_neg acked]
      exact fold_erase_keeps through rest erase

theorem fold_erase_covers (through : Nat) : ∀ (arms : List Arm) (erase : Nat),
    ∀ arm ∈ arms, arm.acknowledgement ≤ through → arm.ledgerEntry ≤ foldErase through erase arms
  | [], _, _, member, _ => by simp at member
  | first :: rest, erase, arm, member, acked => by
    simp only [foldErase]
    rcases List.mem_cons.mp member with same | later
    · rw [same] at acked ⊢
      rw [if_pos acked]
      exact Nat.le_trans (Nat.le_max_right erase first.ledgerEntry) (fold_erase_keeps through rest _)
    · exact fold_erase_covers through rest _ arm later acked

/-- The folded erase floor is the earlier floor or the ledger entry of an arm acknowledged at or below `W`,
so an authenticated entry at or below it was armed. -/
theorem fold_erase_is_an_armed_entry (through : Nat) : ∀ (arms : List Arm) (erase : Nat),
    foldErase through erase arms = erase ∨
      ∃ arm ∈ arms, arm.acknowledgement ≤ through ∧ foldErase through erase arms = arm.ledgerEntry
  | [], _ => Or.inl rfl
  | arm :: rest, erase => by
    simp only [foldErase]
    by_cases acked : arm.acknowledgement ≤ through
    · rw [if_pos acked]
      rcases fold_erase_is_an_armed_entry through rest (max erase arm.ledgerEntry) with
        same | ⟨other, member, otherAcked, value⟩
      · rw [same]
        by_cases larger : erase ≤ arm.ledgerEntry
        · exact Or.inr ⟨arm, List.mem_cons.mpr (Or.inl rfl), acked, Nat.max_eq_right larger⟩
        · exact Or.inl (Nat.max_eq_left (by omega))
      · exact Or.inr ⟨other, List.mem_cons.mpr (Or.inr member), otherAcked, value⟩
    · rw [if_neg acked]
      rcases fold_erase_is_an_armed_entry through rest erase with same | ⟨other, member, otherAcked, value⟩
      · exact Or.inl same
      · exact Or.inr ⟨other, List.mem_cons.mpr (Or.inr member), otherAcked, value⟩

/-- A fold moves every arm acknowledged at or below `W` into the erase floor, keeps only arms acknowledged
after `W`, and never lowers the erase floor. -/
theorem a_fold_moves_every_acknowledged_arm_into_its_erase_floor (h : History Obj) (through : Nat) :
    (∀ arm ∈ h.arms, arm.acknowledgement ≤ through → arm.ledgerEntry ≤ (foldAt h through).lastErase) ∧
      (∀ arm ∈ (foldAt h through).arms, through < arm.acknowledgement) ∧
      h.lastErase ≤ (foldAt h through).lastErase := by
  refine ⟨fun arm member acked => fold_erase_covers through h.arms h.lastErase arm member acked,
    fun arm member => ?_, fold_erase_keeps through h.arms h.lastErase⟩
  have kept := (List.mem_filter.mp member).2
  simpa using kept

/-- The order of regular, parked and restore clips certifies a punctured prefix: a clip that starts after the
punctured prefix finds no frame in between, so after it every present frame through the larger end is
punctured. -/
theorem a_completed_clip_extends_a_punctured_prefix {present punctured : Nat → Prop}
    {prefixEnd first through : Nat}
    (before : ∀ p, p ≤ prefixEnd → present p → punctured p)
    (gap : prefixEnd < first → ∀ p, prefixEnd < p → p < first → ¬ present p)
    (clipped : ∀ p, first ≤ p → p ≤ through → present p → punctured p) :
    ∀ p, (p ≤ prefixEnd ∨ p ≤ through) → present p → punctured p := by
  intro p bound held
  by_cases low : p ≤ prefixEnd
  · exact before p low held
  · have upper : p ≤ through := bound.resolve_left low
    by_cases early : p < first
    · exact absurd held (gap (by omega) p (by omega) early)
    · exact clipped p (by omega) upper held

/-- The mutant fold target that ignores the committed floor. -/
def foldTargetIgnoringFloor (h : History Obj) : Option Nat :=
  h.newestCatalog.map fun catalog => min (min h.punctured h.settled) catalog

/-- A register clipped, settled and anchored through 5 under a committed floor at 3. -/
def pastTheFloor : History Unit where
  prefixThrough := 0
  lastErase := 0
  punctured := 5
  settled := 5
  newestCatalog := some 5
  frames := fun _ => some ()
  intake := fun _ => none
  catalogs := fun _ => some ()
  arms := []

/-- The mutant folds at 5, at and above the committed floor 3, where the bound fold stops at 2. -/
theorem the_floorless_mutant_folds_at_and_above_the_floor :
    foldTargetIgnoringFloor pastTheFloor = some 5 ∧ foldTarget pastTheFloor 3 = some 2 ∧
      (fold pastTheFloor 3).prefixThrough = 2 := by
  refine ⟨rfl, rfl, ?_⟩
  rw [fold_of_target (h := pastTheFloor) (retained := 3) (through := 2) rfl (by decide)]
  rfl

end RTDB.Reclaim.PlacedRegister
