import Std

/-!
**No shipped code makes these decisions.** The placed reclaim register is deleted, so it has no fold and no bound to keep. The files
and functions named below are gone.

The bound of the placed reclaim certification register (`reclaim/src/collection/placed.rs`
`PlacedHistory::fold`, `PlacedReclaim::{complete_clip, fold_confirmed_floor}`).

The fold watermark `W` (`prefix.through`) only advances, to the least of the committed restorable floor's
predecessor, the completed clip, the settled applied cut and the newest certified catalog. A fold keeps every
frame and intake cut above `W` and every catalog anchor at or above it unchanged, drops the rest, and moves
each arm acknowledged at or below `W` into the folded erase floor. Every surviving frame lies in `(W, H]` at
certified head `H`, which bounds the frames, intake cuts and arms by `H - W` and the anchors by `H - W + 1`.
A fork child's register holds only its own positions above its birth edge; the inherited positions at or below
the edge are outside its domain and inside its parent's (or, recursively, an earlier ancestor's).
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
    · exact Or.inr ⟨through, rfl, advance, ite_eq_left advance⟩
    · exact Or.inl (ite_eq_right advance)

theorem fold_of_target {h : History Obj} {retained through : Nat}
    (target : foldTarget h retained = some through) (advance : h.prefixThrough < through) :
    fold h retained = foldAt h through := by
  unfold fold
  simp only [target]
  exact ite_eq_left advance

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
    exact ⟨ite_eq_left later, ite_eq_left later⟩

/-- Catalog anchors at or above `W` are unchanged. -/
theorem fold_keeps_every_anchor_at_its_watermark (h : History Obj) (retained c : Nat)
    (atOrAbove : (fold h retained).prefixThrough ≤ c) : (fold h retained).catalogs c = h.catalogs c := by
  rcases fold_cases h retained with same | ⟨through, _, _, folded⟩
  · rw [same]
  · rw [folded] at atOrAbove ⊢
    have later : through ≤ c := atOrAbove
    exact ite_eq_left later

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
    · have gone : (foldAt h through).frames p = none := ite_eq_right later
      rw [gone] at present
      simp at present

theorem fold_erase_keeps (through : Nat) : ∀ (arms : List Arm) (erase : Nat), erase ≤ foldErase through erase arms
  | [], erase => Nat.le_refl erase
  | arm :: rest, erase => by
    simp only [foldErase]
    by_cases acked : arm.acknowledgement ≤ through
    · rw [ite_eq_left acked]
      exact Nat.le_trans (Nat.le_max_left erase arm.ledgerEntry) (fold_erase_keeps through rest _)
    · rw [ite_eq_right acked]
      exact fold_erase_keeps through rest erase

theorem fold_erase_covers (through : Nat) : ∀ (arms : List Arm) (erase : Nat),
    ∀ arm ∈ arms, arm.acknowledgement ≤ through → arm.ledgerEntry ≤ foldErase through erase arms
  | [], _, _, member, _ => by simp at member
  | first :: rest, erase, arm, member, acked => by
    simp only [foldErase]
    rcases List.mem_cons.mp member with same | later
    · rw [same] at acked ⊢
      rw [ite_eq_left acked]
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
    · rw [ite_eq_left acked]
      rcases fold_erase_is_an_armed_entry through rest (max erase arm.ledgerEntry) with
        same | ⟨other, member, otherAcked, value⟩
      · rw [same]
        by_cases larger : erase ≤ arm.ledgerEntry
        · exact Or.inr ⟨arm, List.mem_cons.mpr (Or.inl rfl), acked, Nat.max_eq_right larger⟩
        · exact Or.inl (Nat.max_eq_left (by omega))
      · exact Or.inr ⟨other, List.mem_cons.mpr (Or.inr member), otherAcked, value⟩
    · rw [ite_eq_right acked]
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

/-! ## A fork child's register

Positions here are on the version line of the family, since the log of each database counts from zero. A fork
child's inherited positions are those at or below its birth edge (its fork cut). The parent's register
covers them, since forks protect by reachability; the child's register holds only the child's own positions
above the birth edge, and its bound covers those alone. -/

/-- A database log's lineage. `birthEdge` is a fork child's birth edge `through` and `0` for a
root. A child's own log starts empty, and its first record takes the version `birthEdge + 1`
(`own_birth::starts_at_birth` finds the segment of that record), so the database's own positions on the line are
`(birthEdge, head]`. -/
structure Lineage where
  birthEdge : Nat
  head : Nat

/-- The positions the database's own segments hold: the domain of its register. -/
def Lineage.owns (l : Lineage) (p : Nat) : Prop := l.birthEdge < p ∧ p ≤ l.head

/-- A child forked at a cut its parent holds. -/
def Lineage.forkedFrom (child parent : Lineage) : Prop := child.birthEdge ≤ parent.head

/-- A child, its parent, and so on up to a root. -/
def forkChain : List Lineage → Prop
  | [] => False
  | [root] => root.birthEdge = 0
  | child :: parent :: rest => child.forkedFrom parent ∧ forkChain (parent :: rest)

/-- Every frame in the register lies above the database's birth edge. -/
def ownsFrames (l : Lineage) (h : History Obj) : Prop :=
  ∀ p, (h.frames p).isSome = true → l.birthEdge < p

/-- `record_readback` of a frame `read_replica_frame` read at `position`: it skips a position in the folded
prefix and otherwise inserts the frame. -/
def readback (h : History Obj) (position : Nat) (frame : Obj) : History Obj :=
  if position ≤ h.prefixThrough then h
  else { h with frames := fun p => if p = position then some frame else h.frames p }

theorem an_empty_register_owns_its_frames (l : Lineage) {h : History Obj} (empty : ∀ p, h.frames p = none) :
    ownsFrames l h := by
  intro p present
  rw [empty p] at present
  simp at present

/-- `read_replica_frame` reads only a segment of the database's own log (it refuses one whose `genesis.db`
differs), at a position at or above that segment's `genesis.base`, so a readback keeps every frame owned. -/
theorem readback_keeps_frames_owned {l : Lineage} {h : History Obj} {base position : Nat} (frame : Obj)
    (segment : l.birthEdge < base) (inSegment : base ≤ position) (owned : ownsFrames l h) :
    ownsFrames l (readback h position frame) := by
  intro p present
  by_cases same : p = position
  · omega
  · apply owned p
    unfold readback at present
    by_cases skip : position ≤ h.prefixThrough
    · rw [ite_eq_left skip] at present
      exact present
    · rw [ite_eq_right skip] at present
      simpa [same] using present

theorem fold_keeps_frames_owned (l : Lineage) (h : History Obj) (retained : Nat) (owned : ownsFrames l h) :
    ownsFrames l (fold h retained) := by
  rcases fold_cases h retained with same | ⟨through, _, _, folded⟩
  · rw [same]
    exact owned
  · rw [folded]
    intro p present
    apply owned p
    by_cases later : through < p
    · have kept : (foldAt h through).frames p = h.frames p := ite_eq_left later
      rw [kept] at present
      exact present
    · have gone : (foldAt h through).frames p = none := ite_eq_right later
      rw [gone] at present
      simp at present

/-- An inherited position is outside the child register's domain: the child register holds no frame there. -/
theorem an_inherited_position_is_outside_the_child_register {l : Lineage} {h : History Obj}
    (owned : ownsFrames l h) {p : Nat} (inherited : p ≤ l.birthEdge) : h.frames p = none ∧ ¬ l.owns p := by
  refine ⟨?_, fun own => absurd own.1 (Nat.not_lt.mpr inherited)⟩
  cases present : h.frames p with
  | none => rfl
  | some _ =>
    have above := owned p (by simp [present])
    exact absurd above (Nat.not_lt.mpr inherited)

/-- An inherited position is inside the parent's domain, or is itself inherited by the parent. -/
theorem an_inherited_position_is_the_parents {child parent : Lineage} (fork : child.forkedFrom parent)
    {p : Nat} (inherited : p ≤ child.birthEdge) : ¬ child.owns p ∧ (parent.owns p ∨ p ≤ parent.birthEdge) := by
  refine ⟨fun own => absurd own.1 (Nat.not_lt.mpr inherited), ?_⟩
  by_cases above : parent.birthEdge < p
  · have held : p ≤ parent.head := Nat.le_trans inherited fork
    exact Or.inl (show parent.birthEdge < p ∧ p ≤ parent.head from ⟨above, held⟩)
  · exact Or.inr (Nat.not_lt.mp above)

/-- Along a fork chain every position a child reads is owned by the child or by one of its ancestors. -/
theorem every_position_has_an_owning_ancestor :
    ∀ (rest : List Lineage) (l : Lineage), forkChain (l :: rest) →
      ∀ p, 0 < p → p ≤ l.head → ∃ a ∈ l :: rest, a.owns p
  | [], l, chain, p, positive, held => by
    simp only [forkChain] at chain
    exact ⟨l, List.mem_cons.mpr (Or.inl rfl), show l.birthEdge < p ∧ p ≤ l.head from ⟨by omega, held⟩⟩
  | parent :: rest, l, chain, p, positive, held => by
    simp only [forkChain] at chain
    obtain ⟨fork, tail⟩ := chain
    by_cases own : l.birthEdge < p
    · exact ⟨l, List.mem_cons.mpr (Or.inl rfl), show l.birthEdge < p ∧ p ≤ l.head from ⟨own, held⟩⟩
    · have below : p ≤ parent.head := by
        unfold Lineage.forkedFrom at fork
        omega
      obtain ⟨a, member, owns⟩ := every_position_has_an_owning_ancestor rest parent tail p positive below
      exact ⟨a, List.mem_cons.mpr (Or.inr member), owns⟩

/-- The child bound: a fork child's birth clip starts at the first record of its own log, at `birthEdge + 1` on the line.
Its gap check over `(punctured, base)` finds no frame, since the child register holds none at or below the
birth edge, so a completed clip through `through` punctures every frame the child register holds through it,
and each of those lies above the birth edge. -/
theorem a_fork_child_clip_punctures_its_own_prefix {l : Lineage} {h : History Obj} {punctured : Nat → Prop}
    {through : Nat} (owned : ownsFrames l h) (start : h.punctured ≤ l.birthEdge)
    (clipped : ∀ p, l.birthEdge + 1 ≤ p → p ≤ through → (h.frames p).isSome = true → punctured p) :
    ∀ p, p ≤ through → (h.frames p).isSome = true → l.birthEdge < p ∧ punctured p := by
  intro p bound present
  refine ⟨owned p present, ?_⟩
  refine a_completed_clip_extends_a_punctured_prefix (present := fun q => (h.frames q).isSome = true)
    (prefixEnd := h.punctured) (first := l.birthEdge + 1) ?_ ?_ clipped p (Or.inr bound) present
  · intro q low held
    have above := owned q held
    exfalso
    omega
  · intro _ q _ early held
    have above := owned q held
    omega

/-- The child register's survivors are the child's own positions in `(W, H]` above the birth edge, so its
frames are bounded by `H - max W birthEdge` and never count an inherited position. -/
theorem a_fork_child_register_holds_only_its_own_positions {l : Lineage} {h : History Obj}
    (owned : ownsFrames l h) (above : framesAbove h) (committed : ∀ p, (h.frames p).isSome = true → p ≤ l.head) :
    ∀ p, (h.frames p).isSome = true → h.prefixThrough < p ∧ l.owns p :=
  fun p present =>
    ⟨above p present, show l.birthEdge < p ∧ p ≤ l.head from ⟨owned p present, committed p present⟩⟩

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
