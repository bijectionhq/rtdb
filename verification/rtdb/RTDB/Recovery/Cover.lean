import Std

namespace RTDB.Recovery.Cover

structure Edges (D K : Type) where
  imageRoot : D
  through : Nat
  head : Nat
  keys : List K

def coverEdges (through head : Nat) (imageRoot : D) (keys : List K) : Option (Edges D K) :=
  if through ≤ head then some ⟨imageRoot, through, head, keys⟩ else none

def coversPosition (edges : Edges D K) (position : Nat) : Prop :=
  edges.through < position ∧ position ≤ edges.head

def firstPosition (through head : Nat) : Option Nat :=
  if through < head then some (through + 1) else none

theorem first_covered_position (edges : Edges D K) (first position : Nat)
    (known : firstPosition edges.through edges.head = some first) :
    coversPosition edges position ↔ first ≤ position ∧ position ≤ edges.head := by
  unfold firstPosition at known
  split at known
  · cases known
    simp [coversPosition, Nat.succ_le_iff]
  · contradiction

theorem cover_edges (through head position : Nat) (root : D) (keys : List K)
    (edges : Edges D K) (covers : coverEdges through head root keys = some edges) :
    edges.imageRoot = root ∧ edges.keys = keys ∧
      edges.through = through ∧ edges.head = head ∧
      (coversPosition edges position ↔ through < position ∧ position ≤ head) := by
  unfold coverEdges at covers
  split at covers
  · cases covers
    simp [coversPosition]
  · contradiction


structure AnnouncedBase (D K : Type) where
  position : Nat
  edges : Edges D K

def CoversRetained {D K : Type} (base : AnnouncedBase D K) (floor head : Nat) : Prop :=
  floor ≤ base.edges.through + 1 ∧ base.edges.through < base.position ∧
  base.position ≤ head ∧ base.edges.head = head

/-- The native reader subtracts one from a positive retained floor.
The ledger already records that predecessor. -/
def admitsCheckpoint (predecessor through : Nat) : Bool :=
  decide (predecessor ≤ through)

/-- Filter by the image cut before choosing the last publication in delivery order.
The selected announcement can still be in the future of a historical read. -/
def selected {D K : Type} (roots : List (AnnouncedBase D K)) (target : Nat) :=
  (roots.filter (fun b => decide (b.edges.through ≤ target))).getLast?

theorem selected_coverage {roots : List (AnnouncedBase D K)} {base : AnnouncedBase D K}
    {target : Nat} (predecessor : Nat) (choice : selected roots target = some base)
    (frames : ∀ b ∈ roots, b.edges.through < b.position)
    (same : base.edges.head = target) :
    base ∈ roots ∧ base.edges.through ≤ target ∧
      (CoversRetained base (predecessor + 1) target ↔
        admitsCheckpoint predecessor base.edges.through = true ∧ base.position ≤ target) := by
  unfold selected at choice
  obtain ⟨member, bound⟩ := List.mem_filter.mp (List.mem_of_getLast? choice)
  refine ⟨member, of_decide_eq_true bound, ?_⟩
  simp [CoversRetained, admitsCheckpoint, frames base member, same]

theorem delayed_publication :
    let b : AnnouncedBase Unit Unit := ⟨28, ⟨(), 24, 27, []⟩⟩
    let later := { b with edges := { b.edges with head := 28 } }
    selected [b] 27 = some b ∧ admitsCheckpoint 24 b.edges.through = true ∧
      ¬ CoversRetained b 25 27 ∧ admitsCheckpoint 25 b.edges.through = false ∧
      CoversRetained later 25 28 := by
  intro b later
  exact ⟨rfl, rfl, fun h => (by decide : ¬ 28 ≤ 27) h.2.2.1, rfl,
    Nat.le_refl _, (by decide : 24 < 28), Nat.le_refl _, rfl⟩

/- A historical read has two distinct uses for an announcement. It can supply
the image itself, or the admission map immediately before the retained scan.
Only the latter descriptor must survive an intervening unusable image. -/
namespace Opening

variable {D K : Type}

def exactBasis (predecessor target : Nat) (roots : List (AnnouncedBase D K)) :=
  ((roots.filter fun b => decide (b.edges.through ≤ target ∧
    b.edges.through = predecessor)).getLast?).map AnnouncedBase.edges

/-- Opening sees the physical position at which the image becomes usable,
whether the publication is still future, and the two complete descriptors.
An exact image supplies its own admission basis. -/
inductive Scan (D K : Type) where
  | empty
  | gap (basis : Option (Edges D K))
  | exact (anchor : Nat) (future : Bool) (image : Edges D K)
  | later (anchor : Nat) (future : Bool) (image : Edges D K) (basis : Option (Edges D K))

def Scan.basis : Scan D K → Option (Edges D K)
  | .empty => none
  | .gap prior | .later _ _ _ prior => prior
  | .exact _ _ image => some image

def advance (predecessor target : Nat) (s : Scan D K) (b : AnnouncedBase D K) : Scan D K :=
  if b.edges.through > target then s else
  if b.edges.through < predecessor then .gap (if predecessor < target then s.basis else none)
  else
    let future := decide (target < b.position)
    let anchor := if future then b.edges.through else b.position
    if b.edges.through = predecessor then .exact anchor future b.edges
    else .later anchor future b.edges s.basis

def scan (predecessor target : Nat) (roots : List (AnnouncedBase D K)) :=
  roots.foldl (advance predecessor target) Scan.empty

/-- The scalar decision `tx::replay::checkpoint::placement` makes for one
retained publication, before the scan attaches the image and carried basis. -/
inductive Placement where
  | skip
  | gap
  | exact (anchor : Nat) (future : Bool)
  | later (anchor : Nat) (future : Bool)

def place (predecessor target through position : Nat) : Placement :=
  if target < through then .skip
  else if through < predecessor then .gap
  else if through = predecessor then
    .exact (if target < position then through else position) (decide (target < position))
  else .later (if target < position then through else position) (decide (target < position))

def Placement.apply (predecessor target : Nat) (prior : Scan D K) (image : Edges D K) :
    Placement → Scan D K
  | .skip => prior
  | .gap => .gap (if predecessor < target then prior.basis else none)
  | .exact anchor future => .exact anchor future image
  | .later anchor future => .later anchor future image prior.basis

set_option linter.unusedSimpArgs false in
/-- Each scan step is the scalar placement followed by attaching the image. -/
theorem advance_place (p t : Nat) (s : Scan D K) (b : AnnouncedBase D K) :
    advance p t s b = (place p t b.edges.through b.position).apply p t s b.edges := by
  unfold advance place
  by_cases beyond : t < b.edges.through
  · simp [gt_iff_lt, beyond, Placement.apply]
  by_cases behind : b.edges.through < p
  · simp [gt_iff_lt, beyond, behind, Placement.apply]
  by_cases same : b.edges.through = p
  · simp [gt_iff_lt, beyond, behind, same, Placement.apply]
  · simp [gt_iff_lt, beyond, behind, same, Placement.apply]

theorem scan_snoc (p t : Nat) (roots : List (AnnouncedBase D K)) (b : AnnouncedBase D K) :
    scan p t (roots ++ [b]) = advance p t (scan p t roots) b := by
  simp [scan]

theorem basis_when_needed (p t : Nat) (room : p < t) (roots : List (AnnouncedBase D K)) :
    (scan p t roots).basis = exactBasis p t roots := by
  suffices ∀ xs : List (AnnouncedBase D K),
      (scan p t xs.reverse).basis = exactBasis p t xs.reverse by
    simpa using this roots.reverse
  intro xs
  induction xs with
  | nil => rfl
  | cons b xs ih =>
    rw [List.reverse_cons, scan_snoc]
    unfold exactBasis at ih ⊢
    rw [List.filter_append, List.getLast?_append]
    by_cases beyond : b.edges.through > t
    · simp [advance, beyond, Nat.not_le.mpr beyond, ih]
    have within := Nat.le_of_not_gt beyond
    simp [Scan.basis] at ih
    by_cases behind : b.edges.through < p
    · simp [advance, beyond, behind, room, Nat.ne_of_lt behind, Scan.basis, ih]
    by_cases exact : b.edges.through = p <;>
      simp [advance, beyond, behind, within, exact, Scan.basis, ih, Nat.le_of_lt room,
        Nat.not_lt.mpr (Nat.le_of_lt room)]

inductive Answer (D K : Type) where
  | missing
  | gap
  | image (anchor : Nat) (future : Bool) (root : Edges D K) (basis : Option (Edges D K))

def Scan.answer : Scan D K → Answer D K
  | .empty => .missing
  | .gap _ => .gap
  | .exact atPos future image => .image atPos future image (some image)
  | .later atPos future image prior => .image atPos future image prior

def answer (p t : Nat) (roots : List (AnnouncedBase D K)) : Answer D K :=
  match selected roots t with
  | none => .missing
  | some b =>
    if admitsCheckpoint p b.edges.through then
      .image (if t < b.position then b.edges.through else b.position)
        (decide (t < b.position)) b.edges (exactBasis p t roots)
    else .gap

/-- Compare the bounded scan with the two independent last-occurrence searches.
No monotonicity of image cuts or uniqueness of occurrences is needed. -/
theorem scan_correct (p t : Nat) (roots : List (AnnouncedBase D K)) :
    (scan p t roots).answer = answer p t roots := by
  suffices ∀ xs : List (AnnouncedBase D K),
      (scan p t xs.reverse).answer = answer p t xs.reverse by
    simpa using this roots.reverse
  intro xs
  induction xs with
  | nil => rfl
  | cons b xs ih =>
    rw [List.reverse_cons, scan_snoc]
    unfold answer selected exactBasis at ih ⊢
    simp only [List.filter_append, List.getLast?_append]
    by_cases beyond : b.edges.through > t
    · simp [advance, beyond, Nat.not_le.mpr beyond, ih]
    have within := Nat.le_of_not_gt beyond
    by_cases behind : b.edges.through < p
    · simp [advance, beyond, behind, within, admitsCheckpoint, Nat.not_le.mpr behind, Scan.answer]
    have reaches := Nat.le_of_not_gt behind
    by_cases exact : b.edges.through = p
    · have bounded := exact ▸ within
      simp [advance, admitsCheckpoint, exact, bounded, Nat.not_lt.mpr bounded, Scan.answer]
    have room : p < t := by omega
    have prior := basis_when_needed p t room xs.reverse
    unfold exactBasis at prior
    simp [advance, beyond, behind, within, exact, admitsCheckpoint, reaches, Scan.answer, prior]

private def Scan.normal (p t : Nat) : Scan D K → Prop
  | .empty => True
  | .gap prior => p < t ∨ prior = none
  | .exact _ _ image => image.through = p
  | .later _ _ image _ => p < image.through

private theorem scan_normal (p t : Nat) (roots : List (AnnouncedBase D K)) :
    (scan p t roots).normal p t := by
  suffices ∀ xs : List (AnnouncedBase D K), (scan p t xs.reverse).normal p t by
    simpa using this roots.reverse
  intro xs
  induction xs with
  | nil => exact True.intro
  | cons b xs ih =>
    rw [List.reverse_cons, scan_snoc, advance]
    split
    · exact ih
    split
    · by_cases room : p < t <;> simp [Scan.normal, room]
    dsimp only
    split <;> simp only [Scan.normal] <;> omega

private theorem distinguish {p t : Nat} {left right : Scan D K}
    (hl : left.normal p t) (hr : right.normal p t)
    (now : left.answer = right.answer) (next : p < t → left.basis = right.basis) :
    left = right := by
  cases left <;> cases right <;>
    simp [Scan.normal, Scan.answer, Scan.basis] at *
  · by_cases room : p < t
    · exact next room
    · simp [room] at hl hr
      exact hl.trans hr.symm
  · exact now
  · obtain ⟨rfl, rfl, rfl, _⟩ := now
    omega
  · obtain ⟨rfl, rfl, rfl, _⟩ := now
    omega
  · exact now

/-- At fixed predecessor and target, this scan is the exact quotient for the
opening answer whenever one may stop here and, if there is room, observe one
common continuation with a strictly later cut. -/
theorem future_iff (p t : Nat) (left right : List (AnnouncedBase D K))
    (allowed : List (AnnouncedBase D K) → Prop) (stop : allowed [])
    (available : p < t → ∃ probe, allowed [probe] ∧ p < probe.edges.through ∧ probe.edges.through ≤ t) :
    (∀ suffix, allowed suffix → answer p t (left ++ suffix) = answer p t (right ++ suffix)) ↔
      scan p t left = scan p t right := by
  constructor
  · intro same
    apply distinguish (scan_normal p t left) (scan_normal p t right)
    · simpa only [scan_correct, List.append_nil] using same [] stop
    · intro room
      obtain ⟨probe, legal, later, within⟩ := available room
      have views := same [probe] legal
      rw [← scan_correct, ← scan_correct, scan_snoc, scan_snoc] at views
      simpa [advance, Nat.not_lt.mpr within, Nat.not_lt.mpr (Nat.le_of_lt later),
        Ne.symm (Nat.ne_of_lt later), Scan.answer] using views
  · intro same suffix _
    rw [← scan_correct, ← scan_correct]
    unfold scan at *
    rw [List.foldl_append, List.foldl_append, same]

/-- Every implementation that answers all permitted future requests separates
distinct scan values. Extra representation state is unconstrained. -/
theorem necessary {State : Type} (p t : Nat)
    (allowed : List (AnnouncedBase D K) → Prop) (stop : allowed [])
    (available : p < t → ∃ probe, allowed [probe] ∧ p < probe.edges.through ∧ probe.edges.through ≤ t)
    (store : List (AnnouncedBase D K) → State)
    (resume : State → List (AnnouncedBase D K) → Answer D K)
    (correct : ∀ roots suffix, allowed suffix →
      resume (store roots) suffix = answer p t (roots ++ suffix))
    {left right : List (AnnouncedBase D K)} (same : store left = store right) :
    scan p t left = scan p t right := by
  apply (future_iff p t left right allowed stop available).mp
  intro suffix legal
  rw [← correct left suffix legal, ← correct right suffix legal, same]

/-- An applied opening recovers the actual announcement, unlike a future
publication whose anchor was moved back to the image cut. -/
theorem applied {p t anchor : Nat} {roots : List (AnnouncedBase D K)}
    {image : Edges D K} {prior : Option (Edges D K)}
    (opened : (scan p t roots).answer = .image anchor false image prior) :
    selected roots t = some ⟨anchor, image⟩ ∧ anchor ≤ t ∧
      admitsCheckpoint p image.through = true ∧ exactBasis p t roots = prior := by
  rw [scan_correct, answer] at opened
  cases choice : selected roots t with
  | none => simp [choice] at opened
  | some b =>
    simp only [choice] at opened
    split at opened
    · rename_i admitted
      by_cases future : t < b.position
      · simp [future] at opened
      · simp [future] at opened
        obtain ⟨rfl, rfl, rfl⟩ := opened
        exact ⟨rfl, Nat.le_of_not_gt future, admitted, rfl⟩
    · contradiction

theorem hidden_basis :
    let basis : AnnouncedBase Unit Unit := ⟨25, ⟨(), 24, 27, []⟩⟩
    let gap : AnnouncedBase Unit Unit := ⟨26, ⟨(), 23, 27, []⟩⟩
    let later : AnnouncedBase Unit Unit := ⟨28, ⟨(), 26, 27, []⟩⟩
    answer 24 27 [basis, gap] = .gap ∧ answer 24 27 [gap] = .gap ∧
      answer 24 27 [basis, gap, later] ≠ answer 24 27 [gap, later] := by
  refine ⟨rfl, rfl, ?_⟩
  change Answer.image 26 true _ (some _) ≠ Answer.image 26 true _ (none : Option (Edges Unit Unit))
  simp

/-- The delayed publication opens at the same position as the earlier
announcement. The two payloads still vary independently. -/
def overlapping (x : D × D) : List (AnnouncedBase D Unit) :=
  [⟨25, ⟨x.1, 24, 27, []⟩⟩, ⟨28, ⟨x.2, 25, 27, []⟩⟩]

theorem two_descriptors {State : Type}
    (store : List (AnnouncedBase D Unit) → State) (read : State → Answer D Unit)
    (correct : ∀ x, read (store (overlapping x)) = answer 24 27 (overlapping x)) :
    Function.Injective (fun x => store (overlapping x)) := by
  intro left right same
  have seen := (correct left).symm.trans ((congrArg read same).trans (correct right))
  change Answer.image 25 true ⟨left.2, 25, 27, []⟩ (some ⟨left.1, 24, 27, []⟩) =
    (Answer.image 25 true ⟨right.2, 25, 27, []⟩ (some ⟨right.1, 24, 27, []⟩) : Answer D Unit) at seen
  simp at seen
  exact Prod.ext seen.2 seen.1

end Opening

theorem always_recoverable
    (floor head : Nat) (liveRoots : List (AnnouncedBase D K))
    (readableImage : D → Prop) (readablePosition : Nat → Prop) (liveKey : K → Prop)
    (trimCoverage : floor = 1 ∨ ∃ base ∈ liveRoots, CoversRetained base floor head)
    (protectImage : ∀ base ∈ liveRoots, readableImage base.edges.imageRoot)
    (protectSuffix : ∀ base ∈ liveRoots, ∀ position,
      coversPosition base.edges position → readablePosition position)
    (protectKeys : ∀ base ∈ liveRoots, ∀ key ∈ base.edges.keys, liveKey key) :
    floor = 1 ∨ ∃ base ∈ liveRoots,
      CoversRetained base floor head ∧ readableImage base.edges.imageRoot ∧
      (∀ position, base.edges.through < position → position ≤ head → readablePosition position) ∧
      (∀ key ∈ base.edges.keys, liveKey key) := by
  rcases trimCoverage with genesis | ⟨base, member, retained⟩
  · exact Or.inl genesis
  · right
    refine ⟨base, member, retained, protectImage base member, ?_, protectKeys base member⟩
    intro position after before
    exact protectSuffix base member position ⟨after, by rwa [retained.2.2.2]⟩

end RTDB.Recovery.Cover
