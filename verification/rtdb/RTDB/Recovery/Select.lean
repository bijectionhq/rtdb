import Std
import RTDB.Recovery.OrderedIndex

namespace RTDB.Recovery.Select

structure AnnouncePosition where
  atPosition : Nat
  through : Nat
  deriving DecidableEq, Repr

def eligible (floor head : Nat) (ann : AnnouncePosition) : Bool :=
  decide (0 < floor ∧ floor ≤ ann.through + 1 ∧ ann.through < ann.atPosition ∧ ann.atPosition ≤ head)

def baseOrder (left right : AnnouncePosition) : Bool :=
  decide (right.through < left.through ∨
    left.through = right.through ∧ left.atPosition ≤ right.atPosition)

def bases (floor head : Nat) (anns : List AnnouncePosition) : List AnnouncePosition :=
  (anns.filter (eligible floor head)).mergeSort baseOrder

def baseFor (floor : Nat) (anns : List AnnouncePosition) : Option AnnouncePosition :=
  (anns.filter (fun ann => decide (0 < floor ∧ ann.through + 1 = floor ∧ floor ≤ ann.atPosition))
    |>.mergeSort (fun left right => decide (left.atPosition ≤ right.atPosition))).head?

theorem bases_admissible (floor head : Nat) (anns : List AnnouncePosition) (ann : AnnouncePosition) :
    ann ∈ bases floor head anns ↔
      ann ∈ anns ∧ 0 < floor ∧ floor ≤ ann.through + 1 ∧ ann.through < ann.atPosition ∧ ann.atPosition ≤ head := by
  simp [bases, eligible]

theorem bases_sorted (floor head : Nat) (anns : List AnnouncePosition) :
    (bases floor head anns).Pairwise (fun left right => baseOrder left right) := by
  apply List.pairwise_mergeSort
  · intro a b c ab bc
    simp [baseOrder] at *
    omega
  · intro a b
    simp [baseOrder]
    omega

theorem base_for_exact (floor : Nat) (anns : List AnnouncePosition) (ann : AnnouncePosition)
    (selected : baseFor floor anns = some ann) :
    ann ∈ anns ∧ 0 < floor ∧ ann.through + 1 = floor ∧ floor ≤ ann.atPosition := by
  have membership := List.mem_of_head? selected
  simpa [baseFor] using membership

structure Candidate where
  cut : Nat
  verified : Bool
  agreesWithHighest : Bool
  deriving DecidableEq, Repr

def conflicts (candidate : Candidate) : Bool :=
  candidate.verified && !candidate.agreesWithHighest

def rank (lineageFloor : Nat) (candidates : List Candidate) : Except Unit (List Candidate) :=
  if candidates.any conflicts then .error ()
  else .ok ((candidates.filter (fun candidate => candidate.verified && decide (lineageFloor ≤ candidate.cut)))
    |>.mergeSort (fun left right => decide (right.cut ≤ left.cut)))

theorem selection_is_function (lineageFloor floor head : Nat) (candidates : List Candidate)
    (announcements : List AnnouncePosition)
    (leftRank rightRank : Except Unit (List Candidate))
    (leftBases rightBases : List AnnouncePosition)
    (rankLeft : rank lineageFloor candidates = leftRank)
    (rankRight : rank lineageFloor candidates = rightRank)
    (basesLeft : bases floor head announcements = leftBases)
    (basesRight : bases floor head announcements = rightBases) :
    leftRank = rightRank ∧ leftBases = rightBases :=
  ⟨rankLeft.symm.trans rankRight, basesLeft.symm.trans basesRight⟩

theorem rank_conflict_iff (floor : Nat) (candidates : List Candidate) :
    rank floor candidates = .error () ↔
      ∃ candidate ∈ candidates, candidate.verified = true ∧ candidate.agreesWithHighest = false := by
  simp [rank, conflicts, List.any_eq_true]

theorem rank_members (floor : Nat) (candidates ordered : List Candidate)
    (ranked : rank floor candidates = .ok ordered) (candidate : Candidate) :
    candidate ∈ ordered ↔ candidate ∈ candidates ∧ candidate.verified = true ∧ floor ≤ candidate.cut := by
  unfold rank at ranked
  split at ranked
  · contradiction
  · cases ranked
    simp

theorem rank_sorted_desc (floor : Nat) (candidates ordered : List Candidate)
    (ranked : rank floor candidates = .ok ordered) :
    ordered.Pairwise (fun left right => right.cut ≤ left.cut) := by
  unfold rank at ranked
  split at ranked
  · contradiction
  · cases ranked
    have order := List.pairwise_mergeSort
      (le := fun (left right : Candidate) => decide (right.cut ≤ left.cut))
      (by intros; simp at *; omega) (by intros; simp; omega)
      (candidates.filter (fun candidate => candidate.verified && decide (floor ≤ candidate.cut)))
    simpa using order


theorem rank_sound_greatest (floor : Nat) (candidates ordered : List Candidate)
    (ranked : rank floor candidates = .ok ordered) (chosen : Candidate)
    (greatest : ordered.head? = some chosen) :
    chosen ∈ candidates ∧ chosen.verified = true ∧ floor ≤ chosen.cut ∧
      ∀ other ∈ candidates, other.verified = true → floor ≤ other.cut → other.cut ≤ chosen.cut := by
  have membership := (rank_members floor candidates ordered ranked chosen).1 (List.mem_of_head? greatest)
  refine ⟨membership.1, membership.2.1, membership.2.2, ?_⟩
  intro other present verified above
  have rankedOther := (rank_members floor candidates ordered ranked other).2 ⟨present, verified, above⟩
  obtain ⟨tail, rfl⟩ := List.head?_eq_some_iff.mp greatest
  rcases List.mem_cons.1 rankedOther with rfl | inTail
  · exact Nat.le_refl _
  · exact (List.pairwise_cons.mp (rank_sorted_desc floor candidates (chosen :: tail) ranked)).1 other inTail

theorem base_for_total (floor : Nat) (anns : List AnnouncePosition)
    (existsExact : ∃ ann ∈ anns, 0 < floor ∧ ann.through + 1 = floor ∧ floor ≤ ann.atPosition) :
    ∃ selected, baseFor floor anns = some selected := by
  rcases existsExact with ⟨ann, present, positive, exactFloor, retained⟩
  let eligible := anns.filter (fun ann => decide (0 < floor ∧ ann.through + 1 = floor ∧ floor ≤ ann.atPosition))
  let ordered := eligible.mergeSort (fun left right => decide (left.atPosition ≤ right.atPosition))
  have inOrder : ann ∈ ordered := by simp [eligible, ordered, present, positive, exactFloor, retained]
  cases orderedView : ordered with
  | nil => simp [orderedView] at inOrder
  | cons first rest => exact ⟨first, by change ordered.head? = some first; simp [orderedView]⟩

theorem first_installed_is_greatest (ordered : List Candidate) (installable : Candidate → Bool)
    (descending : ordered.Pairwise (fun left right => right.cut ≤ left.cut))
    (installed : ordered.find? installable = some chosen) :
    ∀ other ∈ ordered, installable other = true → other.cut ≤ chosen.cut := by
  induction ordered with
  | nil => contradiction
  | cons first tail ih =>
    obtain ⟨firstGreatest, tailDescending⟩ := List.pairwise_cons.mp descending
    by_cases fits : installable first = true
    · simp [fits] at installed
      subst chosen
      intro other member _
      rcases List.mem_cons.1 member with rfl | inTail
      · exact Nat.le_refl _
      · exact firstGreatest other inTail
    · simp [fits] at installed
      intro other member works
      rcases List.mem_cons.1 member with rfl | inTail
      · contradiction
      · exact ih tailDescending installed other inTail works

end RTDB.Recovery.Select
