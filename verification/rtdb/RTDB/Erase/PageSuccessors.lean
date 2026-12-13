import Std

namespace RTDB.Erase.PageSuccessors

structure Leaf where
  object : Nat
  page : Nat
  deriving DecidableEq

structure Link where
  scope : Nat
  patch : Leaf
  deriving DecidableEq

def nearest (links : Nat → Option Leaf) : List Nat → Option Leaf
  | [] => none
  | scope :: ancestors => (links scope).orElse (fun () => nearest links ancestors)

theorem a_local_scope_precedes_ancestors (links : Nat → Option Leaf) (scope : Nat)
    (ancestors : List Nat) (patch : Leaf) (localLink : links scope = some patch) :
    nearest links (scope :: ancestors) = some patch := by
  simp [nearest, localLink]

theorem an_absent_scope_defers_to_ancestors (links : Nat → Option Leaf) (scope : Nat)
    (ancestors : List Nat) (absent : links scope = none) :
    nearest links (scope :: ancestors) = nearest links ancestors := by
  simp [nearest, absent]

def follow (read : Leaf → Option Leaf) : Nat → Leaf → Option Leaf
  | 0, _ => none
  | budget + 1, leaf =>
      match read leaf with
      | none => some leaf
      | some next => follow read budget next

inductive Path (read : Leaf → Option Leaf) : Leaf → Leaf → Prop where
  | here (leaf : Leaf) : Path read leaf leaf
  | next {leaf next target : Leaf} (linked : read leaf = some next) (rest : Path read next target) :
      Path read leaf target

theorem the_untouched_page_stays_at_its_original_leaf (read : Leaf → Option Leaf) (budget : Nat)
    (leaf : Leaf) (unpatched : read leaf = none) : follow read (budget + 1) leaf = some leaf := by
  simp [follow, unpatched]

theorem a_followed_page_is_reachable_and_has_no_applicable_successor
    {read : Leaf → Option Leaf} {budget : Nat} {origin target : Leaf}
    (resolved : follow read budget origin = some target) : Path read origin target ∧ read target = none := by
  induction budget generalizing origin with
  | zero => simp [follow] at resolved
  | succ budget ih =>
      cases edge : read origin with
      | none =>
          have same : origin = target := by simpa [follow, edge] using resolved
          subst origin
          exact ⟨.here target, edge⟩
      | some next =>
          obtain ⟨path, terminal⟩ := ih (by simpa [follow, edge] using resolved)
          exact ⟨.next edge path, terminal⟩

def readOver (links : List Link) (lineage : List Nat) : Option (List Link) :=
  if links.any (fun link => decide (link.scope ∈ lineage)) then none else some links

theorem a_fresh_over_has_no_link_the_view_would_follow {links over : List Link} {lineage : List Nat}
    (checked : readOver links lineage = some over) :
    over = links ∧ ∀ link ∈ over, link.scope ∉ lineage := by
  by_cases found : links.any (fun link => decide (link.scope ∈ lineage)) = true
  · simp [readOver, found] at checked
  · have same : links = over := by simpa [readOver, found] using checked
    subst over
    refine ⟨rfl, ?_⟩
    intro link member visible
    exact found (List.any_eq_true.mpr ⟨link, member, by simp [visible]⟩)

structure LeafState where
  links : List Link
  punctured : Bool
  deriving DecidableEq

def swap (current : LeafState) (over : List Link) (addition : Link) (outside : Bool) : Option LeafState :=
  let rest := current.links.filter (fun link => decide (link ≠ addition))
  if rest = over then some ⟨addition :: rest, current.punctured || !outside⟩ else none

theorem a_changed_predecessor_refuses_the_whole_leaf_edit (current : LeafState) (over : List Link)
    (addition : Link) (outside : Bool) (changed : current.links.filter (fun link => decide (link ≠ addition)) ≠ over) :
    swap current over addition outside = none := by
  unfold swap
  rw [ite_eq_right changed]

theorem a_landed_edit_inserts_the_successor_and_punctures_only_with_no_outside_reach
    {current next : LeafState} {over : List Link} {addition : Link} {outside : Bool}
    (landed : swap current over addition outside = some next) :
    addition ∈ next.links ∧ next.punctured = (current.punctured || !outside) := by
  by_cases still : current.links.filter (fun link => decide (link ≠ addition)) = over
  · have same : (⟨addition :: over, current.punctured || !outside⟩ : LeafState) = next := by
      unfold swap at landed
      rw [ite_eq_left still, still] at landed
      exact Option.some.inj landed
    subst next
    exact ⟨by simp, rfl⟩
  · unfold swap at landed
    rw [ite_eq_right still] at landed
    cases landed

theorem a_competing_visible_link_invalidates_an_older_edit
    {over : List Link} {lineage : List Nat} {racing addition : Link}
    (recorded : readOver over lineage = some over) (visible : racing.scope ∈ lineage)
    (different : racing ≠ addition) (punctured outside : Bool) :
    swap ⟨racing :: over, punctured⟩ over addition outside = none := by
  apply a_changed_predecessor_refuses_the_whole_leaf_edit
  intro same
  have listed : racing ∈ over := by
    rw [← same]
    simp [different]
  exact (a_fresh_over_has_no_link_the_view_would_follow recorded).2 racing listed visible

def lost (reached overlay punctured hasSuccessor : Bool) : Bool :=
  reached && !overlay && punctured && !hasSuccessor

theorem a_reached_punctured_page_with_no_replacement_is_lost : lost true false true false = true := rfl

theorem a_patch_of_the_same_length_keeps_the_original_page_coordinates
    (baseStart patchStart baseLength patchLength offset : Nat)
    (equal : patchLength = baseLength) (inside : baseStart ≤ offset ∧ offset < baseStart + baseLength) :
    patchStart ≤ patchStart + (offset - baseStart) ∧
      patchStart + (offset - baseStart) < patchStart + patchLength := by omega

inductive Reached (linked : Nat → Nat → Prop) (original : Nat) : Nat → Prop where
  | root : Reached linked original original
  | replacement {parent patch : Nat} (fromRoot : Reached linked original parent)
      (link : linked parent patch) : Reached linked original patch

def retained (roots : Nat → Prop) (linked : Nat → Nat → Prop) (object : Nat) : Prop :=
  ∃ root, roots root ∧ Reached linked root object

theorem a_live_original_keeps_every_replacement_in_its_chain
    {roots : Nat → Prop} {linked : Nat → Nat → Prop} {original object : Nat}
    (live : roots original) (path : Reached linked original object) :
    retained roots linked object := ⟨original, live, path⟩

theorem collection_keeps_the_replacements_of_any_retained_object
    {roots : Nat → Prop} {linked : Nat → Nat → Prop} {object patch : Nat}
    (live : retained roots linked object) (link : linked object patch) : retained roots linked patch := by
  obtain ⟨root, current, reached⟩ := live
  exact ⟨root, current, .replacement reached link⟩

end RTDB.Erase.PageSuccessors
