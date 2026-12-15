import Std

namespace RTDB.Repr.OrderedPack

structure Span where
  scope : Nat
  after : Int
  through : Int
  deriving DecidableEq

def Span.covers (span : Span) (position : Int) : Prop :=
  span.after < position ∧ position ≤ span.through

def Span.coversAt (span : Span) (position : Int) : Bool :=
  decide (span.after < position ∧ position ≤ span.through)

inductive Tiles (scope : Nat) : Int → List Span → Int → Prop where
  | empty (endpoint : Int) : Tiles scope endpoint [] endpoint
  | next {tail : List Span} {last : Int} (span : Span)
      (same : span.scope = scope) (nonempty : span.after < span.through)
      (rest : Tiles scope span.through tail last) :
      Tiles scope span.after (span :: tail) last

def checkedChain (scope : Nat) (first last : Int) : List Span → Bool
  | [] => decide (first = last)
  | span :: tail =>
    decide (span.scope = scope ∧ span.after = first ∧ span.after < span.through) &&
      checkedChain scope span.through last tail

theorem checked_chain_tiles (scope : Nat) (first last : Int) (spans : List Span)
    (checked : checkedChain scope first last spans = true) : Tiles scope first spans last := by
  induction spans generalizing first with
  | nil =>
    have same : first = last := by simpa [checkedChain] using checked
    subst last
    exact .empty first
  | cons span tail ih =>
    have guards :
        (span.scope = scope ∧ span.after = first ∧ span.after < span.through) ∧
          checkedChain scope span.through last tail = true := by
      simpa only [checkedChain, Bool.and_eq_true_iff, decide_eq_true_eq] using checked
    obtain ⟨⟨same, starts, nonempty⟩, rest⟩ := guards
    subst first
    exact .next span same nonempty (ih span.through rest)

theorem endpoints_ordered {scope first last spans} (chain : Tiles scope first spans last) : first ≤ last := by
  induction chain with
  | empty _ => exact Int.le_refl _
  | next _ _ nonempty _ ih => exact Int.le_trans (Int.le_of_lt nonempty) ih

theorem member_has_scope {scope first last spans} (chain : Tiles scope first spans last) :
    ∀ span ∈ spans, span.scope = scope := by
  induction chain with
  | empty _ => simp
  | next span same _ _ ih =>
    intro found member
    rcases List.mem_cons.mp member with rfl | inTail
    · exact same
    · exact ih found inTail

theorem cover_within_endpoints {scope first last spans} (chain : Tiles scope first spans last)
    (position : Int) : ∀ span ∈ spans, span.covers position → first < position ∧ position ≤ last := by
  induction chain with
  | empty _ => simp
  | next span _ nonempty rest ih =>
    intro found member covers
    rcases List.mem_cons.mp member with rfl | inTail
    · exact ⟨covers.1, Int.le_trans covers.2 (endpoints_ordered rest)⟩
    · obtain ⟨later, bounded⟩ := ih found inTail covers
      exact ⟨Int.lt_trans nonempty later, bounded⟩

theorem unique_cover {scope first last spans} (chain : Tiles scope first spans last) (position : Int) :
    first < position → position ≤ last →
      ∃ span, span ∈ spans ∧ span.covers position ∧
        ∀ other ∈ spans, other.covers position → other = span := by
  induction chain with
  | empty _ =>
    intro above below
    exact False.elim (Int.not_lt_of_ge below above)
  | next span _ _ rest ih =>
    intro above below
    by_cases inHead : position ≤ span.through
    · refine ⟨span, List.mem_cons_self, ⟨above, inHead⟩, ?_⟩
      intro other member covered
      rcases List.mem_cons.mp member with same | inTail
      · exact same
      · have later := (cover_within_endpoints rest position other inTail covered).1
        exact False.elim (Int.not_lt_of_ge inHead later)
    · have later : span.through < position := Int.lt_of_not_ge inHead
      obtain ⟨chosen, member, covered, unique⟩ := ih later below
      refine ⟨chosen, List.mem_cons_of_mem _ member, covered, ?_⟩
      intro other present contains
      rcases List.mem_cons.mp present with rfl | inTail
      · exact False.elim (inHead contains.2)
      · exact unique other inTail contains

def selectPack (spans : List Span) (generation : Int) : Option Span :=
  spans.find? (fun span => span.coversAt generation)

theorem selection_reads_the_unique_cover {scope first last spans} (chain : Tiles scope first spans last)
    (generation : Int) (above : first < generation) (below : generation ≤ last) :
    ∃ span, selectPack spans generation = some span ∧ span.covers generation ∧
      ∀ other ∈ spans, other.covers generation → other = span := by
  obtain ⟨span, member, covered, unique⟩ := unique_cover chain generation above below
  have present : (selectPack spans generation).isSome := by
    apply List.find?_isSome.mpr
    exact ⟨span, member, decide_eq_true covered⟩
  cases found : selectPack spans generation with
  | none => simp [found] at present
  | some chosen =>
    have lookup : spans.find? (fun span => span.coversAt generation) = some chosen := found
    have inList := List.mem_of_find?_eq_some lookup
    have hit : chosen.coversAt generation = true := List.find?_some (p := fun span : Span => span.coversAt generation) lookup
    have covers : chosen.covers generation :=
      of_decide_eq_true (p := chosen.after < generation ∧ generation ≤ chosen.through) hit
    have same := unique chosen inList covers
    exact ⟨chosen, rfl, covers, fun other listed hits => (unique other listed hits).trans same.symm⟩

structure Trie where
  key : Nat
  position : Int
  level : Nat

def higherThan (cut : Int) (trie : Trie) : Bool := decide (cut < trie.position)

def tailAfter (cut : Int) (live : List Trie) : Option (List Trie) :=
  let tail := live.filter (higherThan cut)
  if tail.all (fun trie => decide (trie.level = 0)) then some tail else none

theorem tail_selection_exact (cut : Int) (live tail : List Trie)
    (admitted : tailAfter cut live = some tail) :
    tail = live.filter (higherThan cut) ∧
      ∀ trie, trie ∈ tail ↔ trie ∈ live ∧ cut < trie.position ∧ trie.level = 0 := by
  cases checked : (live.filter (higherThan cut)).all (fun trie => decide (trie.level = 0)) with
  | false => simp [tailAfter, checked] at admitted
  | true =>
    have same : live.filter (higherThan cut) = tail := by simpa [tailAfter, checked] using admitted
    have levelZero : ∀ trie ∈ live.filter (higherThan cut), trie.level = 0 := by
      simpa only [List.all_eq_true, decide_eq_true_eq] using checked
    subst tail
    refine ⟨rfl, ?_⟩
    intro trie
    constructor
    · intro present
      obtain ⟨member, after⟩ := List.mem_filter.mp present
      exact ⟨member, of_decide_eq_true after, levelZero trie present⟩
    · rintro ⟨member, after, _⟩
      exact List.mem_filter.mpr ⟨member, decide_eq_true after⟩

theorem tail_preserves_source_order (cut : Int) (live tail : List Trie)
    (ordered : live.Pairwise (fun left right => left.position ≤ right.position))
    (admitted : tailAfter cut live = some tail) :
    tail.Pairwise (fun left right => left.position ≤ right.position) := by
  rw [(tail_selection_exact cut live tail admitted).1]
  exact List.Pairwise.filter _ ordered

theorem tail_keeps_each_trie_once (cut : Int) (live tail : List Trie) (unique : live.Nodup)
    (admitted : tailAfter cut live = some tail) : tail.Nodup := by
  rw [(tail_selection_exact cut live tail admitted).1]
  exact List.Pairwise.filter _ unique

def validatePage (referenceLength actualLength : Nat) (referenceDigest actualDigest : List UInt8) :
    Bool :=
  decide (referenceLength = actualLength ∧ referenceDigest = actualDigest)

theorem page_admission_checks_length_and_digest (size got : Nat) (digest observed : List UInt8) :
    validatePage size got digest observed = true ↔ size = got ∧ digest = observed := by
  simp [validatePage]

def eraseScope (inputs : List (Nat × Bool)) : Nat :=
  inputs.foldl (fun scope (position, erased) => if erased then max scope (position + 1) else scope) 0

private theorem folded_erase_scope_is_zero_iff_no_erase
    (inputs : List (Nat × Bool)) (scope : Nat) :
    inputs.foldl (fun scope (position, erased) => if erased then max scope (position + 1) else scope) scope = 0 ↔
      scope = 0 ∧ ∀ input ∈ inputs, input.2 = false := by
  induction inputs generalizing scope with
  | nil => simp
  | cons input rest ih =>
    rcases input with ⟨position, erased⟩
    cases erased with
    | false => simp [ih, List.mem_cons, or_imp, forall_and]
    | true =>
      have positive : 0 < max scope (position + 1) :=
        Nat.lt_of_lt_of_le (Nat.zero_lt_succ _) (Nat.le_max_right _ _)
      simp [ih, Nat.ne_of_gt positive, List.mem_cons, or_imp, forall_and]

theorem advance_guard_declines_any_erase (inputs : List (Nat × Bool)) :
    eraseScope inputs = 0 ↔ ∀ input ∈ inputs, input.2 = false := by
  simpa [eraseScope] using folded_erase_scope_is_zero_iff_no_erase inputs 0

#print axioms checked_chain_tiles
#print axioms member_has_scope
#print axioms unique_cover
#print axioms selection_reads_the_unique_cover
#print axioms tail_selection_exact
#print axioms tail_preserves_source_order
#print axioms tail_keeps_each_trie_once
#print axioms page_admission_checks_length_and_digest
#print axioms advance_guard_declines_any_erase

end RTDB.Repr.OrderedPack
