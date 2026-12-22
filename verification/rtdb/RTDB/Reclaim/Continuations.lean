import RTDB.Core.Subset
import RTDB.Recovery.RegisterPlacement

set_option autoImplicit false

/-!
The response cursor of a paged inventory is opaque. Here α ranges over
nonempty tokens. Missing and explicitly empty fields are distinct. A
traversal can receive any finite list of replies, including a partial
one and an out-of-protocol duplicate.
-/

namespace RTDB.Reclaim.Continuations

open RTDB.Core.Encoding

inductive Reply (α : Type) where
  | last
  | empty
  | next (token : α)

variable {α : Type} [DecidableEq α] {names xs ys : List α}

/-- Count only accepted nonterminal pages. An unfinished traversal
returns none. A final page returns true and a refusal returns false. -/
def follow (seen : List α) : List (Reply α) → Nat × Option Bool
  | [] => (0, none)
  | .last :: _ => (0, some true)
  | .empty :: _ => (0, some false)
  | .next x :: rest =>
    if x ∈ seen then (0, some false)
    else
      let p := follow (x :: seen) rest
      (p.1 + 1, p.2)

/-- The weak observer sees successful exhaustion only. -/
def complete (seen : List α) (input : List (Reply α)) : Bool :=
  (follow seen input).2 == some true

theorem pending (seen tokens : List α) :
    (follow seen (tokens.map Reply.next)).2 = none ↔
      tokens.Nodup ∧ ∀ x ∈ tokens, x ∉ seen := by
  induction tokens generalizing seen with
  | nil => simp [follow]
  | cons x rest ih =>
    rw [List.map_cons, follow]
    by_cases repeated : x ∈ seen
    · simp [repeated]
    · rw [List.forall_mem_cons]
      simp only [repeated, ite_false, ih, List.nodup_cons, not_false_eq_true, true_and, List.mem_cons, not_or]
      constructor
      · rintro ⟨unique, fresh⟩
        exact ⟨⟨fun h => (fresh x h).1 rfl, unique⟩, fun t h => (fresh t h).2⟩
      · rintro ⟨⟨no, unique⟩, fresh⟩
        exact ⟨unique, fun t h => ⟨fun same => no (same ▸ h), fresh t h⟩⟩

/-- After a legal prefix the guard needs just its tokens. Order of
receipt is irrelevant even to the exact position of the next error. -/
theorem append (seen tokens : List α) (input : List (Reply α))
    (ok : (follow seen (tokens.map Reply.next)).2 = none) :
    follow seen (tokens.map Reply.next ++ input) =
      let p := follow (tokens.reverse ++ seen) input
      (p.1 + tokens.length, p.2) := by
  induction tokens generalizing seen with
  | nil => simp
  | cons x rest ih =>
    rw [List.map_cons, follow] at ok
    by_cases repeated : x ∈ seen
    · simp [repeated] at ok
    · rw [ite_eq_right repeated] at ok
      rw [List.map_cons, List.cons_append, follow, ite_eq_right repeated, ih (x :: seen) ok]
      simp [Nat.add_assoc]

def Same (xs ys : List α) := ∀ x, x ∈ xs ↔ x ∈ ys

theorem sufficient (same : Same xs ys) : follow xs = follow ys := by
  funext input
  induction input generalizing xs ys with
  | nil => rfl
  | cons token rest ih =>
    cases token with
    | last | empty => rfl
    | next x =>
      rw [follow, follow]
      by_cases seen : x ∈ xs
      · rw [ite_eq_left seen, ite_eq_left ((same x).mp seen)]
      · rw [ite_eq_right seen, ite_eq_right (fun m => seen ((same x).mpr m))]
        have step : Same (x :: xs) (x :: ys) := fun y => by simp only [List.mem_cons, same y]
        rw [ih step]

/-- Retrying one token followed by an explicit last page
distinguishes any discrepancy in the set of earlier tokens. -/
theorem quotient : complete xs = complete ys ↔ Same xs ys := by
  constructor
  · intro eq x
    have answer := congrFun eq [.next x, .last]
    by_cases left : x ∈ xs <;> by_cases right : x ∈ ys <;>
      simp [complete, follow, left, right] at answer ⊢
  · intro same
    funext input
    rw [complete, complete, sufficient same]

theorem exact : follow xs = follow ys ↔ Same xs ys := by
  refine ⟨fun eq => quotient.mp ?_, sufficient⟩
  funext input
  rw [complete, complete, eq]

/-- Arbitrary order is allowed. All and only these token histories
are prefixes that could leave an inventory unfinished. -/
def Allowed (names xs : List α) := xs ⊆ names ∧ xs.Nodup

theorem reached : Allowed names xs ↔
    xs ⊆ names ∧ (follow [] (xs.map Reply.next)).2 = none := by
  simp [Allowed, pending]

private def canonical (names xs : List α) := names.filter (fun x => decide (x ∈ xs))

private theorem canonical_same (ok : Allowed names xs) : Same xs (canonical names xs) := by
  intro x
  simp only [canonical, List.mem_filter, decide_eq_true_eq]
  exact ⟨fun h => ⟨ok.1 h, h⟩, And.right⟩

private theorem capacity {A : Type} (observe : List α → A)
    (observable : ∀ a b, observe a = observe b ↔ Same a b)
    (distinct : names.Nodup) (width : Nat) :
    Fits (Allowed names) observe width ↔ 2 ^ names.length ≤ width := by
  refine (Subset.subsets distinct).quotient_iff (canonical names) observe
    (fun _ _ => Subset.filtered ..) ?_ ?_
  · intro chosen valid
    refine ⟨chosen, ?_, valid⟩
    have sub : chosen.Sublist names := by
      conv => lhs; rw [← valid]
      exact List.filter_sublist
    exact ⟨sub.subset, sub.nodup distinct⟩
  · intro a b left right
    rw [observable]
    constructor
    · intro same
      exact List.filter_congr (fun x _ => by simp only [same x])
    · intro eq x
      rw [canonical_same left x, canonical_same right x, eq]

theorem exact_codes (distinct : names.Nodup) (width : Nat) :
    (Fits (Allowed names) complete width ↔ 2 ^ names.length ≤ width) ∧
    (Fits (Allowed names) follow width ↔ 2 ^ names.length ≤ width) :=
  ⟨capacity complete (fun _ _ => quotient) distinct width, capacity follow (fun _ _ => exact) distinct width⟩

theorem bit_capacity (distinct : names.Nodup) (bits : Nat) :
    Fits (Allowed names) complete (2 ^ bits) ↔ names.length ≤ bits := by
  rw [(exact_codes distinct _).1, bits_order]

open RTDB.Recovery
open RegisterPlacement (On page interleavings)

/-! A caller may also know the exact number of accepted nonterminal
pages. Mark each member of the alphabet by whether it has appeared.
The two constant subsequences are known, so only their interleaving
must be encoded. -/

private abbrev Mark := Bool × Unit

private def marks (names xs : List α) : List Mark :=
  names.map (fun x => (decide (x ∈ xs), ()))

private theorem classified (left : Allowed names xs) (right : Allowed names ys) :
    Same xs ys ↔ marks names xs = marks names ys := by
  constructor
  · intro same
    exact List.map_congr_left (fun x _ => by simp only [same x])
  · intro eq x
    by_cases h : x ∈ names
    · have bit := List.map_inj_left.mp eq x h
      simpa using bit
    · exact ⟨fun m => False.elim (h (left.1 m)), fun m => False.elim (h (right.1 m))⟩

private theorem marked (distinct : names.Nodup) (ok : Allowed names xs) :
    (page id true (marks names xs)).length = xs.length := by
  have count (ns : List α) :
      (page id true (marks ns xs)).length = (canonical ns xs).length := by
    induction ns with
    | nil => rfl
    | cons x rest ih =>
      unfold page marks canonical at *
      by_cases mem : x ∈ xs <;> simpa [mem] using ih
  have sub : (canonical names xs).Nodup := List.filter_sublist.nodup distinct
  have same := canonical_same ok
  exact (count names).trans (Nat.le_antisymm
    (Subset.length_le sub (fun x mem => (same x).mpr mem))
    (Subset.length_le ok.2 (fun x mem => (same x).mp mem)))

private def stripe (bit : Bool) (n : Nat) : List Mark := List.replicate n (bit, ())

private theorem side (bit : Bool) (n : Nat) : On id bit (stripe bit n) := by
  intro x mem
  obtain ⟨_, rfl⟩ := List.mem_replicate.mp mem
  rfl

private theorem monochrome (bit : Bool) (word : List Mark) :
    page id bit word = stripe bit (page id bit word).length := by
  induction word with
  | nil => rfl
  | cons head word ih =>
    obtain ⟨value, _⟩ := head
    cases value <;> cases bit <;> simp [page, stripe, List.replicate_succ] at ih ⊢ <;> exact ih

private theorem total (word : List Mark) :
    (page id false word).length + (page id true word).length = word.length := by
  induction word with
  | nil => rfl
  | cons head word ih =>
    obtain ⟨value, _⟩ := head
    cases value <;> simp [page] at ih ⊢ <;> omega

private def selected : List α → List Mark → List α
  | x :: rest, (true, _) :: word => x :: selected rest word
  | _ :: rest, (false, _) :: word => selected rest word
  | _, _ => []

private theorem realize (distinct : names.Nodup) (word : List Mark) (len : word.length = names.length) :
    Allowed names (selected names word) ∧ marks names (selected names word) = word := by
  induction names generalizing word with
  | nil =>
    have : word = [] := List.length_eq_zero_iff.mp len
    subst word
    exact ⟨⟨List.Subset.refl _, .nil⟩, rfl⟩
  | cons x rest ih =>
    cases word with
    | nil => exact False.elim (Nat.succ_ne_zero _ len.symm)
    | cons head word =>
      obtain ⟨bit, _⟩ := head
      obtain ⟨fresh, tail⟩ := List.nodup_cons.mp distinct
      obtain ⟨ok, back⟩ := ih tail word (Nat.succ.inj len)
      have unseen : x ∉ selected rest word := fun m => fresh (ok.1 m)
      cases bit
      · rw [selected]
        refine ⟨⟨fun _ m => .tail _ (ok.1 m), ok.2⟩, ?_⟩
        unfold marks at *
        simp [unseen, back]
      · rw [selected]
        refine ⟨⟨List.cons_subset_cons _ ok.1, List.nodup_cons.mpr ⟨unseen, ok.2⟩⟩, ?_⟩
        have tail_eq : marks rest (x :: selected rest word) = marks rest (selected rest word) := by
          refine List.map_congr_left ?_
          intro y mem
          have ne : y ≠ x := fun eq => fresh (eq ▸ mem)
          simp [ne]
        unfold marks at *
        rw [List.map_cons, tail_eq, back]
        simp

private theorem fixed {A : Type} (observe : List α → A)
    (observable : ∀ a b, observe a = observe b ↔ Same a b)
    (distinct : names.Nodup) (k width : Nat) (room : k ≤ names.length) :
    Fits (fun xs => Allowed names xs ∧ xs.length = k) observe width ↔
      Charges.states (names.length - k) k ≤ width := by
  let book := interleavings id _ _ (side false (names.length - k)) (side true k)
  have size (bit : Bool) (n : Nat) : (stripe bit n).length = n := List.length_replicate
  have count : Charges.states (stripe false (names.length - k)).length (stripe true k).length =
      Charges.states (names.length - k) k := by rw [size, size]
  rw [← count]
  refine book.quotient_iff (marks names) observe ?_ ?_ ?_
  · rintro xs ⟨ok, length⟩
    have right := (marked distinct ok).trans length
    have left := total (marks names xs)
    have count : (marks names xs).length = names.length := List.length_map _
    have rest : (page id false (marks names xs)).length = names.length - k := by omega
    exact ⟨(monochrome _ _).trans (congrArg (stripe false) rest),
      (monochrome _ _).trans (congrArg (stripe true) right)⟩
  · rintro word ⟨left, right⟩
    have n := total word
    rw [left, right, size, size] at n
    obtain ⟨ok, back⟩ := realize distinct word (by omega)
    refine ⟨_, ⟨ok, ?_⟩, back⟩
    rw [← marked distinct ok, back, right, size]
  · exact fun _ _ a b => (observable _ _).trans (classified a.1 b.1)

/-- With k prior tokens, exactly choose(n,k) codewords are required.
The binomial identity is `Charges.binomial`. -/
theorem known_count (distinct : names.Nodup) (k width : Nat) (room : k ≤ names.length) :
    let histories := fun xs => Allowed names xs ∧ xs.length = k
    let need := Charges.states (names.length - k) k
    (Fits histories complete width ↔ need ≤ width) ∧ (Fits histories follow width ↔ need ≤ width) :=
  ⟨fixed complete (fun _ _ => quotient) distinct k width room,
   fixed follow (fun _ _ => exact) distinct k width room⟩

/-- Without an alphabet bound there is no universal finite code,
even for a single previously accepted token. -/
theorem unbounded (width : Nat) :
    ¬ Fits (fun xs : List Nat => xs.length = 1) complete width := by
  rintro ⟨store, read, correct⟩
  apply Nat.not_succ_le_self width
  refine fit_codes (fun i => store [i.val]) ?_
  intro i j eq
  have same := quotient.mp
    ((correct [i.val] rfl).symm.trans ((congrArg read eq).trans (correct [j.val] rfl)))
  exact Fin.ext (List.mem_singleton.mp ((same i.val).mp (.head _)))

end RTDB.Reclaim.Continuations
