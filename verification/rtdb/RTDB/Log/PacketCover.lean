import Init

set_option autoImplicit false

namespace RTDB.Log.PacketCover

open List

/-!
Packet overlap after origin, authority, adjacency and individual seal verification.
A letter is the signed span, plaintext root and chain transition inspected by
`segment_log/cover.rs`. Commit, signature and wall ceiling are absent from this
comparison. A roll has already established the predecessor's installed end.
The lower bound admits arbitrary projected letters, including adverse claims.
It does not assert that any key holder can produce two conflicting valid seals.
-/

variable {A : Type}

inductive Reply (A : Type) where
  | same (packet : A) (links : List A)
  | roll (packet : A) (links : List A)

def agrees (old : List A) : Reply A → Prop
  | .same x links => old <+: x :: links ∨ x :: links <+: old
  | .roll _ _ => True

instance [DecidableEq A] (old : List A) (reply : Reply A) : Decidable (agrees old reply) := by
  cases reply <;> unfold agrees <;> infer_instance

private theorem overlap (l r : List A) :
    (l <+: r ∨ r <+: l) ↔
      ∀ (i : Nat) (hl : i < l.length) (hr : i < r.length), l[i] = r[i] := by
  induction l generalizing r with
  | nil => simp
  | cons x xs ih =>
    cases r with
    | nil => simp
    | cons y ys =>
      simp only [List.cons_prefix_cons, List.length_cons]
      constructor
      · intro same
        have heads : x = y := same.elim And.left fun h => h.1.symm
        have rest := (ih ys).mp (same.imp And.right And.right)
        intro i hl hr
        cases i with
        | zero => exact heads
        | succ i => exact rest i (Nat.lt_of_succ_lt_succ hl) (Nat.lt_of_succ_lt_succ hr)
      · intro same
        have heads : x = y := same 0 (Nat.zero_lt_succ _) (Nat.zero_lt_succ _)
        have rest := (ih ys).mpr fun i hl hr => same (i + 1) (Nat.succ_lt_succ hl) (Nat.succ_lt_succ hr)
        exact rest.imp (And.intro heads) (And.intro heads.symm)

/-- The two tests performed by `advance_cover` after projecting out the
re-signable fields. An empty old path imposes no condition on the send. -/
theorem agrees_iff (old links : List A) (x : A) :
    agrees old (.same x links) ↔
      (∀ h : 0 < old.length, old[0] = x) ∧
      ∀ (i : Nat) (h : i + 1 < old.length) (k : i < links.length), old[i + 1] = links[i] := by
  rw [agrees, overlap]
  constructor
  · intro same
    exact ⟨fun h => same 0 h (Nat.zero_lt_succ _), fun i h k => same (i + 1) h (Nat.succ_lt_succ k)⟩
  · rintro ⟨first, rest⟩ i h k
    cases i with
    | zero => exact first h
    | succ i => exact rest i h (Nat.lt_of_succ_lt_succ k)

/-- The reference keeps every outstanding path in the current segment.
Only one packet is consumed from each path per reply. -/
def retain (all : List (List A)) : Reply A → List (List A)
  | .same _ links => links :: all.map List.tail
  | .roll _ links => [links]

def legal (all : List (List A)) : List (Reply A) → Prop
  | [] => True
  | reply :: later => (∀ held ∈ all, agrees held reply) ∧ legal (retain all reply) later

/-- The implementation borrows the new reply on equal remaining lengths. -/
def select (old : List A) : Reply A → List A
  | .same _ links => if links.length < old.tail.length then old.tail else links
  | .roll _ links => links

def run [DecidableEq A] (old : List A) : List (Reply A) → Option (List A)
  | [] => some old
  | reply :: later => if agrees old reply then run (select old reply) later else none

/-- The singleton empty path is the neutral initial reference state. -/
def Represents (all : List (List A)) (old : List A) : Prop :=
  old ∈ all ∧ ∀ held ∈ all, held <+: old

theorem initial : Represents ([[]] : List (List A)) [] := by simp [Represents]

private theorem tails {l r : List A} (h : l <+: r) : l.tail <+: r.tail := by
  cases l with
  | nil => simp
  | cons x xs =>
    cases r with
    | nil => simp at h
    | cons y ys => exact (List.cons_prefix_cons.mp h).2

theorem Represents.agreement {all : List (List A)} {old : List A}
    (h : Represents all old) (reply : Reply A) :
    agrees old reply ↔ ∀ held ∈ all, agrees held reply := by
  refine ⟨?_, fun every => every old h.1⟩
  intro ok held mem
  have covered := h.2 held mem
  cases reply with
  | roll => trivial
  | same x links =>
    rcases ok with grows | short
    · exact Or.inl (covered.trans grows)
    · exact List.prefix_or_prefix_of_prefix covered short

theorem Represents.step {all : List (List A)} {old : List A}
    (h : Represents all old) (reply : Reply A) (ok : agrees old reply) :
    Represents (retain all reply) (select old reply) := by
  cases reply with
  | roll => simp [retain, select, Represents]
  | same x links =>
    have comparable : old.tail <+: links ∨ links <+: old.tail :=
      ok.imp tails tails
    simp only [retain, select]
    split
    · rename_i shorter
      have small := comparable.resolve_left (fun le => Nat.not_lt_of_ge le.length_le shorter)
      refine ⟨List.mem_cons_of_mem _ (List.mem_map_of_mem h.1), ?_⟩
      intro held mem
      rcases List.mem_cons.mp mem with rfl | rest
      · exact small
      · obtain ⟨path, member, rfl⟩ := List.mem_map.mp rest
        exact tails (h.2 path member)
    · rename_i longer
      have le : old.tail <+: links := comparable.elim id fun p =>
        List.prefix_of_prefix_length_le List.prefix_rfl p (Nat.le_of_not_gt longer)
      refine ⟨List.mem_cons_self, ?_⟩
      intro held mem
      rcases List.mem_cons.mp mem with rfl | rest
      · exact List.prefix_rfl
      · obtain ⟨path, member, rfl⟩ := List.mem_map.mp rest
        exact (tails (h.2 path member)).trans le

/-- This holds for every prefix of a future, hence also the first refusal.
No consistency hypothesis on the incoming paths is required. -/
theorem exact_run [DecidableEq A] {all : List (List A)} {old : List A}
    (h : Represents all old) (future : List (Reply A)) :
    (run old future).isSome = true ↔ legal all future := by
  induction future generalizing all old with
  | nil => simp [run, legal]
  | cons reply later ih =>
    simp only [run, legal, ← h.agreement reply]
    split
    · rename_i ok
      simpa [ok] using ih (h.step reply ok)
    · rename_i bad
      simp [bad]

theorem final_path [DecidableEq A] {all : List (List A)} {old next : List A}
    (h : Represents all old) {future : List (Reply A)} (ok : run old future = some next) :
    Represents (future.foldl retain all) next := by
  induction future generalizing all old with
  | nil =>
    rw [run] at ok
    cases ok
    exact h
  | cons reply later ih =>
    rw [run] at ok
    split at ok
    · rename_i good
      exact ih (h.step reply good) ok
    · contradiction

/-- In the degenerate alphabet there is only one decision language. -/
theorem unanimous [Subsingleton A] (all : List (List A)) (future : List (Reply A)) :
    legal all future := by
  induction future generalizing all with
  | nil => trivial
  | cons reply later ih =>
    refine ⟨?_, ih _⟩
    intro held _
    cases reply with
    | roll => trivial
    | same x links =>
      rw [agrees, overlap]
      exact fun _ _ _ => Subsingleton.elim _ _

variable [DecidableEq A]

/-- Every projected path is reachable by a single reply. -/
theorem reachable (x : A) (path : List A) : run [] [.same x path] = some path := by
  simp [run, agrees, select]

theorem residual (old : List A) (past future : List (Reply A)) :
    run old (past ++ future) = (run old past).bind (fun next => run next future) := by
  induction past generalizing old with
  | nil => rfl
  | cons reply later ih =>
    simp only [List.cons_append, run]
    split
    · exact ih _
    · rfl

/-- Use only future packets with no additional covering votes. -/
def bare (word : List A) : List (Reply A) := word.map fun x => .same x []

def accepts (held word : List A) : Bool := (run held (bare word)).isSome

@[simp] theorem accepts_nil (held : List A) : accepts held [] = true := by
  simp [accepts, bare, run]

@[simp] theorem empty_accepts (word : List A) : accepts [] word = true := by
  induction word with
  | nil => simp
  | cons x xs ih => simpa [accepts, bare, run, agrees, select] using ih

theorem accepts_cons (x y : A) (held word : List A) :
    accepts (x :: held) (y :: word) = if x = y then accepts held word else false := by
  by_cases eq : x = y
  · subst y
    cases held <;> simp [accepts, bare, run, agrees, select]
  · simp [accepts, bare, run, agrees, eq, Ne.symm eq]

private theorem other (a b x : A) (two : a ≠ b) : ∃ y, x ≠ y := by
  by_cases eq : x = a
  · exact ⟨b, eq ▸ two⟩
  · exact ⟨a, eq⟩

/-- Different residual paths are separated after at most one more
packet than the shorter path. No new covering votes are needed. -/
theorem separate (a b : A) (two : a ≠ b) (l r : List A) (diff : l ≠ r) :
    ∃ word : List A, word.length ≤ min l.length r.length + 1 ∧ accepts l word ≠ accepts r word := by
  induction l generalizing r with
  | nil =>
    cases r with
    | nil => exact False.elim (diff rfl)
    | cons y ys =>
      obtain ⟨x, ne⟩ := other a b y two
      exact ⟨[x], by simp, by simp [accepts_cons, ne]⟩
  | cons x xs ih =>
    cases r with
    | nil =>
      obtain ⟨y, ne⟩ := other a b x two
      exact ⟨[y], by simp, by simp [accepts_cons, ne]⟩
    | cons y ys =>
      by_cases eq : x = y
      · subst y
        obtain ⟨word, bound, witness⟩ := ih ys (fun e => diff (congrArg (List.cons x) e))
        exact ⟨x :: word, by simp only [List.length_cons]; omega, by simpa [accepts_cons] using witness⟩
      · exact ⟨[x], by simp, by simp [accepts_cons, Ne.symm eq]⟩

/-- Matching a common prefix cannot distinguish the paths sooner under
the bare-packet language. Taking unequal next letters attains the bound. -/
theorem common (p l r word : List A) (short : word.length ≤ p.length) :
    accepts (p ++ l) word = accepts (p ++ r) word := by
  induction p generalizing word with
  | nil => simp at short; simp [short]
  | cons x xs ih =>
    cases word with
    | nil => simp
    | cons y ys =>
      simp only [List.length_cons, Nat.succ_le_succ_iff] at short
      simp only [List.cons_append, accepts_cons, ih ys short]

private theorem consume (p l word : List A) : accepts (p ++ l) (p ++ word) = accepts l word := by
  induction p with
  | nil => rfl
  | cons x xs ih => simp [accepts_cons, ih]

theorem sharp (a b : A) (two : a ≠ b) (p : List A) :
    (∀ word : List A, word.length ≤ p.length → accepts p word = accepts (p ++ [a]) word) ∧
    accepts p (p ++ [b]) ≠ accepts (p ++ [a]) (p ++ [b]) := by
  constructor
  · intro word short
    simpa using common p [] [a] word short
  · have yes := consume p [] [b]
    simp only [List.append_nil, empty_accepts] at yes
    simp [yes, consume, accepts_cons, two]

/-- Equality of residual paths is exactly future equivalence of the
uncompressed references, including arbitrary later rolls and overlaps. -/
theorem quotient (a b : A) (two : a ≠ b) {left right : List (List A)} {l r : List A}
    (hl : Represents left l) (hr : Represents right r) :
    (∀ future, legal left future ↔ legal right future) ↔ l = r := by
  constructor
  · intro equiv
    apply Decidable.byContradiction
    intro diff
    obtain ⟨word, _, witness⟩ := separate a b two l r diff
    apply witness
    exact Bool.eq_iff_iff.mpr ((exact_run hl (bare word)).trans
      ((equiv (bare word)).trans (exact_run hr (bare word)).symm))
  · rintro rfl future
    exact (exact_run hl future).symm.trans (exact_run hr future)

/-- Equality of executable results is the quotient of all projected
histories. All refused histories share a single stopped state. -/
theorem histories (a b : A) (two : a ≠ b) (left right : List (Reply A)) :
    (∀ later, legal [[]] (left ++ later) ↔ legal [[]] (right ++ later)) ↔
      run [] left = run [] right := by
  simp only [← exact_run initial, residual]
  constructor
  · intro equiv
    generalize run [] left = l at equiv ⊢
    generalize run [] right = r at equiv ⊢
    cases l with
    | none =>
      cases r with
      | none => rfl
      | some r => specialize equiv []; simp [run] at equiv
    | some l =>
      cases r with
      | none => specialize equiv []; simp [run] at equiv
      | some r =>
        apply congrArg some
        apply Decidable.byContradiction
        intro diff
        obtain ⟨word, _, witness⟩ := separate a b two l r diff
        exact witness (Bool.eq_iff_iff.mpr (equiv (bare word)))
  · intro same later
    rw [same]

theorem minimal {S : Type} (a b : A) (two : a ≠ b) (encode : List A → S) (answers : S → List A → Bool)
    (correct : ∀ held word, answers (encode held) word = accepts held word)
    {l r : List A} (same : encode l = encode r) : l = r := by
  apply Decidable.byContradiction
  intro diff
  obtain ⟨word, _, witness⟩ := separate a b two l r diff
  exact witness (by rw [← correct, ← correct, same])

end RTDB.Log.PacketCover
