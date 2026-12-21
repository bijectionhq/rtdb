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

section Probes

omit [DecidableEq A] in
/-- The new packet, its links and both lengths are known. Observing the
listed positions of the held path fixes the result for every replacement
path. No cached summary or validity promise is provided. -/
def DecidesAt (old : List A) (x : A) (links : List A) (probes : List Nat) : Prop :=
  ∀ proposal : List A, proposal.length = old.length →
    (∀ i ∈ probes, proposal[i]? = old[i]?) →
    (agrees proposal (.same x links) ↔ agrees old (.same x links))

omit [DecidableEq A] in
theorem read_overlap (old : List A) (x : A) (links : List A) :
    DecidesAt old x links (List.range (min old.length (links.length + 1))) := by
  intro proposal len reads
  have shared (i : Nat) (inside : i < old.length) (offered : i < (x :: links).length) :
      proposal[i]'(by omega) = old[i] := by
    have same := reads i (List.mem_range.mpr (Nat.lt_min.mpr ⟨inside, offered⟩))
    rw [List.getElem?_eq_getElem (by omega), List.getElem?_eq_getElem inside] at same
    exact Option.some.inj same
  simp only [agrees, overlap]
  exact ⟨fun ok i h k => (shared i h k).symm.trans (ok i (by omega) k),
    fun ok i h k => (shared i (by omega) k).trans (ok i (by omega) k)⟩

/-- Every successful comparison must inspect the entire overlap.
One changed letter at any unobserved position suffices to force refusal. -/
theorem each_held (a b : A) (two : a ≠ b) {old links : List A} {x : A}
    (ok : agrees old (.same x links)) {probes : List Nat} (decides : DecidesAt old x links probes) :
    List.range (min old.length (links.length + 1)) ⊆ probes := by
  intro i member
  obtain ⟨inside, offered⟩ := Nat.lt_min.mp (List.mem_range.mp member)
  by_cases seen : i ∈ probes
  · exact seen
  obtain ⟨fresh, diff⟩ := other a b old[i] two
  have reads : ∀ j ∈ probes, (old.set i fresh)[j]? = old[j]? := by
    intro j read
    have ne : i ≠ j := fun eq => seen (eq ▸ read)
    exact List.getElem?_set_ne ne
  have accepted := (decides (old.set i fresh) List.length_set reads).mpr ok
  have first := (overlap old (x :: links)).mp ok i inside offered
  have second := (overlap _ (x :: links)).mp accepted i (by simpa) offered
  have same := first.trans second.symm
  rw [List.getElem_set_self] at same
  exact False.elim (diff same)

theorem probe_bound (a b : A) (two : a ≠ b) {old links : List A} {x : A}
    (ok : agrees old (.same x links)) :
    (∀ probes, DecidesAt old x links probes → min old.length (links.length + 1) ≤ probes.length) ∧
    ∃ probes, probes.length = min old.length (links.length + 1) ∧ DecidesAt old x links probes := by
  constructor
  · intro probes decides
    simpa using List.nodup_range.length_le_of_subset (each_held a b two ok decides)
  · exact ⟨_, List.length_range, read_overlap old x links⟩

/-- Even on rejection the result depends on some held letter. One
disagreeing position certifies it once found. Locating that position may
still inspect the whole overlap. -/
theorem refusal_certificate {old links : List A} {x : A} (bad : ¬agrees old (.same x links)) :
    ¬DecidesAt old x links [] ∧
    ∃ i, i < min old.length (links.length + 1) ∧ DecidesAt old x links [i] := by
  constructor
  · intro empty
    let offered := x :: links
    by_cases shorter : old.length ≤ offered.length
    · have length : (offered.take old.length).length = old.length := by
        simp only [List.length_take, Nat.min_eq_left shorter]
      exact bad ((empty _ length (by simp)).mp (Or.inl (List.take_prefix _ _)))
    · have length : (offered ++ old.drop offered.length).length = old.length := by
        rw [List.length_append, List.length_drop]
        omega
      exact bad ((empty _ length (by simp)).mp (Or.inr (List.prefix_append _ _)))
  · have conflict : ∃ (i : Nat) (h : i < old.length) (k : i < (x :: links).length),
        old[i] ≠ (x :: links)[i] := by
      apply Classical.byContradiction
      intro no
      apply bad
      rw [agrees, overlap]
      intro i h k
      exact Decidable.byContradiction (fun diff => no ⟨i, h, k, diff⟩)
    obtain ⟨i, h, k, diff⟩ := conflict
    refine ⟨i, Nat.lt_min.mpr ⟨h, k⟩, ?_⟩
    intro proposal length reads
    refine ⟨?_, fun ok => False.elim (bad ok)⟩
    intro ok
    have same := reads i List.mem_cons_self
    rw [List.getElem?_eq_getElem (by omega), List.getElem?_eq_getElem h] at same
    have matching := (overlap proposal (x :: links)).mp ok i (by omega) k
    exact False.elim (diff ((Option.some.inj same).symm.trans matching))

end Probes

/-- Count held letters inspected, stopping at the first discrepancy. -/
def inspected : List A → List A → Nat
  | x :: xs, y :: ys => if x = y then 1 + inspected xs ys else 1
  | _, _ => 0

theorem inspected_bound (old offered : List A) :
    inspected old offered ≤ min old.length offered.length ∧
    (old <+: offered ∨ offered <+: old →
      inspected old offered = min old.length offered.length) := by
  induction old generalizing offered with
  | nil => simp [inspected]
  | cons x xs ih =>
    cases offered with
    | nil => simp [inspected]
    | cons y ys =>
      by_cases eq : x = y
      · subst y
        have prior := ih ys
        simp only [inspected, ↓reduceIte, List.length_cons, List.cons_prefix_cons,
          true_and] at *
        exact ⟨by omega, fun ok => by have := prior.2 ok; omega⟩
      · simp [inspected, eq, Ne.symm eq]

theorem first_conflict (old offered : List A) (bad : ¬(old <+: offered ∨ offered <+: old)) :
    0 < inspected old offered ∧
    (∀ i, i + 1 < inspected old offered → old[i]? = offered[i]?) ∧
    old[inspected old offered - 1]? ≠ offered[inspected old offered - 1]? := by
  induction old generalizing offered with
  | nil => simp at bad
  | cons x xs ih =>
    cases offered with
    | nil => simp at bad
    | cons y ys =>
      by_cases eq : x = y
      · subst y
        have badTail : ¬(xs <+: ys ∨ ys <+: xs) := by simpa using bad
        obtain ⟨pos, before, last⟩ := ih ys badTail
        simp only [inspected, ↓reduceIte]
        refine ⟨by omega, ?_, ?_⟩
        · intro i earlier
          cases i with
          | zero => rfl
          | succ i => exact before i (by omega)
        · rw [show 1 + inspected xs ys - 1 = (inspected xs ys - 1) + 1 by omega]
          exact last
      · simp [inspected, eq]

def supplied : Reply A → Nat
  | .same _ links | .roll _ links => links.length

def charged (old : List A) : Reply A → Nat
  | .same x links => inspected old (x :: links)
  | .roll _ _ => 0

def discarded (old : List A) : Reply A → Nat
  | .same _ _ => 0
  | .roll _ _ => old.length

theorem conservation (old : List A) (reply : Reply A) (ok : agrees old reply) :
    charged old reply + discarded old reply + (select old reply).length = old.length + supplied reply := by
  cases reply with
  | roll => simp [charged, discarded, select, supplied]
  | same x links =>
    rw [charged, (inspected_bound old (x :: links)).2 ok, discarded, select, supplied]
    split <;> simp only [List.length_cons, List.length_tail] at * <;> omega

def work (old : List A) : List (Reply A) → Nat
  | [] => 0
  | reply :: later => charged old reply +
      if agrees old reply then work (select old reply) later else 0

def retired (old : List A) : List (Reply A) → Nat
  | [] => 0
  | reply :: later => discarded old reply +
      if agrees old reply then retired (select old reply) later else 0

/-- Within one pass a sharper accounting than summing the per-reply caps.
Each initially held or incoming link pays once, is discarded on a roll,
or remains outstanding. This counts comparisons, excluding prior verification,
retried passes, physical reads and the work of establishing a roll. -/
theorem total {old next : List A} {future : List (Reply A)} (ok : run old future = some next) :
    work old future + retired old future + next.length = old.length + (future.map supplied).sum := by
  induction future generalizing old with
  | nil =>
    rw [run] at ok
    cases ok
    simp [work, retired]
  | cons reply later ih =>
    rw [run] at ok
    split at ok
    · rename_i good
      have now := conservation old reply good
      have after := ih ok
      simp only [work, retired, good, ↓reduceIte, List.map_cons, List.sum_cons]
      omega
    · contradiction

theorem linear (old : List A) (future : List (Reply A)) :
    work old future + retired old future ≤ old.length + (future.map supplied).sum := by
  induction future generalizing old with
  | nil => simp [work, retired]
  | cons reply later ih =>
    simp only [work, retired, List.map_cons, List.sum_cons]
    split
    · rename_i good
      have now := conservation old reply good
      have after := ih (select old reply)
      omega
    · cases reply with
      | roll => simp [discarded, charged]
      | same x links =>
        have bound := (inspected_bound old (x :: links)).1
        simp only [charged, discarded]
        omega

/-- The former deadline sender replayed the prior prefix after reservation,
then replayed it again to check the incoming packet. On an accepted pass
those two walks end at the previous and current prefix respectively.
This counts only immutable overlap, before final settlement. -/
def rescanning (replies : List (Reply A)) : Nat → Nat
  | 0 => 0
  | n + 1 => rescanning replies n + work [] (replies.take n) + work [] (replies.take (n + 1))

private theorem spend (path : List A) (n : Nat) (bound : n ≤ path.length) :
    run path ((bare path).take n) = some (path.drop n) ∧ work path ((bare path).take n) = n := by
  induction n generalizing path with
  | zero => simp [run, work]
  | succ n ih =>
    cases path with
    | nil => simp at bound
    | cons x xs =>
      have ok : agrees (x :: xs) (.same x []) := by simp [agrees]
      have winner : select (x :: xs) (.same x []) = xs := by cases xs <;> simp [select]
      have cost : charged (x :: xs) (.same x []) = 1 := by cases xs <;> simp [charged, inspected]
      have prior := ih xs (by simpa using bound)
      rw [show bare (x :: xs) = .same x [] :: bare xs from rfl, List.take_succ_cons]
      simp [run, work, ok, winner, cost, prior, Nat.add_comm]

/-- Every projected covering path has an accepted continuation that
exhibits the exact quadratic cost of rescanning and linear streaming cost
at every prefix. Rechecking revocable authority is a separate operation. -/
theorem streaming (first : A) (path : List A) :
    let replies := Reply.same first path :: bare path
    run [] replies = some [] ∧ ∀ n ≤ path.length,
      work [] (replies.take (n + 1)) = n ∧ rescanning replies (n + 1) = n * n := by
  let replies := Reply.same first path :: bare path
  have cost (n : Nat) (bound : n ≤ path.length) : work [] (replies.take (n + 1)) = n := by
    simp [replies, work, charged, inspected, agrees, select, (spend path n bound).2]
  constructor
  · have full := (spend path path.length (Nat.le_refl _)).1
    have len : (bare path).length = path.length := by simp [bare]
    rw [← len, List.take_length, len, List.drop_length] at full
    simpa [run, agrees, select] using full
  intro n bound
  refine ⟨cost n bound, ?_⟩
  change rescanning replies (n + 1) = n * n
  induction n with
  | zero => simp [rescanning, cost, work]
  | succ n ih =>
    have prior : n ≤ path.length := by omega
    rw [rescanning, ih prior, cost n prior, cost (n + 1) bound, Nat.succ_mul, Nat.mul_succ]

end RTDB.Log.PacketCover
