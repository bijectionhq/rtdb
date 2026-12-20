import RTDB.Read.VisibleWindow

set_option autoImplicit false

/-!
# RTDB.Read.Sections

A read over hot and cold runs, as a commuting instance of `Logkeeper.Fold`.

A key's versions lie in runs, some in the hot catalog and some offloaded to
cold manifests. An offload moves whole runs, not necessarily the oldest. A
read merges every run's versions newest first by commit position (the trie
merge's scan precedence), so its answer depends only on which versions there
are, not on which run holds them. `sections` folds versions into the newest
position defining each instant; its `op` is a pointwise `max`, so it commutes:

* `read_split`: read(hot ∪ cold) = read(hot) ⊕ read(cold), for every
  partition of the versions into hot and cold runs (`Logkeeper.Fold.read_split`);
* `offload_read`: moving any versions from hot to cold keeps the read
  (`Logkeeper.Fold.offload_preserves`);
* `show_newest`: on a newest-first history, the version the row-history fold
  shows (`RTDB.Read.VisibleWindow.show_`) is the one at that newest position,
  so the two folds agree on what a read returns;
* `Controls.show_newest_needs_the_order`: `show_newest` is not a
  `Logkeeper.Fold.Morphism` (Logkeeper 9a4606ee) between the two folds; it holds only on a
  newest-first history, which appending does not preserve;
* `Controls.dropped_tombstone_resurrects`: an offloaded run must keep its
  erases. Over an older live version in another run, dropping an erase
  changes the read.

The Rust owners are the cold selector
(`fold-persisted/src/persisted/cold_manifests.rs`, `matching_cold_tries`)
and the trie merge its callers feed it into.
-/

namespace RTDB.Read.Sections

open RTDB.Read.VisibleWindow

variable {V : Type}

/-- The newest position defining each instant, if any. -/
abbrev Newest := Int → Option Nat

/-- The newer of two positions. -/
def newer : Option Nat → Option Nat → Option Nat
  | some x, some y => some (max x y)
  | some x, none => some x
  | none, y => y

theorem newer_comm (a b : Option Nat) : newer a b = newer b a := by
  cases a <;> cases b <;> simp [newer, Nat.max_comm]

theorem newer_assoc (a b c : Option Nat) : newer (newer a b) c = newer a (newer b c) := by
  cases a <;> cases b <;> cases c <;> simp [newer, Nat.max_assoc]

/-- Pointwise newer. -/
def join (a b : Newest) : Newest := fun t => newer (a t) (b t)

/-- The position at which a version defines an instant. -/
def positionAt (e : Version V) (t : Int) : Option Nat :=
  if e.defines t then some e.at_ else none

/-- The newest position defining each instant over a set of versions. -/
def newestOf : List (Version V) → Newest
  | [] => fun _ => none
  | e :: rest => fun t => newer (positionAt e t) (newestOf rest t)

theorem newestOf_append (p q : List (Version V)) :
    newestOf (p ++ q) = join (newestOf p) (newestOf q) := by
  induction p with
  | nil => funext t; simp [newestOf, join, newer]
  | cons e rest ih =>
    funext t
    simp only [List.cons_append, newestOf, ih, join, newer_assoc]

/-- The section fold: versions into the newest defining position. -/
def sections : Logkeeper.Fold.Fold (Version V) Newest where
  unit := fun _ => none
  op := join
  run := newestOf
  run_nil := rfl
  run_append := newestOf_append

theorem sections_commutes : (sections (V := V)).Commutes := by
  intro p q
  funext t
  exact newer_comm _ _

/-- read(hot ∪ cold) = read(hot) ⊕ read(cold), for every partition. -/
theorem read_split {versions hot cold : List (Version V)} (split : versions.Perm (hot ++ cold)) :
    newestOf versions = join (newestOf hot) (newestOf cold) :=
  (sections (V := V)).read_split sections_commutes split

/-- Offload: moving versions from hot to cold keeps every read. -/
theorem offload_read (hot moved cold : List (Version V)) :
    join (newestOf hot) (newestOf (moved ++ cold)) = join (newestOf (hot ++ moved)) (newestOf cold) :=
  (sections (V := V)).offload_preserves hot moved cold

theorem newestOf_below (n : Nat) (t : Int) :
    ∀ (l : List (Version V)), (∀ b ∈ l, b.at_ < n) → ∀ y, newestOf l t = some y → y < n
  | [], _, y, h => by simp [newestOf] at h
  | e :: rest, below, y, h => by
    have he := below e (List.mem_cons_self ..)
    have hr := newestOf_below n t rest (fun b m => below b (List.mem_cons_of_mem _ m))
    simp only [newestOf, positionAt] at h
    by_cases d : e.defines t
    · cases hrest : newestOf rest t with
      | none => simp [d, hrest, newer] at h; omega
      | some z => simp [d, hrest, newer] at h; have := hr z hrest; omega
    · simp only [d, ite_false, Bool.false_eq_true, newer] at h
      exact hr y h

/-- On a newest-first history, the shown version is at the newest defining
position: the row-history fold and the section fold agree. -/
theorem show_newest (t : Int) :
    ∀ (h : List (Version V)), h.Pairwise (fun a b => b.at_ < a.at_) →
      (show_ h t).map Version.at_ = newestOf h t
  | [], _ => rfl
  | e :: rest, sorted => by
    have older : ∀ b ∈ rest, b.at_ < e.at_ := fun b m => (List.pairwise_cons.mp sorted).1 b m
    have ih := show_newest t rest (List.pairwise_cons.mp sorted).2
    simp only [show_, newestOf, positionAt]
    by_cases d : e.defines t
    · simp only [d, ite_true, Option.map_some]
      cases hrest : newestOf rest t with
      | none => rfl
      | some z =>
        have := newestOf_below e.at_ t rest older z hrest
        simp [newer]; omega
    · simp [d, ih, newer]

namespace Controls

/-- A live version at position 1 and a later erase at position 2. -/
def live : Version Unit := ⟨0, 10, false, 1, ()⟩
def erase : Version Unit := ⟨0, 0, true, 2, ()⟩

/-- An offloaded run that dropped its erase, read over an older live version
in another run, resurrects it. -/
theorem dropped_tombstone_resurrects :
    join (newestOf [erase]) (newestOf [live]) 0 = some 2 ∧
      join (newestOf ([] : List (Version Unit))) (newestOf [live]) 0 = some 1 := by
  decide

/-- The shown version's position is not a morphism from the row-history fold
(`VisibleWindow.history`) to the section fold: `show_newest` needs the history
newest first. Two versions defining instant 0, oldest first, show the older
one while the section fold reads the newer. -/
theorem show_newest_needs_the_order :
    (show_ [(⟨0, 10, false, 1, ()⟩ : Version Unit), ⟨0, 10, false, 2, ()⟩] 0).map Version.at_ = some 1 ∧
      newestOf [(⟨0, 10, false, 1, ()⟩ : Version Unit), ⟨0, 10, false, 2, ()⟩] 0 = some 2 := by
  decide

end Controls

end RTDB.Read.Sections

namespace RTDB.Read.Sections.Posting

/- The signed occurrence itself is retained, including duplicates and payload.
   Missing temporal decoding has empty extent and cannot supply temporal weight.
   The extra predicate includes clipping, system history, labels and erasures. -/
structure Bounds where
  first : Nat
  lo : Int
  hi : Int
  expiry : Int

def join (a b : Bounds) : Bounds :=
  ⟨min a.first b.first, min a.lo b.lo, max a.hi b.hi, max a.expiry b.expiry⟩

structure Query where
  cut : Nat
  window : Option (Int × Int × Int)

def possible (q : Query) (b : Bounds) : Prop :=
  b.first ≤ q.cut ∧ match q.window with
  | none => True
  | some (l, h, clock) => clock < b.expiry ∧ max l b.lo < min h b.hi

theorem widen (q : Query) (a b : Bounds)
    (h : possible q a ∨ possible q b) : possible q (join a b) := by
  rcases q with ⟨cut, window⟩
  cases window with
  | none => simp only [possible, join] at * <;> omega
  | some triple =>
    rcases triple with ⟨l, u, clock⟩
    simp only [possible, join] at * <;> omega

variable {α : Type}

theorem covers (q : Query) (bounds : α → Bounds) (seed : Bounds)
    (xs : List α) (x : α) (member : x ∈ xs) (hit : possible q (bounds x)) :
    possible q (xs.foldr (fun y acc => join (bounds y) acc) seed) := by
  induction xs with
  | nil => simp at member
  | cons y ys ih =>
    simp only [List.foldr_cons]
    apply widen
    rcases List.mem_cons.mp member with rfl | tail
    · exact Or.inl hit
    · exact Or.inr (ih tail)

/-- Every downstream operation sees the same admitted sequence in its original order.
The seed is arbitrary, so an overestimate from outside a clipped view is safe. -/
theorem skip_block (q : Query) (bounds : α → Bounds) (seed : Bounds)
    (xs : List α) (keep : α → Bool)
    (necessary : ∀ x ∈ xs, keep x = true → possible q (bounds x))
    (miss : ¬ possible q (xs.foldr (fun y acc => join (bounds y) acc) seed)) :
    xs.filter keep = [] := by
  apply List.filter_eq_nil_iff.mpr
  intro x member kept
  exact miss (covers q bounds seed xs x member (necessary x member kept))

/-- The expiry and intersecting slice can come from different postings. -/
theorem mixed_extrema :
    let q : Query := ⟨2, some (4, 5, 7)⟩
    let a : Bounds := ⟨1, 0, 4, 9⟩
    let b : Bounds := ⟨2, 4, 5, 7⟩
    possible q (join a b) ∧ ¬ possible q a ∧ ¬ possible q b := by
  simp only [possible, join] <;> omega

/-- After successful ordered inspection, each list is one place's surviving
candidate stream. Deleting zero-length streams preserves even batch boundaries. -/
theorem flat_places (places : List (List α)) :
    (places.filter (fun xs => xs.length != 0)).flatMap id = places.flatMap id := by
  induction places with
  | nil => rfl
  | cons xs rest ih =>
    cases xs with
    | nil => simpa using ih
    | cons x tail => simpa using congrArg (fun ys => (x :: tail) ++ ys) ih

/-- On equal score, id and place, an earlier logical start precludes any
origin tie-break. At equality the version still matters for captured pages. -/
theorem text_start (start cursor : Int) (originLater : Prop) :
    (cursor < start ∨ (cursor = start ∧ originLater)) → cursor ≤ start := by
  omega

theorem unresolved_origin :
    (5 < (5 : Int) ∨ (5 = (5 : Int) ∧ 7 < (8 : Nat))) ∧ ¬ (5 < (5 : Int)) := by
  decide

/-- Each inclusive intersection emitted by the sweep keeps exactly shared leaves.
When the first interval ends first, no later disjoint second interval can meet it. -/
theorem ring_intersection (a b c d x : Nat) :
    (max a c ≤ x ∧ x ≤ min b d) ↔ (a ≤ x ∧ x ≤ b) ∧ (c ≤ x ∧ x ≤ d) := by
  omega

theorem retire_ring (last otherLast nextFirst x : Nat)
    (ends : last ≤ otherLast) (disjoint : otherLast < nextFirst) (inside : x ≤ last) :
    x < nextFirst := by
  omega

/-- A previous range reaching this range's end covers the entire remaining suffix.
It may still cover a later range, so only the new range advances. -/
theorem covered_suffix (first last priorFirst priorLast x : Nat)
    (covers : last ≤ priorLast) (lower : max first priorFirst ≤ x) (upper : x ≤ last) :
    priorFirst ≤ x ∧ x ≤ priorLast := by
  omega

/-- Each pair is a stored and query component after width admission.
The left accumulator holds dot and stored squared length, the right holds query
squared length. No associativity, exact arithmetic or reassociation is needed. -/
theorem split_cosine {β γ : Type} (row : β → α × α → β) (probe : γ → α → γ)
    (xs : List (α × α)) (r : β) (q : γ) :
    xs.foldl (fun (acc : β × γ) x => (row acc.1 x, probe acc.2 x.2)) (r, q) =
      (xs.foldl row r, (xs.map Prod.snd).foldl probe q) := by
  induction xs generalizing r q with
  | nil => rfl
  | cons x xs ih => exact ih (row r x) (probe q x.2)

end RTDB.Read.Sections.Posting
