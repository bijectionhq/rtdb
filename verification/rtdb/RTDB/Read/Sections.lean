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
