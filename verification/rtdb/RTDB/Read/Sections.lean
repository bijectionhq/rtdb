import RTDB.Algebra.Fold
import RTDB.Read.CutView
import RTDB.Repr.Catalog.Readmit
import RTDB.Read.SectionStatus
import RTDB.Read.VisibleWindow
import RTDB.Read.Visibility
import RTDB.Repr.Heap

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

theorem join_combines : RTDB.Algebra.Combines (fun _ => none : Newest) join where
  left a := by
    funext t
    cases h : a t <;> simp [join, newer, h]
  right a := by
    funext t
    cases h : a t <;> simp [join, newer, h]
  assoc a b c := by
    funext t
    exact newer_assoc (a t) (b t) (c t)

theorem newestOf_append (p q : List (Version V)) :
    newestOf (p ++ q) = join (newestOf p) (newestOf q) :=
  RTDB.Algebra.parts_join (of := fun e : Version V => positionAt e) join_combines ⟨rfl, fun _ _ => rfl⟩ p q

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
  system : Int

def join (a b : Bounds) : Bounds :=
  ⟨min a.first b.first, min a.lo b.lo, max a.hi b.hi, max a.expiry b.expiry, min a.system b.system⟩

structure Query where
  cut : Nat
  window : Option (Int × Int × Int)
  systemWindow : Option (Int × Int)

def possible (q : Query) (b : Bounds) : Prop :=
  b.first ≤ q.cut ∧ (∀ span, q.systemWindow = some span → b.system < span.2) ∧ match q.window with
  | none => True
  | some (l, h, clock) => clock < b.expiry ∧ max l b.lo < min h b.hi

theorem widen (q : Query) (a b : Bounds)
    (h : possible q a ∨ possible q b) : possible q (join a b) := by
  rcases q with ⟨cut, window, stop⟩
  cases window with
  | none => cases stop <;> simp [possible, join] at * <;> omega
  | some triple =>
    rcases triple with ⟨l, u, clock⟩
    cases stop <;> simp [possible, join] at * <;> omega

/-- At the first requested instant both the version and the signed edit
must already exist. A later retraction cannot cancel an earlier assertion. -/
theorem system_extremum (born edit lo hi : Int)
    (sample : max born lo < hi) (visible : edit ≤ max born lo) :
    max born edit < hi := by omega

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

/-- The same commit and valid bounds feed entry selection and the block.
Missing temporal decoding is represented by an empty extent.
The mask includes key clipping, erasure and label admission. -/
def signedAt (q : Query) (b : Bounds) (born edit : Int) (mask : Bool) : Bool :=
  ((mask && decide (b.first ≤ q.cut)) &&
    (match q.window with
    | none => true
    | some (l, h, clock) => decide (clock < b.expiry ∧ max l b.lo < min h b.hi))) &&
    (match q.systemWindow with
    | none => true
    | some (l, h) => decide (max born l < h ∧ edit ≤ max born l))

theorem signed_possible (q : Query) (b : Bounds) (born edit : Int) (mask : Bool)
    (hit : signedAt q b born edit mask = true) :
    possible q { b with system := max born edit } := by
  rcases q with ⟨cut, window, system⟩
  have sys : ∀ span, system = some span → max born edit < span.2 := by
    rintro ⟨l, h⟩ eq
    subst system
    simp only [signedAt, Bool.and_eq_true, decide_eq_true_eq] at hit
    exact system_extremum born edit l h hit.2.1 hit.2.2
  refine ⟨?_, sys, ?_⟩
  · simp only [signedAt, Bool.and_eq_true, decide_eq_true_eq] at hit
    exact hit.1.1.2
  · cases window with
    | none => exact True.intro
    | some triple =>
      rcases triple with ⟨l, h, clock⟩
      simp only [signedAt, Bool.and_eq_true, decide_eq_true_eq] at hit
      exact hit.1.2

/-- Every downstream operation sees the same admitted sequence in its original order.
The seed is arbitrary, so an overestimate from outside a clipped view is safe. -/
theorem skip_block (q : Query) (bounds : α → Bounds) (seed : Bounds)
    (xs : List α) (born edit : α → Int) (mask : α → Bool)
    (miss : ¬ possible q (xs.foldr (fun x acc =>
      join { (bounds x) with system := max (born x) (edit x) } acc) seed)) :
    xs.filter (fun x => signedAt q (bounds x) (born x) (edit x) (mask x)) = [] := by
  apply List.filter_eq_nil_iff.mpr
  intro x member kept
  exact miss (covers q (fun y => { (bounds y) with system := max (born y) (edit y) })
    seed xs x member (signed_possible q (bounds x) (born x) (edit x) (mask x) kept))

/-- A miss at a wider valid window transfers to any mask on the same
immutable occurrences, at an earlier retained cut and a no-earlier clock.
This transports only exclusion, never a positive answer or section coverage. -/
theorem reuse_miss (bounds : α → Bounds) (seed : Bounds) (xs : List α)
    (born edit : α → Int) (mask : α → Bool)
    {cut cut' : Nat} {lo hi clock lo' hi' clock' : Int}
    (earlier : cut' ≤ cut) (left : lo ≤ lo') (right : hi' ≤ hi) (later : clock ≤ clock')
    (miss : ¬ possible ⟨cut, some (lo, hi, clock), none⟩ (xs.foldr (fun x acc =>
      join { (bounds x) with system := max (born x) (edit x) } acc) seed)) :
    xs.filter (fun x => signedAt ⟨cut', some (lo', hi', clock'), none⟩
      (bounds x) (born x) (edit x) (mask x)) = [] := by
  apply skip_block ⟨cut', some (lo', hi', clock'), none⟩ bounds seed xs born edit mask
  intro hit
  apply miss
  simp [possible] at hit ⊢
  omega

/-- At the same commit the adjacent window needs the posting, and its
erasure changes that answer even though neither time coordinate moves. -/
theorem window_separator :
    let b : Bounds := ⟨1, 10, 20, 30, 0⟩
    let adjacent : Query := ⟨1, some (10, 11, 12), none⟩
    ¬ possible ⟨1, some (0, 10, 12), none⟩ b ∧
      signedAt adjacent b 0 0 true = true ∧ signedAt adjacent b 0 0 false = false := by
  simp [possible, signedAt] <;> omega

/-- The immutable block is built before clipping, version admission and erase.
The seed is the largest representable commit on the native path. -/
def commitBounds (atPos : α → Nat) (seed : Nat) (xs : List α) : Nat × Nat :=
  xs.foldr (fun x b => (min (atPos x) b.1, max (atPos x) b.2)) (seed, 0)

theorem commit_enclosed (atPos : α → Nat) (seed : Nat) (xs : List α)
    (x : α) (mem : x ∈ xs) :
    (commitBounds atPos seed xs).1 ≤ atPos x ∧ atPos x ≤ (commitBounds atPos seed xs).2 := by
  induction xs with
  | nil => simp at mem
  | cons y ys ih =>
    change min (atPos y) (commitBounds atPos seed ys).1 ≤ atPos x ∧
      atPos x ≤ max (atPos y) (commitBounds atPos seed ys).2
    rcases List.mem_cons.mp mem with rfl | rest
    · exact ⟨Nat.min_le_left _ _, Nat.le_max_left _ _⟩
    · exact ⟨Nat.le_trans (Nat.min_le_right _ _) (ih rest).1, Nat.le_trans (ih rest).2 (Nat.le_max_right _ _)⟩

def writesIn (atPos : α → Nat) (lo hi : Nat) (admit : α → Bool) (x : α) : Bool :=
  decide (lo < atPos x ∧ atPos x ≤ hi) && admit x

def writeBlocks (atPos : α → Nat) (seed lo hi : Nat) (blocks : List (List α)) :=
  blocks.flatMap fun xs =>
    let b := commitBounds atPos seed xs
    if b.1 ≤ hi ∧ lo < b.2 then xs else []

/-- Independent of sign, version, clipping and deletion. Reapplying at another
cut reselects from the original blocks. The equality preserves duplicates,
order and all future work determined by the admitted writes. -/
theorem pruned_writes (atPos : α → Nat) (seed lo hi : Nat) (admit : α → Bool)
    (blocks : List (List α)) :
    (writeBlocks atPos seed lo hi blocks).filter (writesIn atPos lo hi admit) =
      blocks.flatten.filter (writesIn atPos lo hi admit) := by
  induction blocks with
  | nil => rfl
  | cons xs rest ih =>
    simp only [writeBlocks, List.flatMap_cons, List.flatten_cons, List.filter_append] at ih ⊢
    rw [ih]
    split
    · rfl
    · rename_i miss
      have empty : xs.filter (writesIn atPos lo hi admit) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro x mem kept
        have h := commit_enclosed atPos seed xs x mem
        simp only [writesIn, Bool.and_eq_true, decide_eq_true_eq] at kept
        exact miss ⟨Nat.le_trans h.1 kept.1.2, Nat.lt_of_lt_of_le kept.1.1 h.2⟩
      rw [empty]
      rfl

theorem deletion_needs_new_interval :
    let blocks : List (List (Nat × Nat)) := [[(2, 7)], [(4, 7)], [(4, 8)], [(5, 8)]]
    writeBlocks Prod.fst 9 2 4 blocks = [(4, 7), (4, 8)] ∧
    writeBlocks Prod.fst 9 4 5 blocks = [(5, 8)] ∧
    writeBlocks Prod.fst 9 4 5 [writeBlocks Prod.fst 9 2 4 blocks] = [] := by
  decide

/-- The expiry and intersecting slice can come from different postings. -/
theorem mixed_extrema :
    let q : Query := ⟨2, some (4, 5, 7), none⟩
    let a : Bounds := ⟨1, 0, 4, 9, 0⟩
    let b : Bounds := ⟨2, 4, 5, 7, 0⟩
    possible q (join a b) ∧ ¬ possible q a ∧ ¬ possible q b := by
  simp [possible, join] <;> omega

/-- The nonempty run selected by the two partition points.
Only its first and last endpoints matter outside the replacement.
The middle may contain holes. -/
theorem surviving_edges (t lo hi left right : Int) (run : List (Int × Int))
    (first : ∃ stop, (left, stop) ∈ run ∧ lo < stop)
    (last : ∃ start, (start, right) ∈ run ∧ start < hi)
    (bounds : ∀ s ∈ run, left ≤ s.1 ∧ s.2 ≤ right) :
    ((∃ s ∈ run, s.1 ≤ t ∧ t < s.2) ∧ ¬ (lo ≤ t ∧ t < hi)) ↔
      (left ≤ t ∧ t < lo) ∨ (hi ≤ t ∧ t < right) := by
  constructor
  · rintro ⟨⟨s, mem, begins, ends⟩, outside⟩
    have := bounds s mem
    omega
  · rintro (before | after)
    · obtain ⟨stop, mem, h⟩ := first
      exact ⟨⟨(left, stop), mem, before.1, Int.lt_trans before.2 h⟩, by omega⟩
    · obtain ⟨start, mem, h⟩ := last
      have lower : start ≤ t := by omega
      exact ⟨⟨(start, right), mem, lower, after.2⟩, by omega⟩

/-- Weight at a fixed pin for one source version. The same visibility,
erasure and expiry decision applies to both signs, even when a hidden
replacement caused the retraction. -/
def weight (w : α → Int) : List α → Int
  | [] => 0
  | x :: xs => w x + weight w xs

theorem weight_append (w : α → Int) (xs ys : List α) :
    weight w (xs ++ ys) = weight w xs + weight w ys := by
  induction xs with
  | nil => simp [weight]
  | cons x xs ih => simp only [List.cons_append, weight, ih]; omega

/-- The retained splice and the posted minus/plus pair agree for every
exact posting key, including a key absent from the replacement image.
Use indicator weights for membership or clipped widths for a window. -/
theorem signed_splice (w : α → Int) (before touched after edges : List α) :
    weight w (before ++ touched ++ after) - weight w touched + weight w edges =
      weight w (before ++ edges ++ after) := by
  simp only [weight_append]
  omega

/-- One repair slot, projected to the history occurrences of its piece.
The key includes the valid start. Other events still update the timeline.
A spent slot rejects another occurrence and a pending slot rejects EOF. -/
def consumePiece : Option Nat → List Nat → Bool
  | none, [] => true
  | some expected, actual :: rest => (expected == actual) && consumePiece none rest
  | _, _ => false

theorem piece_exactly_once (expected : Nat) (matchesAtKey : List Nat) :
    consumePiece (some expected) matchesAtKey = true ↔ matchesAtKey = [expected] := by
  cases matchesAtKey with
  | nil => simp [consumePiece]
  | cons actual rest =>
    cases rest <;> simp [consumePiece]
    exact eq_comm

/-- At every pin the two repairs partition the same ordered replay.
The signed weight of an event may depend on its entire preceding history.
A zero or negative weight is allowed. -/
theorem repair_partition (owns : α → Bool) (w : α → Int) (events : List α) :
    weight w (events.filter owns) + weight w (events.filter (fun x => !owns x)) =
      weight w events := by
  induction events with
  | nil => simp [weight]
  | cons e es ih =>
    cases h : owns e <;> simp [h, weight] <;> omega

/-- For sibling pieces with identical precedence, opposite file visits
must hand the same first split to the same owner. The step may observe
both the before-image and the exact signed keys written so far. -/
theorem sibling_order {β : Type} (step : β → α → β) (state : β)
    (start : α → Int) (a b : α) (distinct : start a ≠ start b) :
    (if start a < start b then [a, b] else [b, a]).foldl step state =
      (if start b < start a then [b, a] else [a, b]).foldl step state := by
  by_cases earlier : start a < start b
  · have later : ¬ start b < start a := by omega
    simp [earlier, later]
  · have later : start b < start a := by omega
    simp [earlier, later]

/-- For one (place, id, version) at its canonical posting, count the
surviving pieces in the requested window. An edit masks the entire key.
The same admission applies to the old assertion and its retraction. -/
theorem piece_weight (eligible : α → Bool) (pieces : List α) :
    weight (fun x => if eligible x then 1 else 0) pieces =
      Int.ofNat (pieces.filter eligible).length := by
  induction pieces with
  | nil => rfl
  | cons x xs ih =>
    cases h : eligible x <;> simp [weight, h, ih] <;> omega

/-- Each event advances the entire timeline even when another output owns
its signs. Fix one projection coordinate and one cut. The coordinate may
include the valid slice, term, routing path or spatial cover cell.
The weight may also select a source version and exclude a staged key. -/
def outputSigns {ε : Type} (advance : List α → ε → List α) (owns : ε → Bool)
    (w : α → Int) : List α → List ε → List (Bool × Int)
  | _, [] => []
  | held, e :: es =>
    let next := advance held e
    (owns e, weight w next - weight w held) :: outputSigns advance owns w next es

/-- Subtracting the previous contribution requires only the touched
pieces. This also covers a new assertion with an empty touched run. -/
theorem output_delta (w : α → Int) (before touched after edges : List α) :
    weight w (before ++ edges ++ after) - weight w (before ++ touched ++ after) =
      weight w edges - weight w touched := by
  have := signed_splice w before touched after edges
  omega

/-- Unfolding one replay step exposes the exact writing event and its
two signed runs. Even an unowned step supplies the next before-image. -/
theorem output_splice {ε : Type} (advance : List α → ε → List α) (owns : ε → Bool)
    (w : α → Int) (before touched after edges : List α) (e : ε) (rest : List ε)
    (splice : advance (before ++ touched ++ after) e = before ++ edges ++ after) :
    outputSigns advance owns w (before ++ touched ++ after) (e :: rest) =
      (owns e, weight w edges - weight w touched) ::
        outputSigns advance owns w (before ++ edges ++ after) rest := by
  simp only [outputSigns, splice, output_delta]

theorem output_net {ε : Type} (advance : List α → ε → List α) (owns : ε → Bool)
    (w : α → Int) (held : List α) (events : List ε) :
    weight Prod.snd (outputSigns advance owns w held events) =
      weight w (events.foldl advance held) - weight w held := by
  induction events generalizing held with
  | nil => simp [outputSigns, weight]
  | cons e es ih =>
    simp only [outputSigns, weight, List.foldl_cons, ih]
    omega

/-- Emission follows output ownership of the writing event, independently
of ownership of the version it ends. Netting the physical runs gives
exactly the eligible multiplicity, even when both scans return empty. -/
theorem output_candidates {ε : Type} (advance : List α → ε → List α)
    (owns : ε → Bool) (eligible : α → Bool) (events : List ε) :
    let signs := outputSigns advance owns (fun x => if eligible x then 1 else 0) [] events
    weight Prod.snd (signs.filter Prod.fst) +
      weight Prod.snd (signs.filter (fun x => !x.1)) =
      Int.ofNat (((events.foldl advance []).filter eligible).length) := by
  dsimp only
  rw [repair_partition, output_net, piece_weight] <;> simp [weight]

/-- One IID at one valid instant, after clipping to the system prefix.
A delete has no image. An erase clears even an instant outside its span.
The stamp identifies the source version, never the retracting event. -/
abbrev NativeEdit (D : Type) := RTDB.Read.VisibleWindow.Version (Option D)

def assertedAt (edit : NativeEdit α) : List (Nat × α) :=
  if edit.erases then [] else edit.value.toList.map (fun d => (edit.at_, d))

def editAt (t : Int) (held : List (Nat × α)) (edit : NativeEdit α) :=
  if edit.defines t then assertedAt edit else held

theorem replay_at (t : Int) (newest : List (NativeEdit α)) :
    newest.reverse.foldl (editAt t) [] =
      (RTDB.Read.VisibleWindow.show_ newest t).toList.flatMap assertedAt := by
  induction newest with
  | nil => rfl
  | cons e es ih =>
    cases h : e.defines t <;>
      simp [List.reverse_cons, List.foldl_append, editAt, RTDB.Read.VisibleWindow.show_, h, ih]

/-- Net one posting key in both output partitions. The same source mask
applies to a later minus as to the initial plus. -/
def nativeHit (t : Int) (owns : NativeEdit α → Bool) (mask : List Nat)
    (source : Nat) (posts : α → Bool) (newest : List (NativeEdit α)) : Bool :=
  let keep := fun x : Nat × α => x.1 == source && !mask.contains x.1 && posts x.2
  let signs := outputSigns (editAt t) owns (fun x => if keep x then 1 else 0) [] newest.reverse
  decide (0 < weight Prod.snd (signs.filter Prod.fst) +
    weight Prod.snd (signs.filter (fun x => !x.1)))

theorem native_hit_exact (t : Int) (owns : NativeEdit α → Bool) (mask : List Nat)
    (source : Nat) (posts : α → Bool) (newest : List (NativeEdit α)) :
    nativeHit t owns mask source posts newest =
      ((RTDB.Read.VisibleWindow.show_ newest t).toList.flatMap assertedAt).any
        (fun x => x.1 == source && !mask.contains x.1 && posts x.2) := by
  let keep := fun x : Nat × α => x.1 == source && !mask.contains x.1 && posts x.2
  have count := output_candidates (editAt t) owns keep newest.reverse
  dsimp only [keep] at count
  dsimp only [nativeHit]
  simp only [count, replay_at]
  generalize (RTDB.Read.VisibleWindow.show_ newest t).toList.flatMap assertedAt = rows
  change decide (0 < Int.ofNat (rows.filter keep).length) = rows.any keep
  induction rows with
  | nil => rfl
  | cons x xs ih =>
    cases h : keep x with
    | false =>
      rw [List.filter_cons, List.any_cons, h]
      exact ih
    | true => simp [h]

/-- The two repair partitions recover every numeric payload of a
visible source. The projection can select either length or frequency. -/
def textMeasure (t : Int) (owns : NativeEdit (List Nat) → Bool) (mask : List Nat)
    (source : Nat) (newest : List (NativeEdit (List Nat))) (measure : List Nat → Nat) :=
  let w := fun x : Nat × List Nat =>
    if x.1 == source && !mask.contains x.1 then Int.ofNat (measure x.2) else 0
  let signs := outputSigns (editAt t) owns w [] newest.reverse
  (weight Prod.snd (signs.filter Prod.fst) +
    weight Prod.snd (signs.filter (fun x => !x.1))).toNat

theorem text_score_inputs (t : Int) (owns : NativeEdit (List Nat) → Bool)
    (mask terms : List Nat) (newest : List (NativeEdit (List Nat)))
    (e : NativeEdit (List Nat)) (tokens : List Nat)
    (winner : RTDB.Read.VisibleWindow.show_ newest t = some e)
    (put : e.value = some tokens) (ordinary : e.erases = false) (visible : e.at_ ∉ mask)
    (encode : Nat → Nat) (score : Nat → List Nat → α) :
    let read := textMeasure t owns mask e.at_ newest
    score (encode (read List.length)) (terms.map fun term => read (List.count term)) =
      score (encode tokens.length) (terms.map fun term => tokens.count term) := by
  have payload (measure : List Nat → Nat) :
      textMeasure t owns mask e.at_ newest measure = measure tokens := by
    unfold textMeasure
    dsimp only
    rw [repair_partition, output_net, replay_at, winner]
    simp [assertedAt, ordinary, put, weight, visible]
  simp only [payload]

/-- None requests document fallback. A phrase needs its multiplicity
in one source. Conjuncts can reuse positions, so seek each phrase independently. -/
def textHit (t : Int) (owns : NativeEdit (List Nat) → Bool) (mask : List Nat)
    (source : Nat) (required : Option (List Nat)) (newest : List (NativeEdit (List Nat))) : Bool :=
  match required with
  | none => nativeHit t owns mask source (fun _ => true) newest
  | some terms => !terms.isEmpty && terms.all fun term =>
      nativeHit t owns mask source (fun tokens => decide (terms.count term ≤ tokens.count term)) newest

theorem text_hit_exact (t : Int) (owns : NativeEdit (List Nat) → Bool) (mask : List Nat)
    (source : Nat) (required : Option (List Nat)) (newest : List (NativeEdit (List Nat)))
    (e : NativeEdit (List Nat)) (tokens : List Nat)
    (winner : RTDB.Read.VisibleWindow.show_ newest t = some e)
    (put : e.value = some tokens) (ordinary : e.erases = false) :
    textHit t owns mask source required newest = true ↔
      e.at_ = source ∧ e.at_ ∉ mask ∧
        (match required with
         | none => True
         | some terms => terms ≠ [] ∧ ∀ term ∈ terms, terms.count term ≤ tokens.count term) := by
  cases required with
  | none => simp [textHit, native_hit_exact, winner, assertedAt, ordinary, put]
  | some terms =>
    cases terms with
    | nil => simp [textHit]
    | cons term terms =>
      simp [textHit, native_hit_exact, winner, assertedAt, ordinary, put, List.all_eq_true]
      <;> grind

/-- The order-sensitive phrase residual implies every sought term.
The converse fails even when both terms came from one version. -/
theorem phrase_nominated (t : Int) (owns : NativeEdit (List Nat) → Bool) (mask : List Nat)
    (newest : List (NativeEdit (List Nat))) (e : NativeEdit (List Nat))
    (before phrase after : List Nat) (nonempty : phrase ≠ [])
    (winner : RTDB.Read.VisibleWindow.show_ newest t = some e)
    (put : e.value = some (before ++ phrase ++ after)) (ordinary : e.erases = false)
    (visible : e.at_ ∉ mask) :
    textHit t owns mask e.at_ (some phrase) newest = true := by
  apply (text_hit_exact _ _ _ _ _ _ _ _ winner put ordinary).mpr
  refine ⟨rfl, visible, nonempty, ?_⟩
  intro term _
  simp only [List.count_append]
  omega

/-- Candidates are computed from the histories, without a list of matching
versions supplied by the point reader. Duplicate nominations do not duplicate
an IID. The reference tests the consecutive phrase on the winning image. -/
def phraseCandidates (t : Int) (owns : NativeEdit (List Nat) → Bool) (mask : Nat → List Nat)
    (history : Nat → List (NativeEdit (List Nat))) (phrase domain : List Nat) :=
  (domain.filter fun iid => (history iid).any fun e =>
    textHit t owns (mask iid) e.at_ (some phrase) (history iid)).eraseDups

def phraseMatch (t : Int) (mask : List Nat) (newest : List (NativeEdit (List Nat)))
    (phrase : List Nat) : Prop :=
  ∃ (e : NativeEdit (List Nat)) (before after : List Nat), RTDB.Read.VisibleWindow.show_ newest t = some e ∧
    e.value = some (before ++ phrase ++ after) ∧ e.erases = false ∧ e.at_ ∉ mask ∧ phrase ≠ []

theorem phrase_domain (t : Int) (owns : NativeEdit (List Nat) → Bool) (mask : Nat → List Nat)
    (history : Nat → List (NativeEdit (List Nat))) (phrase domain : List Nat) (iid : Nat) :
    (iid ∈ phraseCandidates t owns mask history phrase domain ∧
      phraseMatch t (mask iid) (history iid) phrase) ↔
    (iid ∈ domain ∧ phraseMatch t (mask iid) (history iid) phrase) := by
  simp only [phraseCandidates, List.mem_eraseDups, List.mem_filter, List.any_eq_true]
  constructor
  · exact fun h => ⟨h.1.1, h.2⟩
  rintro ⟨present, matched⟩
  refine ⟨⟨present, ?_⟩, matched⟩
  obtain ⟨e, before, after, winner, put, ordinary, visible, nonempty⟩ := matched
  have member : e ∈ history iid := by
    generalize history iid = edits at winner ⊢
    induction edits with
    | nil => simp [RTDB.Read.VisibleWindow.show_] at winner
    | cons x xs ih =>
      cases h : x.defines t with
      | false =>
        exact List.mem_cons_of_mem _ (ih (by simpa [RTDB.Read.VisibleWindow.show_, h] using winner))
      | true =>
        have same : x = e := by simpa [RTDB.Read.VisibleWindow.show_, h] using winner
        simp [same]
  exact ⟨e, member, phrase_nominated t owns _ _ e before phrase after nonempty winner put ordinary visible⟩

/-- A flat vector row posts either its numeric cell or an exception.
A spatial image posts a residual or covered keys. Only the latter needs
a geometric implication. The same source mask precedes each decision. -/
theorem native_residual (t : Int) (owns : NativeEdit α → Bool) (mask : List Nat)
    (newest : List (NativeEdit α)) (posts residual : α → Bool)
    (conservative : ∀ d, residual d = true → posts d = true) :
    let rows := (RTDB.Read.VisibleWindow.show_ newest t).toList.flatMap assertedAt
    let exact := fun x : Nat × α => !mask.contains x.1 && residual x.2
    (rows.filter (fun x => nativeHit t owns mask x.1 posts newest)).filter exact =
      rows.filter exact := by
  dsimp only
  rw [List.filter_filter]
  apply List.filter_congr
  intro x member
  cases h : (!mask.contains x.1 && residual x.2) with
  | false => simp
  | true =>
    have hit : nativeHit t owns mask x.1 posts newest = true := by
      rw [native_hit_exact]
      rw [Bool.and_eq_true] at h
      obtain ⟨visible, matchesRow⟩ := h
      refine List.any_eq_true.mpr ⟨x, member, ?_⟩
      change (x.1 == x.1 && !mask.contains x.1 && posts x.2) = true
      rw [visible, conservative _ matchesRow]
      simp
    simp [hit]

/-- For a non-null spatial image, none means the residual prefix.
Only a successfully derived cover needs the geometry implication. -/
theorem spatial_refinement (t : Int) (owns : NativeEdit α → Bool) (mask : List Nat)
    (newest : List (NativeEdit α)) (cover : α → Option (List Nat)) (sought : Nat → Bool)
    (matchesArea : α → Bool)
    (geometry : ∀ d keys, cover d = some keys → matchesArea d = true →
      ∃ key ∈ keys, sought key = true) :
    let rows := (RTDB.Read.VisibleWindow.show_ newest t).toList.flatMap assertedAt
    let posts := fun d => ((cover d).map (fun keys => keys.any sought)).getD true
    let exact := fun x : Nat × α => !mask.contains x.1 && matchesArea x.2
    (rows.filter (fun x => nativeHit t owns mask x.1 posts newest)).filter exact =
      rows.filter exact := by
  let posts := fun d => ((cover d).map (fun keys => keys.any sought)).getD true
  have candidate : ∀ d, matchesArea d = true → posts d = true := by
    intro d matched
    unfold posts
    cases h : cover d with
    | none => rfl
    | some keys => exact List.any_eq_true.mpr (geometry d keys h matched)
  exact native_residual t owns mask newest posts matchesArea candidate

/-- The flat probe visits numeric cells and both exception ranges.
A calibrated partial probe cannot use this exhaustive split. -/
theorem flat_vector_refinement (t : Int) (owns : NativeEdit α → Bool) (mask : List Nat)
    (newest : List (NativeEdit α)) (numeric isNull residual : α → Bool) :
    let rows := (RTDB.Read.VisibleWindow.show_ newest t).toList.flatMap assertedAt
    let posts := fun d => numeric d || (!numeric d && isNull d) || (!numeric d && !isNull d)
    let exact := fun x : Nat × α => !mask.contains x.1 && residual x.2
    (rows.filter (fun x => nativeHit t owns mask x.1 posts newest)).filter exact =
      rows.filter exact := by
  refine native_residual t owns mask newest
    (fun d => numeric d || (!numeric d && isNull d) || (!numeric d && !isNull d)) residual ?_
  intro d _
  change (numeric d || (!numeric d && isNull d) || (!numeric d && !isNull d)) = true
  cases numeric d <;> cases isNull d <;> rfl

theorem repeated_phrase_controls :
    let a : NativeEdit (List Nat) := ⟨0, 30, false, 1, some [1, 1, 2]⟩
    let b : NativeEdit (List Nat) := ⟨10, 20, false, 2, some [2, 1, 1]⟩
    let del : NativeEdit (List Nat) := ⟨10, 20, false, 3, none⟩
    let fresh : NativeEdit (List Nat) := ⟨10, 20, false, 4, some [1, 2]⟩
    let hit := fun source => textHit 15 (fun e => e.at_ == 1) [1] source (some [1, 1, 2])
    hit 2 [b, a] = true ∧ hit 2 [del, b, a] = false ∧
    hit 4 [fresh, del, b, a] = false ∧
    textHit 15 (fun _ => true) [1] 4 (some [1, 2]) [fresh, del, b, a] = true := by decide

theorem native_controls :
    let a : NativeEdit (List Nat) := ⟨0, 30, false, 1, some [1, 2]⟩
    let b : NativeEdit (List Nat) := ⟨10, 20, false, 2, some [2, 1]⟩
    let del : NativeEdit (List Nat) := ⟨10, 20, false, 3, none⟩
    let erase : NativeEdit (List Nat) := ⟨0, 0, true, 4, none⟩
    let hit := fun t mask source => textHit t (fun e => e.at_ == 1) mask source (some [1, 2])
    hit 15 [] 1 [a] = true ∧ hit 15 [] 1 [b, a] = false ∧
    hit 15 [] 2 [b, a] = true ∧ b.value ≠ some [1, 2] ∧
    hit 15 [2] 1 [b, a] = false ∧ hit 15 [2] 2 [b, a] = false ∧
    hit 15 [] 2 [del, b, a] = false ∧ hit 20 [] 1 [del, b, a] = true ∧
    hit 20 [] 1 [erase, del, b, a] = false ∧ hit 15 [] 1 [] = false := by decide

/-- The selected posting nominates all admitted pieces of its version.
Use the same staged mask on both signs before applying the residual.
This step assumes the point reader returns the selected history at the pin. -/
theorem output_hydration {ε β : Type} (advance : List α → ε → List α)
    (owns : ε → Bool) (eligible edited residual : α → Bool) (pick : α → β)
    (events : List ε) :
    let admit := fun x => eligible x && !edited x
    let signs := outputSigns advance owns (fun x => if admit x then 1 else 0) [] events
    let net := weight Prod.snd (signs.filter Prod.fst) +
      weight Prod.snd (signs.filter (fun x => !x.1))
    let pieces := (events.foldl advance []).filter admit
    RTDB.Read.Visibility.maskedRows residual pick (if 0 < net then pieces else []) =
      (pieces.filter residual).map pick := by
  dsimp only
  have count := output_candidates advance owns (fun x => eligible x && !edited x) events
  dsimp only at count
  have hydrate (xs : List α) : (if 0 < Int.ofNat xs.length then xs else []) = xs := by
    cases xs <;> simp
  rw [count, hydrate, RTDB.Read.Visibility.masked_rows_eq]

/-- At the owner join a resolved empty group is still one observation.
Dropping it before checking the requests loses an observable failure. -/
theorem missing_point :
    let resolved : List (Option (List Nat)) := [some [1, 2], some []]
    let missing : List (Option (List Nat)) := [some [1, 2], none]
    resolved.flatMap (fun x => x.getD []) = missing.flatMap (fun x => x.getD []) ∧
    resolved.all Option.isSome = true ∧ missing.all Option.isSome = false := by decide

theorem omitted_assertion :
    let signs := outputSigns (fun (_ : List Nat) e => [e]) (fun _ => true)
      (fun x => if x = 7 then 1 else 0) [] [7]
    weight Prod.snd signs = 1 ∧ weight Prod.snd (signs.drop 1) = 0 := by decide

/-- The version seek is existential, while hydration is plural.
For the primary timeline after a splice, derive the seek decision from
the signed delta. Within this version the spatial tie is valid start.
The ordered pieces include every surviving edge, even after resumption.
Physical decoding and the canonical cover meeting remain external. -/
theorem spatial_splice_page {β : Type} (eligible residual : α → Bool)
    (pick : α → β) (before touched after edges : List α) (offset limit : Nat) :
    let w := fun x => if eligible x then (1 : Int) else 0
    let net := weight w (before ++ touched ++ after) - weight w touched + weight w edges
    let pieces := (before ++ edges ++ after).filter eligible
    let hydrated := if 0 < net then pieces else []
    let ranked := (RTDB.Read.Visibility.maskedRows residual pick hydrated).drop offset
    let primary := (pieces.filter residual).drop offset
    (ranked.take limit, ranked.drop limit) =
      ((primary.take limit).map pick, (primary.drop limit).map pick) := by
  dsimp only
  rw [signed_splice, piece_weight, RTDB.Read.Visibility.masked_rows_eq]
  have hydrate (xs : List α) : (if 0 < Int.ofNat xs.length then xs else []) = xs := by
    cases xs <;> simp
  rw [hydrate]
  simp only [List.map_drop, List.map_take]

theorem split_resume_needs_both_edges :
    let pieces : List Int := [0, 20]
    (pieces.drop 1).take 1 = [20] ∧
    ((pieces.take 1).drop 1).take 1 = [] ∧
    (pieces.drop 1).take 1 ≠ pieces.take 1 := by decide

/-- For a dictionary token the seek may advance past a masked ID,
but may advance past the token only once some unmasked ID remains. -/
theorem dictionary_after_mask (edited : α → Bool) (documents : List α) :
    (documents.filter (fun d => !edited d)).isEmpty = false ↔
      ∃ d ∈ documents, edited d = false := by
  induction documents with
  | nil => simp
  | cons d ds ih =>
    cases h : edited d with
    | false => simp [h]
    | true => simp [h]

theorem version_only_duplicates :
    let pieces : List (Nat × Int) := [(2, 10), (2, 25)]
    (pieces.filter (fun p => p.1 == 2)).length = 2 ∧
    (pieces.filter (fun p => p == (2, 10))).length = 1 := by decide

theorem hidden_replacement :
    let visible : Nat → Int := fun v => if v = 1 then 1 else 0
    weight visible [1] - weight visible [1] + weight visible [2] = 0 ∧
    weight visible [1] + weight visible [2] = 1 := by decide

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

/-- On one pinned tuple, comparison of the ordered key reduces to
the primary ID and valid-start comparison, including the exclusive tie. -/
theorem pinned_cursor (runs : List Nat) (one : runs.length = 1)
    (previous current : Nat) (left : previous ∈ runs) (right : current ∈ runs)
    (key cursor : Nat) (start afterStart : Int) :
    (previous < current ∨ (previous = current ∧
      (cursor < key ∨ (cursor = key ∧ afterStart < start)))) ↔
      cursor < key ∨ (cursor = key ∧ afterStart < start) := by
  cases runs with
  | nil => simp at one
  | cons x xs =>
    have empty : xs = [] := by simpa using one
    subst xs
    simp at left right
    simp [left, right]

/-- Distances here are ordinals of the finite score order at the pin.
Only the strict prefix certified at the current cursor is protected.
The tail can still change if an omitted cell is inspected. -/
theorem vector_strict_prefix (bound : Nat) (seen omitted : List Nat)
    (lower : ∀ x ∈ omitted, bound ≤ x) :
    (seen ++ omitted).filter (fun x => decide (x < bound)) =
      seen.filter (fun x => decide (x < bound)) := by
  have empty : omitted.filter (fun x => decide (x < bound)) = [] := by
    induction omitted with
    | nil => rfl
    | cons x xs ih =>
      have miss := Nat.not_lt_of_ge (lower x (by simp))
      have tail := ih (fun y mem => lower y (List.mem_cons_of_mem _ mem))
      simp [miss, tail]
  rw [List.filter_append, empty, List.append_nil]

/-- The minimum unopened cell bound excludes the entire closed distance
window only when it strictly exceeds its ceiling. A recall threshold
below that minimum protects just the corresponding prefix. -/
theorem vector_closed_window (ceiling : Nat) (seen : List Nat)
    (cells : List (Nat × Nat))
    (ordered : cells.Pairwise (fun a b => a.1 ≤ b.1))
    (sound : ∀ cell ∈ cells, cell.1 ≤ cell.2)
    (outside : ∀ cell, cells.head? = some cell → ceiling < cell.1) :
    (seen ++ cells.map Prod.snd).filter (fun x => decide (x ≤ ceiling)) =
      seen.filter (fun x => decide (x ≤ ceiling)) := by
  have lower : ∀ x ∈ cells.map Prod.snd, ceiling.succ ≤ x := by
    intro x hx
    obtain ⟨cell, mem, rfl⟩ := List.mem_map.mp hx
    apply Nat.le_trans _ (sound cell mem)
    cases cells with
    | nil => simp at mem
    | cons first rest =>
      have strict := outside first rfl
      rcases List.mem_cons.mp mem with eq | tail
      · subst cell
        exact strict
      · exact Nat.le_trans strict ((List.pairwise_cons.mp ordered).1 cell tail)
  simpa only [Nat.lt_succ_iff] using vector_strict_prefix ceiling.succ seen (cells.map Prod.snd) lower

/-- The first unopened cell may have no admitted rows at all.
Use its bound before filtering any cell by the continuation, scope or mask.
Only strict distances count toward recall at this cursor. -/
theorem vector_unopened (seen : List Nat) (first : Nat × List (Nat × α))
    (rest : List (Nat × List (Nat × α))) (eligible : Nat × α → Bool) (required : Nat)
    (ordered : (first :: rest).Pairwise (fun a b => a.1 ≤ b.1))
    (sound : ∀ cell ∈ first :: rest, ∀ hit ∈ cell.2, cell.1 ≤ hit.1) :
    let remaining := ((first :: rest).flatMap Prod.snd).filter eligible
    let count := fun xs : List Nat => (xs.filter (fun d => decide (d < first.1))).length
    required ≤ count (seen ++ remaining.map Prod.fst) ↔ required ≤ count seen := by
  dsimp only
  have lower : ∀ d ∈ (((first :: rest).flatMap Prod.snd).filter eligible).map Prod.fst,
      first.1 ≤ d := by
    intro d mem
    obtain ⟨hit, kept, rfl⟩ := List.mem_map.mp mem
    obtain ⟨cell, member, row⟩ := List.mem_flatMap.mp (List.mem_filter.mp kept).1
    apply Nat.le_trans _ (sound cell member hit row)
    rcases List.mem_cons.mp member with eq | tail
    · subst cell
      exact Nat.le_refl _
    · exact (List.pairwise_cons.mp ordered).1 cell tail
  rw [vector_strict_prefix first.1 seen _ lower]

theorem vector_tied_omission :
    let seen : List (Nat × Nat) := [(0, 7), (1, 4)]
    let omitted : List (Nat × Nat) := [(1, 3)]
    (seen.filter (fun x => decide (x.1 < 1))).length = 1 ∧
    ((seen.drop 1).filter (fun x => decide (x.1 < 1))).length = 0 ∧
    (omitted ++ seen.drop 1).take 1 ≠ (seen.drop 1).take 1 := by decide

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

/- A prefix position is an ordinal in the finite order of this pin.
Text uses descending score, ID and place. Distance uses just the score.
The remaining identity and payload stay in α. A residual may leave a hole.
Decode, label admission, work charges and witness construction precede this
choice. The boundary comes from a real count lookahead or byte cutoff. -/
variable {σ : Type}

def reachesPrefix (bound : Option Nat) (rank : Nat) : Bool :=
  match bound with
  | none => true
  | some last => decide (rank ≤ last)

def scanHit (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (hit : Option (Nat × α)) : σ :=
  match hit with
  | none => s
  | some (rank, row) => if reachesPrefix (bound s) rank then keep s row else s

/-- Full positions are ordinals of the native total order.
After byte eviction a surviving count lookahead subsumes the byte test.
Prefix projections may still tie, so their stop test remains strict. -/
theorem retained_boundary (positions : List Nat) (cutoff last candidate : Nat)
    (held : last ∈ positions.filter (fun x => decide (x < cutoff))) :
    (candidate < cutoff ∧ candidate < last) ↔ candidate < last := by
  have before : last < cutoff := of_decide_eq_true (List.mem_filter.mp held).2
  omega

/-- An assertion and a later minus for the same visible version.
The negative occurrence matters at its cut even if its replacement is
hidden. A staged edit suppresses the stored key even at the earlier pin. -/
theorem signed_refill :
    let signs : List (Nat × Int) := [(1, 1), (2, -1)]
    let net := fun cut staged => weight Prod.snd (signs.filter fun e =>
      signedAt ⟨cut, some (0, 1, 1), none⟩ ⟨e.1, 0, 2, 3, 0⟩ 0 0 (!staged))
    net 1 false = 1 ∧ net 2 false = 0 ∧ net 1 true = 0 ∧
      weight Prod.snd (signs.take 1) = 1 := by decide

/-- A lower bound can replace exact scoring only for strict losers.
No law about ordering of ties, monotonicity of the heap, or absence of holes
is needed for this step. -/
theorem prune_hit (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (lower : Nat) (hit : Option (Nat × α))
    (safe : ∀ rank row, hit = some (rank, row) → lower ≤ rank) :
    (if reachesPrefix (bound s) lower then scanHit bound keep s hit else s) =
      scanHit bound keep s hit := by
  cases h : bound s with
  | none => simp [reachesPrefix]
  | some last =>
    by_cases ok : lower ≤ last
    · simp [reachesPrefix, ok]
    · cases hit with
      | none => simp [scanHit]
      | some pair =>
        rcases pair with ⟨rank, row⟩
        have lowerRank := safe rank row rfl
        have later : ¬ rank ≤ last := by omega
        simp [scanHit, h, reachesPrefix, ok, later]

/-- The order key exists before hydration, including for a residual hole.
A surviving hit inherits its posting prefix, never its physical slice tie. -/
def scanPosting (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (x : Nat × Option α) : σ :=
  scanHit bound keep s (x.2.map fun row => (x.1, row))

/-- A queued batch may be in any order.
Only surviving pieces need rank evidence, but an unresolved posting must
bound every piece it could yield.
Use the original pin for scoring and for the complete dependency input. -/
theorem unresolved_suffix (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (last : Nat) (full : bound s = some last)
    (pending : List (Nat × Option α))
    (outside : ∀ x ∈ pending, x.2 ≠ none → last < x.1) :
    pending.foldl (scanPosting bound keep) s = s := by
  induction pending with
  | nil => rfl
  | cons x xs ih =>
    have step : scanPosting bound keep s x = s := by
      rcases x with ⟨rank, opt⟩
      cases opt with
      | none => rfl
      | some row =>
        have miss : ¬ rank ≤ last :=
          Nat.not_le.mpr (outside (rank, some row) List.mem_cons_self (by simp))
        simp [scanPosting, scanHit, full, reachesPrefix, miss]
    rw [List.foldl_cons, step]
    exact ih (fun y mem => outside y (List.mem_cons_of_mem _ mem))

/-- The selected pivot bounds even an unordered remainder.
An equal prefix must still resolve the valid start and origin. -/
theorem skip_tail (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (last : Nat) (full : bound s = some last)
    (first : Nat × Option α) (rest : List (Nat × Option α))
    (outside : last < first.1) (minimum : ∀ x ∈ rest, first.1 ≤ x.1) :
    (first :: rest).foldl (scanPosting bound keep) s = s := by
  apply Logkeeper.Fold.machine_omit_after (scanPosting bound keep) s Prod.fst first rest last outside minimum
  rintro ⟨rank, row⟩ later
  have miss : ¬ rank ≤ last := Nat.not_le.mpr later
  cases row <;> simp [scanPosting, scanHit, full, reachesPrefix, miss]

/-- Retain all dependencies and candidates for the next operation even
when this page can stop hydrating. -/
theorem reload_page {δ : Type} (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (head : List (Nat × Option α)) (first : Nat × Option α)
    (rest : List (Nat × Option α)) (last : Nat)
    (full : bound (head.foldl (scanPosting bound keep) s) = some last)
    (outside : last < first.1) (minimum : ∀ x ∈ rest, first.1 ≤ x.1)
    (resume : List (Nat × Option α) → σ → δ) :
    resume (head ++ (first :: rest)) (head.foldl (scanPosting bound keep) s) =
      resume (head ++ (first :: rest)) ((head ++ (first :: rest)).foldl (scanPosting bound keep) s) := by
  rw [List.foldl_append, skip_tail bound keep _ last full first rest outside minimum]

/-- Region runs include every partition and ancestor seek for this leaf
range, with the ancestor floor already applied. Later ranges have larger
leaves. The minimum need not hydrate to a hit. No completed drain is needed.
Each posting can resolve to zero or many siblings at the same prefix. -/
theorem region_tail {β : Type} (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (last : Nat) (full : bound s = some last)
    (key : β → Nat) (runs : List (List β)) (first : β)
    (sorted : RTDB.Repr.Heap.ordered key runs)
    (least : RTDB.Repr.Heap.eligible key runs first) (past : last < key first)
    (later : List β) (leaves : ∀ x ∈ later, key first ≤ key x)
    (pieces : β → List α) (remaining : List β)
    (order : remaining.Perm (runs.flatten ++ later)) :
    (remaining.flatMap (fun x => (pieces x).map (fun row => (key x, some row)))).foldl
      (scanPosting bound keep) s = s := by
  have lower : ∀ x ∈ remaining, key first ≤ key x := by
    intro x mem
    rcases List.mem_append.mp (order.mem_iff.mp mem) with here | future
    · exact RTDB.Repr.Heap.any_eligible_head_lower_bounds_the_input least sorted here
    · exact leaves x future
  apply unresolved_suffix bound keep s last full
  intro hit mem _
  obtain ⟨x, held, member⟩ := List.mem_flatMap.mp mem
  obtain ⟨row, _, rfl⟩ := List.mem_map.mp member
  exact Nat.lt_of_lt_of_le past (lower x held)

/-- Each place drops a sorted suffix at the first cell strictly beyond
the closed ceiling. The least dropped head supplies the report bound.
A cell may have no admitted candidates or many tied slices.
This statement concerns hits only, never counters of an exhaustive scan. -/
theorem vector_trim (ceiling : Nat) (runs : List (List (Nat × List (Nat × α))))
    (first : Nat × List (Nat × α))
    (sorted : RTDB.Repr.Heap.ordered Prod.fst runs)
    (least : RTDB.Repr.Heap.eligible Prod.fst runs first)
    (present : first ∈ RTDB.Repr.Heap.heads runs)
    (excluded : ∀ h ∈ RTDB.Repr.Heap.heads runs, ceiling < h.1)
    (sound : ∀ cell ∈ runs.flatten, ∀ hit ∈ cell.2, cell.1 ≤ hit.1)
    (eligible : Nat × α → Bool) (keep : σ → α → σ) (s : σ) :
    (∀ cell ∈ runs.flatten, first.1 ≤ cell.1) ∧
    ((((runs.flatten.flatMap Prod.snd).filter eligible).map
      (fun hit => (hit.1, some hit.2))).foldl
        (scanPosting (fun _ => some ceiling) keep) s = s) := by
  have lower : ∀ cell ∈ runs.flatten, first.1 ≤ cell.1 :=
    fun _ mem => RTDB.Repr.Heap.any_eligible_head_lower_bounds_the_input least sorted mem
  refine ⟨lower, ?_⟩
  apply unresolved_suffix (fun _ => some ceiling) keep s ceiling rfl
  intro hit mem _
  obtain ⟨row, admitted, rfl⟩ := List.mem_map.mp mem
  obtain ⟨cell, held, inside⟩ := List.mem_flatMap.mp (List.mem_filter.mp admitted).1
  exact Nat.lt_of_lt_of_le (excluded first present)
    (Nat.le_trans (lower cell held) (sound cell held row inside))

/-- The issued chunk is unchanged. The pivot bounds the unissued input
by selection even before the next sort. Centered stability tests every
outsider against the last issued candidate at each proposed statistics band.
A different permutation of those outsiders preserves every band decision. -/
theorem text_pivot {β : Type} (bound : σ → Option Nat) (keep : σ → α → σ)
    (s : σ) (last : Nat) (full : bound s = some last)
    (pivot : Nat × Option α) (rest original : List (Nat × Option α))
    (partition : original.Perm (pivot :: rest))
    (lower : ∀ x ∈ rest, pivot.1 ≤ x.1) (past : last < pivot.1)
    (stable : β → Nat × Option α → Bool) :
    original.foldl (scanPosting bound keep) s = s ∧
    ∀ band, original.all (stable band) = true ↔ (pivot :: rest).all (stable band) = true := by
  constructor
  · apply unresolved_suffix bound keep s last full
    intro x mem _
    rcases List.mem_cons.mp (partition.mem_iff.mp mem) with rfl | later
    · exact past
    · exact Nat.lt_of_lt_of_le past (lower x later)
  · intro band
    rw [List.all_eq_true, List.all_eq_true]
    exact ⟨fun h x mem => h x (partition.mem_iff.mpr mem),
      fun h x mem => h x (partition.mem_iff.mp mem)⟩

/-- At the non-strict section work cap the merge has already drained
the last group. One remaining head witnesses work even if its entire
group will miss the residual. No further grouping is needed. -/
theorem ordered_pending (runs : List (List α)) :
    RTDB.Repr.Heap.heads runs ≠ [] ↔ runs.flatten ≠ [] := by
  refine ⟨?_, RTDB.Repr.Heap.a_nonempty_input_has_a_head⟩
  intro pending
  obtain ⟨row, held⟩ := List.exists_mem_of_ne_nil _ pending
  obtain ⟨advanced, step⟩ := RTDB.Repr.Heap.front_can_be_taken held
  exact List.ne_nil_of_mem ((RTDB.Repr.Heap.take_accounts_for_one_occurrence step).mem_iff.mp
    (List.mem_cons_self : row ∈ row :: advanced.flatten))

/-- Keep each negative test through the first admitted overflow. -/
def throughOverflow (admit : α → Bool) : Nat → List α → List α
  | _, [] => []
  | n, x :: xs =>
    if admit x then
      match n with
      | 0 => [x]
      | k + 1 => x :: throughOverflow admit k xs
    else x :: throughOverflow admit n xs

theorem overflow_witness (admit : α → Bool) (issued pending : List α) (width : Nat)
    (overflow : width < (issued.filter admit).length) :
    throughOverflow admit width (issued ++ pending) = throughOverflow admit width issued := by
  induction issued generalizing width with
  | nil => simp at overflow
  | cons x xs ih =>
    cases h : admit x with
    | false =>
      simp [h] at overflow
      simp [throughOverflow, h, ih width overflow]
    | true =>
      cases width with
      | zero => simp [throughOverflow, h]
      | succ k =>
        have more : k < (xs.filter admit).length := by simpa [h] using overflow
        simp [throughOverflow, h, ih k more]

/-- With a resolved overflow hit, count and byte cuts have the same
observation. The cursor comes from the last delivered position.
The range witness ends at the tested overflow, including negative tests.
A work fragment without a matching overflow has no such premise. -/
theorem ordered_overflow {β γ : Type} (issued pending : List α)
    (admit : α → Bool) (project : α → β) (position : α → γ) (width : Nat)
    (overflow : width < (issued.filter admit).length) :
    let observe := fun xs : List α =>
      let hits := xs.filter admit
      let page := hits.take width
      (page.map project, if width < hits.length then page.getLast?.map position else none,
        throughOverflow admit width xs)
    observe (issued ++ pending) = observe issued := by
  have more : width < ((issued.filter admit) ++ (pending.filter admit)).length := by
    rw [List.length_append]
    omega
  simp only [List.filter_append, List.take_append_of_le_length (Nat.le_of_lt overflow),
    overflow_witness admit issued pending width overflow, ite_eq_left more, ite_eq_left overflow]

/-- Same delivered row and lookahead, different held sample custody.
The recorded range cannot use delivery's stop as its evidence stop. -/
theorem held_tail :
    let before := [1, 2, 3]
    let after := [1, 2]
    before.take 2 = after.take 2 ∧ 3 ∈ before ∧ 3 ∉ after := by decide

/-- A missing run can hide a winning piece even when every supplied head loses. -/
theorem head_gap :
    let step := scanPosting (fun _ : Nat => some 3) min
    let supplied : List (List (Nat × Option Nat)) := [[], [(4, some 5)]]
    let complete := [(2, some 1)] :: supplied
    (RTDB.Repr.Heap.heads supplied).all (fun x => decide (3 < x.1)) = true ∧
    (RTDB.Repr.Heap.heads complete).all (fun x => decide (3 < x.1)) = false ∧
    supplied.flatten.foldl step 9 = 9 ∧ complete.flatten.foldl step 9 = 1 := by decide

/-- The selected chunk is sorted and separates the unordered outsiders.
Neither property alone licenses a stop at its first element. -/
theorem selected_minimum (first : Nat × Option α) (chunk outsiders : List (Nat × Option α))
    (ordered : (first :: chunk).Pairwise (fun a b => a.1 ≤ b.1))
    (separated : ∀ a ∈ first :: chunk, ∀ b ∈ outsiders, a.1 ≤ b.1) :
    ∀ x ∈ chunk ++ outsiders, first.1 ≤ x.1 := by
  intro x mem
  rcases List.mem_append.mp mem with inside | outside
  · exact (List.pairwise_cons.mp ordered).1 x inside
  · exact separated first (by simp) x outside

/-- The physical block is reloaded before selection. The complete signed
stream supplies the corpus and the downstream observation, even on a miss.
The rank partition is taken before the residual, at the same pin. -/
theorem persisted_page {β γ δ : Type}
    (store : β → γ) (load : γ → β) (roundTrip : ∀ x, load (store x) = x)
    (q : Query) (bounds : β → Bounds) (seed : Bounds)
    (before block after : List β) (born edit : β → Int) (mask : β → Bool)
    (miss : ¬ possible q (block.foldr (fun y acc =>
      join { (bounds y) with system := max (born y) (edit y) } acc) seed))
    (rank : List β → List (Nat × Option α))
    (bound : σ → Option Nat) (keep : σ → α → σ) (s : σ)
    (head : List (Nat × Option α)) (first : Nat × Option α)
    (chunk outsiders : List (Nat × Option α)) (last : Nat)
    (partition : rank ((before ++ after).filter
      (fun x => signedAt q (bounds x) (born x) (edit x) (mask x))) = head ++ (first :: (chunk ++ outsiders)))
    (full : bound (head.foldl (scanPosting bound keep) s) = some last)
    (outside : last < first.1)
    (ordered : (first :: chunk).Pairwise (fun a b => a.1 ≤ b.1))
    (separated : ∀ a ∈ first :: chunk, ∀ b ∈ outsiders, a.1 ≤ b.1)
    (next : List β → List (Nat × Option α) → σ → δ) :
    next (((before ++ block ++ after).map store).map load) (head ++ (first :: (chunk ++ outsiders)))
        (head.foldl (scanPosting bound keep) s) =
      (let all := rank ((before ++ block ++ after).filter
         (fun x => signedAt q (bounds x) (born x) (edit x) (mask x)))
       next (before ++ block ++ after) all (all.foldl (scanPosting bound keep) s)) := by
  have reload (xs : List β) : (xs.map store).map load = xs := by
    induction xs with
    | nil => rfl
    | cons x xs ih => simp only [List.map_cons, roundTrip, ih]
  have empty := skip_block q bounds seed block born edit mask miss
  have same : (before ++ block ++ after).filter
      (fun x => signedAt q (bounds x) (born x) (edit x) (mask x)) =
      (before ++ after).filter (fun x => signedAt q (bounds x) (born x) (edit x) (mask x)) := by
    simp only [List.filter_append, empty, List.append_nil]
  rw [reload, same, partition]
  exact reload_page bound keep s head first (chunk ++ outsiders) last full outside
    (selected_minimum first chunk outsiders ordered separated) (next (before ++ block ++ after))

/-- An old first rank from a different partition misses the new winner. -/
theorem stale_minimum :
    let step := scanPosting (fun _ : Nat => some 3) min
    [(4, none), (5, some 1)].foldl step 9 = 9 ∧
    [(4, none), (2, some 1)].foldl step 9 = 1 := by decide

theorem tie_changes_winner :
    scanHit (fun _ : Nat => some 3) min 9 (some (3, 2)) = 2 ∧
    scanHit (fun _ : Nat => some 3) min 9 none = 9 := by decide

theorem hole_needs_refill :
    [none, some (4, 8)].foldl (scanHit (fun _ : Nat => none) min) 9 = 8 ∧
    [none].foldl (scanHit (fun _ : Nat => none) min) 9 = 9 := by decide

end RTDB.Read.Sections.Posting

namespace RTDB.Read.Sections

variable {α : Type}

/-- File descriptors are traversed in publication order.
A repairable hole discards even a successfully read prefix of the file.
An unavailable authoritative derivation is not an empty run. -/
def fileRuns (generation : Nat) (last : Option Nat) (objects : List Nat)
    (read : Nat → Option (List α)) (derive : Option (List (List α))) : Option (List (List α)) :=
  match RTDB.Read.SectionStatus.status (!objects.isEmpty) last generation with
  | .predates => some []
  | .missing => derive
  | .advertised => (objects.mapM read).orElse (fun _ => derive)

theorem broken_run (generation : Nat) (last : Option Nat) (first : Nat) (rest : List Nat)
    (read : Nat → Option (List α)) (derive : Option (List (List α)))
    (broken : (first :: rest).mapM read = none) :
    fileRuns generation last (first :: rest) read derive = derive := by
  change ((first :: rest).mapM read).orElse (fun _ => derive) = derive
  rw [broken]
  rfl

/-- A broken advertised run discards its prefix. Repair contributes
only the signs of this file, computed over the whole retained history.
History failure leaves the read unavailable even for an empty seek. -/
theorem native_repair (generation : Nat) (last : Option Nat) (first : Nat) (rest : List Nat)
    (read : Nat → Option (List (Bool × Int))) (broken : (first :: rest).mapM read = none)
    (history : Option (List (Posting.NativeEdit α))) (t : Int)
    (owns : Posting.NativeEdit α → Bool) (w : Nat × α → Int) :
    let rebuild := fun newest : List (Posting.NativeEdit α) =>
      (Posting.outputSigns (Posting.editAt t) owns w [] newest.reverse).filter Prod.fst
    (fileRuns generation last (first :: rest) read (history.map (fun xs => [rebuild xs]))).map
      List.flatten = history.map rebuild := by
  dsimp only
  rw [broken_run _ _ _ _ _ _ broken]
  cases history <;> simp

/-- A slot comes from the requested owner list, not the set of replies.
The cut check applies before masking, even for an owner with no hits. -/
private def collectOwners (cut : Nat) (load : Nat → Option (Nat × List (List α))) :
    List Nat → Option (List (List α))
  | [] => some []
  | owner :: rest =>
    match load owner with
    | none => none
    | some (atCut, runs) =>
      if atCut = cut then (collectOwners cut load rest).map (runs ++ ·) else none

private theorem collected_owner (cut : Nat) (load : Nat → Option (Nat × List (List α)))
    (owners : List Nat) (runs : List (List α)) (opened : collectOwners cut load owners = some runs) :
    ∀ owner ∈ owners, ∃ localRuns, load owner = some (cut, localRuns) ∧
      ∀ run ∈ localRuns, run ∈ runs := by
  induction owners generalizing runs with
  | nil => simp
  | cons first rest ih =>
    cases h : load first with
    | none => simp [collectOwners, h] at opened
    | some held =>
      rcases held with ⟨atCut, here⟩
      by_cases same : atCut = cut
      · subst atCut
        cases tail : collectOwners cut load rest with
        | none => simp [collectOwners, h, tail] at opened
        | some later =>
          simp [collectOwners, h, tail] at opened
          subst runs
          intro owner mem
          rcases List.mem_cons.mp mem with rfl | inRest
          · exact ⟨here, h, fun _ m => List.mem_append.mpr (.inl m)⟩
          · obtain ⟨localRuns, found, incl⟩ := ih later tail owner inRest
            exact ⟨localRuns, found, fun run m => List.mem_append.mpr (.inr (incl run m))⟩
      · simp [collectOwners, h, same] at opened

def openOwners (cut : Nat) (load : Nat → Option (Nat × List (List α))) (owners : List Nat) :=
  if owners.isEmpty then none else collectOwners cut load owners

theorem every_owner (cut : Nat) (load : Nat → Option (Nat × List (List α)))
    (owners : List Nat) (runs : List (List α)) (opened : openOwners cut load owners = some runs) :
    owners ≠ [] ∧ ∀ owner ∈ owners, ∃ localRuns, load owner = some (cut, localRuns) ∧
      ∀ run ∈ localRuns, run ∈ runs := by
  cases owners with
  | nil => simp [openOwners] at opened
  | cons first rest =>
    exact ⟨by simp, collected_owner cut load (first :: rest) runs opened⟩

/-- The catalog interpreter rejects a placed admission, including a trail
inherited at birth. Only the single log has an executable owner producer.
The selected windows come from the predicate and resolved membership.
Even an empty selection requires an admitted head. -/
def openAdmitted (placed : Bool) (cut : Nat) (windows : List Nat)
    (head : Option (Nat × (Nat → Option (List (List α))))) : Option (List (List α)) := do
  if placed then none else
    let (position, read) ← head
    if position != cut then none else
      let runs ← windows.mapM read
      openOwners cut (fun _ => some (position, runs.flatten)) [0]

theorem admitted_windows (cut : Nat) (windows : List Nat)
    (read : Nat → Option (List (List α))) :
    openAdmitted false cut windows (some (cut, read)) =
      (windows.mapM read).map List.flatten := by
  cases h : windows.mapM read <;> simp [openAdmitted, h, openOwners, collectOwners]

theorem admitted_requires_head (placed : Bool) (cut : Nat) (windows : List Nat)
    (head : Option (Nat × (Nat → Option (List (List α))))) (runs : List (List α))
    (ok : openAdmitted placed cut windows head = some runs) :
    placed = false ∧ ∃ read, head = some (cut, read) ∧
      ∃ parts, windows.mapM read = some parts ∧ parts.flatten = runs := by
  cases placed with
  | true => simp [openAdmitted] at ok
  | false =>
    cases head with
    | none => simp [openAdmitted] at ok
    | some held =>
      rcases held with ⟨position, read⟩
      by_cases same : position = cut
      · subst position
        rw [admitted_windows] at ok
        refine ⟨rfl, read, rfl, ?_⟩
        cases h : windows.mapM read with
        | none => simp [h] at ok
        | some parts => exact ⟨parts, rfl, by simpa [h] using ok⟩
      · simp [openAdmitted, same] at ok

/-- The selected window may have no entries. It must still have opened,
even if a different window has already supplied all the eventual hits. -/
theorem every_admitted_window (cut : Nat) (windows : List Nat)
    (read : Nat → Option (List (List α))) (runs : List (List α))
    (ok : openAdmitted false cut windows (some (cut, read)) = some runs)
    (window : Nat) (selected : window ∈ windows) :
    ∃ localRuns, read window = some localRuns ∧ ∀ run ∈ localRuns, run ∈ runs := by
  rw [admitted_windows] at ok
  induction windows generalizing runs with
  | nil => simp at selected
  | cons first rest ih =>
    cases h : read first with
    | none => simp [List.mapM_cons, h] at ok
    | some here =>
      cases tail : rest.mapM read with
      | none => simp [List.mapM_cons, h, tail] at ok
      | some later =>
        simp [List.mapM_cons, h, tail] at ok
        subst runs
        rcases List.mem_cons.mp selected with rfl | inRest
        · exact ⟨here, h, fun _ mem => List.mem_append.mpr (.inl mem)⟩
        · obtain ⟨part, found, incl⟩ := ih later.flatten (by simp [tail]) inRest
          exact ⟨part, found, fun run mem => List.mem_append.mpr (.inr (incl run mem))⟩

open RTDB.Read.CutView.Historical
open RTDB.Repr.Catalog.Readmit.Masked

/-- Only the interpreter selected by the held catalog may supply a head.
The two inputs are independent: admission families and retained movement state.
A table leaf must be resident when a window is read. -/
def openHeld (placed places : Bool) (pending composed : List Nat) (cut : Nat)
    (windows : List Nat) (head : Option (Nat × (Nat → Option (List (List α))))) :=
  if stationary places pending composed then
    match singleLog placed with
    | none => none
    | some _ => openAdmitted false cut windows head
  else none

theorem held_domain (placed places : Bool) (pending composed : List Nat) (cut : Nat)
    (windows : List Nat) (head : Option (Nat × (Nat → Option (List (List α)))))
    (runs : List (List α))
    (ok : openHeld placed places pending composed cut windows head = some runs) :
    placed = false ∧ places = false ∧ pending = [] ∧ composed = [] ∧
      ∃ read, head = some (cut, read) ∧
        ∃ parts, windows.mapM read = some parts ∧ parts.flatten = runs := by
  unfold openHeld at ok
  split at ok
  next stable =>
    obtain ⟨hp, hq, hr⟩ := (stationary_iff places pending composed).mp stable
    cases h : singleLog placed with
    | none => simp [h] at ok
    | some owner =>
      exact ⟨((singleLog_iff placed owner).mp h).1, hp, hq, hr,
        (admitted_requires_head false cut windows head runs (by simpa [h] using ok)).2⟩
  next => contradiction

/-- This is a necessary obligation on a future historical reader, never an
admission path. The historical slots (region, owner, epoch) are fixed before
opening the runs. Each observed slot also names the predecessor and mask.
A missing slot differs from a slot holding no postings. -/
abbrev Slot := (Nat × Nat) × Nat × Nat
abbrev Stamp := Slot × Nat × List Nat

def visibleSign (mask : List Nat) (entry : Nat × Int) : Int :=
  if entry.1 ∈ mask then 0 else entry.2

def completeSigns (start stop cut : Nat) (mask : List Nat) (history : List Slot)
    (answers : List (Stamp × List (Nat × Int))) : Option Int :=
  if covers start stop (history.map Prod.fst) = true ∧
      answers.map Prod.fst = history.map (fun slot => (slot, cut, mask)) then
    some (Posting.weight (visibleSign mask) (answers.flatMap Prod.snd))
  else none

theorem completeSigns_exact (start stop cut : Nat) (mask : List Nat) (history : List Slot)
    (answers : List (Stamp × List (Nat × Int))) (total : Int)
    (ok : completeSigns start stop cut mask history answers = some total) :
    (∀ cell, hits cell (history.map Prod.fst) = if start ≤ cell ∧ cell < stop then 1 else 0) ∧
    answers.map Prod.fst = history.map (fun slot => (slot, cut, mask)) ∧
    Posting.weight (visibleSign mask) (answers.flatMap Prod.snd) = total := by
  unfold completeSigns at ok
  split at ok
  next domain => exact ⟨covers_exact domain.1, domain.2, Option.some.inj ok⟩
  next => contradiction

theorem missing_moved_or_hidden :
    let a : Slot := ((0, 4), 1, 2)
    let b : Slot := ((4, 8), 3, 5)
    let plus : Stamp × List (Nat × Int) := ((a, 9, [6]), [(2, 1)])
    let minus : Stamp × List (Nat × Int) := ((b, 9, [6]), [(2, -1)])
    let read := completeSigns 0 8 9 [6] [a, b]
    read [plus, minus] = some 0 ∧ read [plus, ((b, 9, [6]), [])] = some 1 ∧
    read [((a, 9, [6]), [(6, 1)]), ((b, 9, [6]), [])] = some 0 ∧
    read [plus] = none ∧ read [] = none ∧ read [plus, plus] = none ∧
    read [minus, plus] = none ∧ read [plus, ((b, 8, [6]), [])] = none ∧
    read [plus, ((b, 9, []), [])] = none ∧
    read [plus, ((((4, 8), 3, 4), 9, [6]), [(2, -1)])] = none ∧
    completeSigns 0 8 9 [6] [a] [plus] = none := by decide

/-- The catalog, independently of the resident view, says whether a published
leaf is required. The lookup is delayed until a selected window needs it. -/
def leafRuns (flushed retired resident : Bool) (runs : List (List α)) :=
  if flushed && !retired && !resident then none else some runs

theorem leaf_before_empty (cut window : Nat) :
    openHeld false false [] [] cut [window]
      (some (cut, fun _ => leafRuns (α := Nat) true false false [])) = none ∧
    openHeld false false [] [] cut [window]
      (some (cut, fun _ => leafRuns (α := Nat) true false true [])) = some [] := by
  simp [openHeld, stationary, singleLog, admitted_windows, leafRuns]

/-- The selected window contains an assertion in the live section.
Its independently advertised file can answer empty, retract the assertion,
or fail to open or repair. The last case supplies no aggregate. -/
theorem signed_window_outcomes :
    let total := fun (mask : List Nat) (file : Option (List (List (Nat × Int)))) =>
      (openHeld false false [] [] 9 [0]
        (some (9, fun _ => file.map (fun runs => [(2, 1)] :: runs)))).map
          (fun runs => Posting.weight (visibleSign mask) runs.flatten)
    total [] (some []) = some 1 ∧ total [] none = none ∧
    total [] (some [[(2, -1)]]) = some 0 ∧ total [2] (some []) = some 0 := by
  decide

theorem stationary_before_selection :
    let head := some (9, fun _ : Nat => some ([[1], [-1]] : List (List Int)))
    openHeld false false [] [] 9 [0] head = some [[1], [-1]] ∧
    openHeld false true [] [] 9 [] head = none ∧
    openHeld false false [3] [] 9 [] head = none ∧
    openHeld false false [] [3] 9 [] head = none ∧
    openHeld true false [] [] 9 [] head = none := by decide

/-- A response-only observer sees exactly the same local assertion when
the other owner is silent and when there is no other owner.
A retraction on the missing owner changes the signed result. -/
theorem replies_do_not_determine_total :
    ¬ ∃ decideTotal : List Int → Int,
      ∀ localSigns hidden : List Int,
        decideTotal localSigns = Posting.weight id (localSigns ++ hidden) := by
  rintro ⟨decideTotal, exactTotal⟩
  have alone := exactTotal [1] []
  have moved := exactTotal [1] [-1]
  simp [Posting.weight] at alone moved
  omega

theorem mask_before_total (left right : List α) (a b : α → Bool) (sign : α → Int) :
    let visible := fun x => if a x || b x then 0 else sign x
    Posting.weight visible (left ++ right) =
      Posting.weight visible left + Posting.weight visible right :=
  Posting.weight_append _ _ _

theorem empty_selection_requires_authority :
    openAdmitted false 7 [] (some (7, fun _ => (none : Option (List (List Nat))))) = some [] ∧
    openAdmitted (α := Nat) false 7 [] none = none ∧
    openAdmitted (α := Nat) true 7 [] (some (7, fun _ => some [])) = none ∧
    openAdmitted (α := Nat) false 7 [1, 2] (some (7, fun i => if i = 1 then some [] else none)) = none := by
  decide

/-- section_places unions explicit keys and qualifying catalog or registry
destinations. Only a structural place restriction narrows this set.
A row label is tested later on each version. -/
def rankedPlaces (named members : List Nat) (admits whole : Nat → Bool) :=
  RTDB.Read.Visibility.Primary.nominate (fun a b => decide (a ≤ b))
    [named.filter whole] [members.filter (fun p => admits p && whole p)]

theorem ranked_place_iff (named members : List Nat) (admits whole : Nat → Bool) (p : Nat) :
    p ∈ rankedPlaces named members admits whole ↔
      (p ∈ named ∨ (p ∈ members ∧ admits p = true)) ∧ whole p = true := by
  rw [rankedPlaces, RTDB.Read.Visibility.Primary.nominated_iff]
  simp only [List.mem_singleton, exists_eq_left, List.mem_filter, Bool.and_eq_true]
  simp only [and_assoc, or_and_right]

theorem ranked_places_once (named members : List Nat) (admits whole : Nat → Bool) :
    (rankedPlaces named members admits whole).Nodup := by
  have unique (xs : List Nat) :
      (xs.foldr (fun p ps => ps.insert p) ([] : List Nat)).Nodup := by
    induction xs with
    | nil => exact List.nodup_nil
    | cons p rest ih =>
      rw [List.foldr_cons]
      by_cases present : p ∈ rest.foldr (fun q qs => qs.insert q) ([] : List Nat)
      · rwa [List.insert_of_mem present]
      · rw [List.insert_of_not_mem present, List.nodup_cons]
        exact ⟨present, ih⟩
  unfold rankedPlaces RTDB.Read.Visibility.Primary.nominate
  exact (List.mergeSort_perm _ _).nodup_iff.mpr (unique _)

/-- The successful view must cover a qualifying place, even if its
candidate stream is empty or every point fails a later test. -/
theorem ranked_opening (named members : List Nat) (admits whole : Nat → Bool)
    (placed places : Bool) (pending composed : List Nat) (cut : Nat)
    (head : Option (Nat × (Nat → Option (List (List α))))) (runs : List (List α))
    (ok : openHeld placed places pending composed cut (rankedPlaces named members admits whole) head = some runs) :
    placed = false ∧ places = false ∧ pending = [] ∧ composed = [] ∧
    ∃ read, head = some (cut, read) ∧
      ∀ p, (p ∈ named ∨ (p ∈ members ∧ admits p = true)) → whole p = true →
        ∃ localRuns, read p = some localRuns ∧ ∀ run ∈ localRuns, run ∈ runs := by
  obtain ⟨a, b, c, d, read, h, parts, loaded, flat⟩ := held_domain _ _ _ _ _ _ _ _ ok
  refine ⟨a, b, c, d, read, h, ?_⟩
  intro p selected allowed
  apply every_admitted_window cut (rankedPlaces named members admits whole) read runs
  · rw [admitted_windows, loaded]
    exact congrArg some flat
  · exact (ranked_place_iff _ _ _ _ _).mpr ⟨selected, allowed⟩

end RTDB.Read.Sections
