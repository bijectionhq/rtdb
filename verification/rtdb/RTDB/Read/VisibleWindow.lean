import RTDB.Log.Contract
import Logkeeper.Fold
import RTDB.Algebra.Fold

set_option autoImplicit false

/-!
# RTDB.Read.VisibleWindow

The stop rule of a row read, as an instance of `Logkeeper.Fold`.

A row's history, newest first, is a log of versions. Each version defines the
instants of its valid time `[lo, hi)` that no newer version defines; an erase
defines every instant. The fold sends a history to the view it shows at each
instant: `some v` where version `v` defines it, `none` where no version does.
It is a fold (`run [] = unit`, `run (p ++ q) = op (run p) (run q)`), with `op`
the newer-first overlay; it does not commute, so a history is a prefix and its
tail, never an arbitrary hot/cold partition.

A read over a window `W` is the fold read at its cut (`Fold.readCut`)
restricted to `W`. The stop rule (`rtdb_changes::changes::HistoryWindow`, used by
the embedded `visible_history` and the hosted `VisibleHistory::settle`) keeps
the newest versions until they define every instant of `W`, or until an erase,
and drops the older tail. `stop_sound` is the law it rests on: once the kept
prefix covers `W`, the dropped tail reads as the fold's unit over `W`, so the
read is the kept prefix's read. Every newer version is kept, also one outside
`W`, so each kept version shows its exact valid bounds.

`closure_sound` generalizes it: a read may keep any versions, prefix or
not, as long as it keeps the newest definer of every instant it reports.

The Rust choice of versions is `changes/window_step.rs`, whose Verus laws conclude `RTDB.Read.PageLaws.KeepsNewest`.
The Rust oracles are `the_needed_prefix_shows_what_the_whole_history_shows_in_the_window`
and `the_window_closure_reports_what_the_whole_history_reports` in
`rust/crates/changes/src/changes.rs`.
-/

namespace RTDB.Read.VisibleWindow

/-- One version of a row: valid over `[lo, hi)`, or over every instant when it
erases the row, committed at system position `at`. -/
structure Version (V : Type) where
  lo : Int
  hi : Int
  erases : Bool
  at_ : Nat
  value : V

variable {V : Type}

/-- Whether version `e` defines instant `t`. -/
def Version.defines (e : Version V) (t : Int) : Bool :=
  e.erases || (decide (e.lo ≤ t) && decide (t < e.hi))

/-- The view a history shows: the defining version at each instant, if any. -/
abbrev View (V : Type) := Int → Option (Version V)

/-- Newer first: the newer view where it defines the instant, else the older. -/
def overlay (newer older : View V) : View V := fun t => (newer t).or (older t)

/-- A history's view, newest version first. -/
def show_ : List (Version V) → View V
  | [] => fun _ => none
  | e :: rest => fun t => if e.defines t then some e else show_ rest t

theorem show_append (p q : List (Version V)) : show_ (p ++ q) = overlay (show_ p) (show_ q) := by
  induction p with
  | nil => funext t; simp [show_, overlay]
  | cons e rest ih =>
    funext t
    simp only [List.cons_append, show_, overlay]
    by_cases d : e.defines t
    · simp [d]
    · simp [d, ih, overlay]

/-- The row-history fold: an instance of `Logkeeper.Fold`. -/
def history : Logkeeper.Fold.Fold (Version V) (View V) where
  unit := fun _ => none
  op := overlay
  run := show_
  run_nil := rfl
  run_append := show_append

/-- A view restricted to the window `[from_, to_)`. -/
def within (from_ to_ : Int) (view : View V) : View V :=
  fun t => if from_ ≤ t ∧ t < to_ then view t else none

/-- The kept prefix defines every instant of the window. -/
def Covers (from_ to_ : Int) (kept : List (Version V)) : Prop :=
  ∀ t, from_ ≤ t → t < to_ → (show_ kept t).isSome

/-- An unread version could move the visible start only in the gap between the last known end and the window. -/
def canShift (lower window : Int) (ended : Option Int) : Prop :=
  ∃ t, ended.getD lower ≤ t ∧ t < window

/-- Only a put that starts before the window can have a start to refine. -/
def needsProbe (put : Bool) (lower window : Int) : Prop :=
  put = true ∧ canShift lower window none

theorem shift_gap (lower window : Int) (ended : Option Int) :
    canShift lower window ended ↔ ended.getD lower < window := by
  constructor
  · rintro ⟨t, bound, before⟩
    exact Int.lt_of_le_of_lt bound before
  · intro before
    exact ⟨ended.getD lower, Int.le_refl _, before⟩

/-- Clipping to a newer end can close a gap but cannot create one that the first probe skipped. -/
theorem probe_keeps_every_shift (put : Bool) (lower window : Int) (ended : Option Int)
    (clipped : lower ≤ ended.getD lower) :
    (needsProbe put lower window ∧ canShift lower window ended) ↔
      put = true ∧ canShift lower window ended := by
  constructor
  · exact fun h => ⟨h.1.1, h.2⟩
  · rintro ⟨shown, gap⟩
    refine ⟨⟨shown, (shift_gap _ _ _).mpr ?_⟩, gap⟩
    exact Int.lt_of_le_of_lt clipped ((shift_gap _ _ _).mp gap)

/-- The stop rule's law: once `kept` covers the window, the dropped tail folds
to the unit over it, whatever the tail holds. -/
theorem tail_is_unit_within (from_ to_ : Int) (kept dropped : List (Version V))
    (covers : Covers from_ to_ kept) :
    within from_ to_ ((history (V := V)).op ((history (V := V)).run kept) ((history (V := V)).run dropped)) =
      within from_ to_ ((history (V := V)).op ((history (V := V)).run kept) (history (V := V)).unit) := by
  funext t
  simp only [within, history, overlay]
  split
  · rename_i inside
    obtain ⟨v, hv⟩ := Option.isSome_iff_exists.mp (covers t inside.1 inside.2)
    simp [hv]
  · rfl

/-- A read over the window at cut `c`: if the newest-first prefix of the
history admitted at `c` covers the window, the read is the prefix's read, so
the older tail need not be read. -/
theorem stop_sound (c : Nat) (from_ to_ : Int) (s kept dropped : List (Version V))
    (split : s.filter (fun e => decide (e.at_ ≤ c)) = kept ++ dropped)
    (covers : Covers from_ to_ kept) :
    within from_ to_ ((history (V := V)).readCut Version.at_ c s) = within from_ to_ ((history (V := V)).run kept) := by
  unfold Logkeeper.Fold.Fold.readCut
  rw [split, (history (V := V)).run_append, tail_is_unit_within from_ to_ kept dropped covers]
  funext t
  simp [within, history, overlay]

/-- Project each nonempty candidate batch onto one key after staged
suppression. None is eviction, some may hold an everywhere-empty view.
The output counts point requests and preserves every nominated batch. -/
def spatialBatches (fresh : View V) : Option (View V) → List Bool → Nat × List (View V)
  | _, [] => (0, [])
  | _, false :: rest => spatialBatches fresh none rest
  | held, true :: rest =>
    let rows := held.getD fresh
    let tail := spatialBatches fresh (some rows) rest
    ((if held.isSome then 0 else 1) + tail.1, rows :: tail.2)

def spatialStarts : Bool → List Bool → Nat
  | _, [] => 0
  | _, false :: rest => spatialStarts false rest
  | prior, true :: rest => (if prior then 0 else 1) + spatialStarts true rest

theorem spatial_runs (fresh : View V) (batches : List Bool) (prior : Bool) :
    spatialBatches fresh (if prior then some fresh else none) batches =
      (spatialStarts prior batches, batches.filterMap (fun hit => if hit then some fresh else none)) := by
  induction batches generalizing prior with
  | nil => simp [spatialBatches, spatialStarts]
  | cons hit rest ih =>
    have cold := ih false
    have warm := ih true
    simp at cold warm
    cases hit <;> cases prior <;> simp [spatialBatches, spatialStarts, cold, warm]

/-- At one captured cut, every nominated batch sees the complete window,
including after eviction. A fully traversed history may have gaps. -/
theorem spatial_hydration (c : Nat) (lo hi : Int) (s kept dropped : List (Version V))
    (split : s.filter (fun e => decide (e.at_ ≤ c)) = kept ++ dropped)
    (settled : dropped = [] ∨ Covers lo hi kept) (batches : List Bool) :
    spatialBatches (within lo hi (show_ kept)) none batches =
      (spatialStarts false batches, batches.filterMap (fun hit =>
        if hit then some (within lo hi ((history (V := V)).readCut Version.at_ c s)) else none)) := by
  have exactView : within lo hi ((history (V := V)).readCut Version.at_ c s) =
      within lo hi (show_ kept) := by
    rcases settled with rfl | covers
    · unfold Logkeeper.Fold.Fold.readCut
      rw [split, List.append_nil]
      rfl
    · exact stop_sound c lo hi s kept dropped split covers
  rw [exactView]
  exact spatial_runs _ _ false

/-- Removing the consumed version from the held point cannot discard
any piece of a distinct version, including a split sibling. -/
theorem spatial_sibling {α : Type} (version : α → Nat) (used next : Nat)
    (different : next ≠ used) (pieces : List α) :
    ((pieces.filter (fun p => decide (version p ≠ used))).filter
      (fun p => decide (version p = next))) = pieces.filter (fun p => decide (version p = next)) := by
  rw [List.filter_filter]
  congr 1
  funext p
  by_cases eq : version p = next <;> simp [eq, different]

/-- The remaining gap between two covered runs closes when the next
older edit spans it. No visibility of the edit's image is required. -/
theorem stop_after_bridge (c : Nat) (lo a b hi : Int) (s newer dropped : List (Version V))
    (e : Version V) (split : s.filter (fun v => decide (v.at_ ≤ c)) = (newer ++ [e]) ++ dropped)
    (left : Covers lo a newer) (right : Covers b hi newer) (start : e.lo ≤ a) (finish : b ≤ e.hi) :
    within lo hi ((history (V := V)).readCut Version.at_ c s) =
      within lo hi ((history (V := V)).run (newer ++ [e])) := by
  apply stop_sound c lo hi s (newer ++ [e]) dropped split
  intro t lower upper
  rw [show_append]
  simp only [overlay, Option.isSome_or]
  by_cases before : t < a
  · simp [left t lower before]
  by_cases after : b ≤ t
  · simp [right t after upper]
  have inside : e.defines t = true := by
    have l : e.lo ≤ t := by omega
    have h : t < e.hi := by omega
    simp [Version.defines, l, h]
  simp [show_, inside]

/-- Count actual insertions and removals, starting from no runs.
Each changing edit absorbs touching live runs and inserts one. -/
inductive Repairs : Nat → Nat → Nat → Prop where
  | empty : Repairs 0 0 0
  | merge {live edits removed touched : Nat} :
      Repairs live edits removed → touched ≤ live →
      Repairs (live - touched + 1) (edits + 1) (removed + touched)

theorem absorbed_runs {live edits removed : Nat} (trace : Repairs live edits removed) :
    live + removed = edits := by
  induction trace with
  | empty => rfl
  | merge _ _ ih => omega

/-- An erase covers every window: the stop rule ends the history there. -/
theorem erase_covers (from_ to_ : Int) (newer : List (Version V)) (e : Version V) (erases : e.erases = true) :
    Covers from_ to_ (newer ++ [e]) := by
  intro t _ _
  rw [show_append]
  simp only [overlay, Option.isSome_or]
  simp [show_, Version.defines, erases]

/-! ## The closure law

A read need not walk a prefix. It shows, at each instant it reports, the
newest version defining that instant (`show_`), so keeping exactly those
versions, whatever else it drops, leaves every reported instant unchanged.
The read reports the instants of its window and, for each slice it returns,
that slice's extent and the instants just past its ends, which decide its
bounds; the reported region `R` is their union. `stop_sound` is the case
where the kept versions are a prefix covering the window. -/

/-- At one instant: keeping its newest definer keeps what the history shows there. -/
theorem show_filter (keep : Version V → Bool) (t : Int) :
    ∀ (h : List (Version V)), (∀ v, show_ h t = some v → keep v = true) →
      show_ (h.filter keep) t = show_ h t
  | [], _ => by simp [show_]
  | e :: rest, kept => by
    by_cases d : e.defines t
    · have ke : keep e = true := kept e (by simp [show_, d])
      simp [ke, show_, d]
    · have rest_kept : ∀ v, show_ rest t = some v → keep v = true := by
        intro v hv
        exact kept v (by simp [show_, d, hv])
      have ih := show_filter keep t rest rest_kept
      by_cases ke : keep e = true
      · simp [ke, show_, d, ih]
      · simp [ke, show_, d, ih]

/-- The closure law: keeping the newest definer of every instant of the region
`R` the read reports keeps the fold's view on `R`. -/
theorem closure_sound (R : Int → Prop) (keep : Version V → Bool) (h : List (Version V))
    (kept : ∀ t, R t → ∀ v, show_ h t = some v → keep v = true) :
    ∀ t, R t → (history (V := V)).run (h.filter keep) t = (history (V := V)).run h t := by
  intro t inside
  exact show_filter keep t h (kept t inside)

/-- The closure law at a cut: the read at `c` over `R` is the read of the
kept versions admitted at `c`. -/
theorem closure_sound_at (c : Nat) (R : Int → Prop) (keep : Version V → Bool) (s : List (Version V))
    (kept : ∀ t, R t → ∀ v, show_ (s.filter (fun e => decide (e.at_ ≤ c))) t = some v → keep v = true) :
    ∀ t, R t → (history (V := V)).run ((s.filter (fun e => decide (e.at_ ≤ c))).filter keep) t =
      (history (V := V)).readCut Version.at_ c s t := by
  intro t inside
  unfold Logkeeper.Fold.Fold.readCut
  exact closure_sound R keep _ kept t inside

/-! ## Primary observations at a fixed valid instant

The staged map replaces a whole key. A mapped vacancy, a non-covering
replacement and a hidden winner all suppress the committed version.
The system position survives projection, including a projected null. -/

def primaryAt {Cell : Type} (t : Int) (staged : Option (Option (Version V)))
    (visible : V → Bool) (pick : V → Option Cell) (committed : View V) :
    Option (Nat × Option Cell) := do
  let row ← staged.getD (committed t)
  if row.defines t && !row.erases && visible row.value then
    some (row.at_, pick row.value)
  else none

theorem primary_at_closure {Cell : Type} (c : Nat) (t : Int)
    (s : List (Version V)) (keep : Version V → Bool)
    (staged : Option (Option (Version V))) (visible : V → Bool) (pick : V → Option Cell)
    (kept : ∀ v, show_ (s.filter (fun e => decide (e.at_ ≤ c))) t = some v → keep v = true) :
    primaryAt t staged visible pick (show_ ((s.filter (fun e => decide (e.at_ ≤ c))).filter keep)) =
      primaryAt t staged visible pick ((history (V := V)).readCut Version.at_ c s) := by
  have same := show_filter keep t _ kept
  unfold primaryAt Logkeeper.Fold.Fold.readCut
  simp only [history, same]

theorem primary_staged_shadows {Cell : Type} (t : Int) (edit : Option (Version V))
    (visible : V → Bool) (pick : V → Option Cell) (left right : View V) :
    primaryAt t (some edit) visible pick left = primaryAt t (some edit) visible pick right := rfl

theorem primary_replacement_control :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let replacement : Version Nat := ⟨0, 10, false, 2, 8⟩
    let pick := fun _ : Nat => (none : Option Nat)
    primaryAt 5 none (· == 7) pick (show_ [replacement, old]) = none ∧
    primaryAt 5 none (· == 7) pick (show_ [old]) = some (1, none) ∧
    primaryAt 5 (some none) (· == 7) pick (show_ [old]) = none ∧
    primaryAt 5 none (· == 7) pick (show_ []) = none :=
  ⟨rfl, rfl, rfl, rfl⟩

/-! ## Page bounds: a section fold

A persisted page records its versions' valid bounds, the least start and the
greatest end (`KeyedPage.valid`, from the page's leaf statistics). The bounds
are a commuting fold (`Logkeeper.Fold.Fold.Commutes`), so the bounds of a key's
versions over any split into pages, hot or cold, are the join of the pages'
bounds (`read_split`), and a page whose bounds miss a range holds no version
meeting it. An erase is stored over all of valid time, so its page's bounds
meet every range. -/

/-- Valid bounds `(least start, greatest end)`, `none` for no version. -/
abbrev Bounds := Option (Int × Int)

def join : Bounds → Bounds → Bounds
  | none, b => b
  | some a, none => some a
  | some (l₁, u₁), some (l₂, u₂) => some (min l₁ l₂, max u₁ u₂)

def boundsOf : List (Version V) → Bounds
  | [] => none
  | e :: rest => join (some (e.lo, e.hi)) (boundsOf rest)

theorem join_assoc (a b c : Bounds) : join (join a b) c = join a (join b c) := by
  rcases a with _ | ⟨l₁, u₁⟩ <;> rcases b with _ | ⟨l₂, u₂⟩ <;> rcases c with _ | ⟨l₃, u₃⟩ <;>
    simp [join, Int.min_assoc, Int.max_assoc]

theorem join_comm (a b : Bounds) : join a b = join b a := by
  rcases a with _ | ⟨l₁, u₁⟩ <;> rcases b with _ | ⟨l₂, u₂⟩ <;> simp [join, Int.min_comm, Int.max_comm]

theorem join_combines : RTDB.Algebra.Combines (none : Bounds) join :=
  ⟨fun a => by cases a <;> rfl, fun a => by cases a <;> rfl, join_assoc⟩

theorem boundsOf_append (p q : List (Version V)) : boundsOf (p ++ q) = join (boundsOf p) (boundsOf q) :=
  RTDB.Algebra.parts_join (of := fun e : Version V => some (e.lo, e.hi)) join_combines ⟨rfl, fun _ _ => rfl⟩ p q

/-- The page-bounds fold: an instance of `Logkeeper.Fold`. -/
def pageBounds : Logkeeper.Fold.Fold (Version V) Bounds where
  unit := none
  op := join
  run := boundsOf
  run_nil := rfl
  run_append := boundsOf_append

theorem pageBounds_commutes : (pageBounds (V := V)).Commutes := by
  intro p q
  exact join_comm _ _

/-- A key's bounds over pages split any way are the join of the parts' bounds. -/
theorem bounds_split {versions pages₁ pages₂ : List (Version V)} (split : versions.Perm (pages₁ ++ pages₂)) :
    boundsOf versions = join (boundsOf pages₁) (boundsOf pages₂) :=
  (pageBounds (V := V)).read_split pageBounds_commutes split

/-- Every version of a page lies within the page's bounds. -/
theorem bounds_contain : ∀ (page : List (Version V)) (e : Version V), e ∈ page →
    ∃ l u, boundsOf page = some (l, u) ∧ l ≤ e.lo ∧ e.hi ≤ u
  | [], _, mem => by cases mem
  | head :: rest, e, mem => by
    rcases List.mem_cons.mp mem with rfl | inRest
    · cases hr : boundsOf rest with
      | none => exact ⟨e.lo, e.hi, by simp [boundsOf, join, hr]⟩
      | some lu => exact ⟨min e.lo lu.1, max e.hi lu.2, by simp [boundsOf, join, hr], by omega, by omega⟩
    · obtain ⟨l, u, hr, hl, hu⟩ := bounds_contain rest e inRest
      exact ⟨min head.lo l, max head.hi u, by simp [boundsOf, join, hr], by omega, by omega⟩

/-- A page whose bounds miss `[a, b)` holds no version, other than an erase,
defining an instant of it: the read skips the page. -/
theorem bounds_prune (page : List (Version V)) (a b : Int)
    (miss : ∀ l u, boundsOf page = some (l, u) → b ≤ l ∨ u ≤ a) :
    ∀ e ∈ page, e.erases = false → ∀ t, a ≤ t → t < b → e.defines t = false := by
  intro e mem plain t lower upper
  obtain ⟨l, u, hb, hl, hu⟩ := bounds_contain page e mem
  have side := miss l u hb
  simp [Version.defines, plain]
  omega

end RTDB.Read.VisibleWindow
