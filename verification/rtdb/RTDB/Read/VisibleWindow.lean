import Logkeeper.Fold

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
restricted to `W`. The stop rule (`rtdb_typed::changes::HistoryWindow`, used by
the embedded `visible_history` and the hosted `VisibleHistory::settle`) keeps
the newest versions until they define every instant of `W`, or until an erase,
and drops the older tail. `stop_sound` is the law it rests on: once the kept
prefix covers `W`, the dropped tail reads as the fold's unit over `W`, so the
read is the kept prefix's read. Every newer version is kept, also one outside
`W`, so each kept version shows its exact valid bounds.

`closure_sound` generalizes it: a read may keep any versions, prefix or
not, as long as it keeps the newest definer of every instant it reports.

The Rust oracles are `the_needed_prefix_shows_what_the_whole_history_shows_in_the_window`
and `the_window_closure_reports_what_the_whole_history_reports` in
`rust/crates/typed/src/changes.rs`.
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

end RTDB.Read.VisibleWindow
