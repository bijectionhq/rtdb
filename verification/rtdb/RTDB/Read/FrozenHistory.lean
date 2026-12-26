import RTDB.Read.CutView
import RTDB.Read.VisibleWindow

set_option autoImplicit false

/-!
Independent typed-memory export, projected to one row, one series key and
authenticated answer handles. Positions here are database versions, never WAL
offsets. Hold names identify already admitted position-bearing pins. Expiration
and settlement precede capture, with no new clock sample during collection.
-/
namespace RTDB.Read.FrozenHistory

open VisibleWindow

structure Pins where
  floor : Nat
  head : Nat
  holds : List (Nat × Nat)
  reaction : Option Nat

/-- FrozenPins.floor includes every stored after, even without a fresh clock witness. -/
def Pins.frozenFloor (p : Pins) : Nat :=
  max p.floor (((p.holds.map Prod.snd) ++ p.reaction.toList).foldr min p.head)

/-- Retention.collection_floor also sees live linked children. Requested position is head. -/
def Pins.liveFloor (p : Pins) (forks : List Nat) : Nat :=
  max p.floor (((p.holds.map Prod.snd) ++ forks).foldr min
    (min (p.reaction.getD p.head) p.head))

theorem independent_floor (p : Pins) : p.liveFloor [] = p.frozenFloor := by
  unfold Pins.liveFloor Pins.frozenFloor
  rw [List.foldr_append, List.foldr_append]
  cases p.reaction <;> simp

/-- The shared Rust fold seeds with the requested cut capped by the reaction.
The former live reduction first took the minimum of all feed and fork positions. -/
def Pins.collectThrough (p : Pins) (forks : List Nat) (request : Nat) : Nat :=
  max p.floor (((p.holds.map Prod.snd) ++ forks).foldl min
    (min request (p.reaction.getD request)))

private theorem reduce_min (xs : List Nat) (seed : Nat) :
    xs.foldl min seed = xs.foldr min seed := by
  induction xs generalizing seed with
  | nil => rfl
  | cons a xs ih =>
    rw [List.foldl_cons, List.foldr_cons, ← ih seed]
    suffices ∀ ys : List Nat, ∀ b : Nat, ys.foldl min (min b a) = min a (ys.foldl min b) from
      this xs seed
    intro ys
    induction ys with
    | nil => intro b; simp [Nat.min_comm]
    | cons c ys rest =>
      intro b
      simp only [List.foldl_cons]
      rw [show min (min b a) c = min (min b c) a by omega, rest]

theorem live_collection (p : Pins) (forks : List Nat) (request : Nat) :
    p.collectThrough forks request = { p with head := request }.liveFloor forks := by
  unfold Pins.collectThrough Pins.liveFloor
  rw [reduce_min, Nat.min_comm request]

theorem frozen_collection (p : Pins) : p.collectThrough [] p.head = p.frozenFloor :=
  (live_collection p [] p.head).trans (independent_floor p)

private theorem blocker (xs : List Nat) (head c : Nat) :
    xs.foldr min head ≤ c ↔ head ≤ c ∨ ∃ x ∈ xs, x ≤ c := by
  induction xs with
  | nil => simp
  | cons a xs ih =>
    have step : min a (xs.foldr min head) ≤ c ↔ a ≤ c ∨ xs.foldr min head ≤ c := by omega
    rw [List.foldr_cons, step, ih]
    constructor
    · rintro (ha | hh | ⟨x, hx, hc⟩)
      · exact .inr ⟨a, List.mem_cons_self .., ha⟩
      · exact .inl hh
      · exact .inr ⟨x, List.mem_cons_of_mem _ hx, hc⟩
    · rintro (hh | ⟨x, hx, hc⟩)
      · exact .inr (.inl hh)
      rcases List.mem_cons.mp hx with rfl | rest
      · exact .inl hc
      · exact .inr (.inr ⟨x, rest, hc⟩)

theorem floor_bounds (p : Pins) (legal : p.floor ≤ p.head) :
    p.floor ≤ p.frozenFloor ∧ p.frozenFloor ≤ p.head := by
  refine ⟨Nat.le_max_left _ _, Nat.max_le.mpr ⟨legal, ?_⟩⟩
  exact (blocker _ _ _).mpr (.inl (Nat.le_refl _))

/-- Exact supported interval for a legal request, including requests below
the existing floor. A blocker never resurrects an already retired cut. -/
theorem collection_interval (p : Pins) (forks : List Nat) (request c : Nat) :
    (p.collectThrough forks request ≤ c ∧ c ≤ p.head) ↔
      p.floor ≤ c ∧ c ≤ p.head ∧ (request ≤ c ∨ p.reaction.getD request ≤ c ∨
        ∃ x ∈ p.holds.map Prod.snd ++ forks, x ≤ c) := by
  rw [Pins.collectThrough, reduce_min, Nat.max_le, blocker]
  have h : min request (p.reaction.getD request) ≤ c ↔
      request ≤ c ∨ p.reaction.getD request ≤ c := by omega
  rw [h, or_assoc, and_assoc]
  exact and_congr Iff.rfl and_comm

/-- Above the old floor a cut survives exactly when some blocker is at
or below it, or it is the head. -/
theorem kept_iff (p : Pins) (c : Nat) (old : p.floor ≤ c) :
    p.frozenFloor ≤ c ↔ p.head ≤ c ∨
      ∃ x ∈ p.holds.map Prod.snd ++ p.reaction.toList, x ≤ c := by
  simp only [Pins.frozenFloor, Nat.max_le, old, true_and, blocker]

structure Cell where
  unit : Nat
  value : Nat

structure Slice where
  rows : List (Version Cell)
  samples : List (Int × Cell)
  recorded : Option Int

structure Claim where
  units : List Nat
  body : Nat

structure Image where
  pins : Pins
  restores : List (Nat × Nat)
  closed : List Nat
  history : Nat → Option Slice
  claims : Nat → Nat → Option Claim

/-- One immutable projection of retained states and answer handles.
A row in the state at c may itself have been written below the new floor. -/
def Image.collect (s : Image) (f : Nat) : Image :=
  { s with
    pins := { s.pins with floor := f }
    history := fun c => if f ≤ c ∧ c ≤ s.pins.head then s.history c else none
    claims := fun c => if f ≤ c ∧ c ≤ s.pins.head then s.claims c else fun _ => none }

def Image.freeze (s : Image) := s.collect s.pins.frozenFloor
def Image.reclaim (s : Image) (forks : List Nat) := s.collect (s.pins.liveFloor forks)

/-- Live position-bearing pin only. None excludes absent/closed tokens
(including the separate tombstone path) and inadmissible control cuts.
The caller supplies a live authorized name at this witnessed lower bound. -/
def Image.release (s : Image) (name : Nat) (time : Int) : Option Image := do
  let state ← s.history s.pins.head
  let next := s.pins.head + 1
  if s.pins.holds.any (fun h => h.1 == name) && decide (next < 2^64) &&
      state.recorded.all (fun last => decide (last < time)) then
    some { s with
      pins := { s.pins with head := next, holds := s.pins.holds.filter (fun h => h.1 != name) }
      history := fun c => if c = next then some { state with recorded := some time } else s.history c }
  else none

theorem same_capture (s : Image) : s.freeze = s.reclaim [] := by
  rw [Image.reclaim, independent_floor, Image.freeze]

/-- No equality of discarded cuts or of lapsed handles is required.
The same pins are needed here because later releases are observable. -/
theorem retained_only (s t : Image) (pins : s.pins = t.pins)
    (links : s.restores = t.restores) (ledger : s.closed = t.closed)
    (rows : ∀ c, s.pins.frozenFloor ≤ c ∧ c ≤ s.pins.head → s.history c = t.history c)
    (held : ∀ c, s.pins.frozenFloor ≤ c ∧ c ≤ s.pins.head → s.claims c = t.claims c) :
    s.freeze = t.reclaim [] := by
  rw [← same_capture t]
  have hist : s.freeze.history = t.freeze.history := by
    funext c
    simp only [Image.freeze, Image.collect, ← pins]
    split
    · exact rows c ‹_›
    · rfl
  have claims : s.freeze.claims = t.freeze.claims := by
    funext c
    simp only [Image.freeze, Image.collect, ← pins]
    split
    · exact held c ‹_›
    · rfl
  change Image.mk s.freeze.pins s.restores s.closed s.freeze.history s.freeze.claims = _
  rw [hist, claims, links, ledger]
  have samePins : s.freeze.pins = t.freeze.pins := by
    simp only [Image.freeze, Image.collect, pins]
  rw [samePins] <;> rfl

inductive Result (α : Type) where
  | undone
  | retired
  | ahead
  | unavailable
  | answer (a : α)
  deriving DecidableEq

def Image.undone (s : Image) (c : Nat) : Bool :=
  s.restores.any fun link => decide (link.1 < c ∧ c < link.2)

/-- Exact admission precedes opening coverage. Refusal context is projected
to its kind. An unavailable state is never an empty row. -/
def Image.read {α : Type} (s : Image) (c : Nat) (ask : Slice → List Nat → α) : Result α :=
  if s.undone c then .undone else
  match CutView.select s.pins.floor s.pins.head c with
  | .retired => .retired
  | .ahead => .ahead
  | .admitted =>
    match s.history c with
    | none => .unavailable
    | some slice => .answer (ask slice s.closed)

theorem head_read {α : Type} (s : Image) (legal : s.pins.floor ≤ s.pins.head)
    (survives : s.undone s.pins.head = false) (slice : Slice)
    (present : s.history s.pins.head = some slice) (ask : Slice → List Nat → α) :
    s.freeze.read s.pins.head ask = .answer (ask slice s.closed) := by
  have kept := (floor_bounds s.pins legal).2
  have selected : CutView.select s.freeze.pins.floor s.freeze.pins.head s.pins.head = .admitted :=
    (CutView.select_admitted_iff ..).mpr ⟨kept, Nat.le_refl _⟩
  have h : s.freeze.undone s.pins.head = false := survives
  have found : s.freeze.history s.pins.head = some slice := by
    simp [Image.freeze, Image.collect, kept, present]
  simp only [Image.read, h, Bool.false_eq_true, ite_false, selected, found] <;> rfl

theorem before_iff {α : Type} (s : Image) (legal : s.pins.floor ≤ s.pins.head)
    (c : Nat) (ask : Slice → List Nat → α) :
    s.read c ask ≠ s.freeze.read c ask ↔
      s.undone c = false ∧ s.pins.floor ≤ c ∧ c < s.pins.frozenFloor := by
  obtain ⟨raised, bounded⟩ := floor_bounds s.pins legal
  cases h : s.undone c with
  | true =>
    have u : s.freeze.undone c = true := h
    simp [Image.read, h, u]
  | false =>
    have u : s.freeze.undone c = false := h
    simp only [Image.read, h, u, Bool.false_eq_true, ite_false, true_and]
    by_cases old : c < s.pins.floor
    · have below : c < s.pins.frozenFloor := by omega
      simp [Image.freeze, Image.collect, CutView.select, CutView.retired, old, below,
        Nat.not_le.mpr old]
    by_cases dropped : c < s.pins.frozenFloor
    · have within : c ≤ s.pins.head := by omega
      have prior : s.pins.floor ≤ c := by omega
      cases s.history c <;>
        simp [Image.freeze, Image.collect, CutView.select, CutView.retired, CutView.ahead,
          old, dropped, prior, Nat.not_lt.mpr within]
    · have keep : s.pins.frozenFloor ≤ c := by omega
      by_cases ahead : s.pins.head < c
      · simp [Image.freeze, Image.collect, CutView.select, CutView.retired, CutView.ahead,
          old, dropped, ahead]
      · simp [Image.freeze, Image.collect, CutView.select, CutView.retired, CutView.ahead,
          old, dropped, keep, ahead, Nat.le_of_not_gt ahead]

/-- One already authenticated handle and matching recipe, under the
unit-only erasure check of MemoryDatabase.open_recorded_answer. -/
def Image.redeem (s : Image) (c key : Nat) : Option Nat :=
  match s.read c (fun _ closed => closed) with
  | .answer closed => do
    let claim ← s.claims c key
    if claim.units.any (fun unit => closed.contains unit) then none else some claim.body
  | _ => none

/-- Opening a previously usable handle after export requires precisely the
new history bound. The original success already discharges coverage, restore
and unit checks at the same captured ledger. -/
theorem redeem_retained (s : Image) (c key body : Nat)
    (opened : s.redeem c key = some body) :
    s.freeze.redeem c key = some body ↔ s.pins.frozenFloor ≤ c := by
  have basis : s.undone c = false ∧
      CutView.select s.pins.floor s.pins.head c = .admitted := by
    cases u : s.undone c <;> cases v : CutView.select s.pins.floor s.pins.head c <;>
      simp [Image.redeem, Image.read, u, v] at opened ⊢
  obtain ⟨prior, upper⟩ := (CutView.select_admitted_iff ..).mp basis.2
  have survives : s.freeze.undone c = false := basis.1
  by_cases kept : s.pins.frozenFloor ≤ c
  · have readEq : s.read c (fun _ closed => closed) = s.freeze.read c (fun _ closed => closed) := by
      apply Classical.byContradiction
      intro different
      exact Nat.not_lt.mpr kept
        ((before_iff s (Nat.le_trans prior upper) c (fun _ closed => closed)).mp different).2.2
    have same : s.freeze.claims c = s.claims c := by
      simp [Image.freeze, Image.collect, kept, upper]
    unfold Image.redeem at opened ⊢
    rw [← readEq, same]
    exact ⟨fun _ => kept, fun _ => opened⟩
  · have retired : CutView.select s.freeze.pins.floor s.freeze.pins.head c = .retired :=
      (CutView.select_retired_iff ..).mpr (Nat.lt_of_not_ge kept)
    simp [Image.redeem, Image.read, survives, retired, kept]

def primary (valid : Int) (slice : Slice) (closed : List Nat) :=
  primaryAt valid none (fun x : Cell => !(closed.contains x.unit)) (fun x => some x.value)
    (show_ slice.rows)

/-- Within a retained state the valid-time winner suffices. Masking that
winner never uncovers an older row. -/
theorem primary_kept (valid : Int) (slice : Slice) (closed : List Nat)
    (keep : Version Cell → Bool)
    (winner : ∀ v, show_ slice.rows valid = some v → keep v = true) :
    primary valid { slice with rows := slice.rows.filter keep } closed =
      primary valid slice closed := by
  simp only [primary, primaryAt, Option.getD, show_filter keep valid slice.rows winner]

/- A resolved overlap is one contiguous run. Timeline.probe retains
the union of these runs. Its rank at a probe start counts the retained
prefix. No other probe may change the slice read back at that rank. -/
private theorem keep_run {α : Type} (keep : α → Bool) (run : List α)
    (all : ∀ a ∈ run, keep a = true) : run.filter keep = run := by
  induction run with
  | nil => rfl
  | cons a rest ih =>
    have head := all a (by simp)
    have tail := ih (fun x hx => all x (by simp [hx]))
    simp [head, tail]

theorem probe_compact_rank {α : Type} (keep : α → Bool) (prior run later : List α)
    (covered : ∀ a ∈ run, keep a = true) :
    ((((prior ++ run ++ later).filter keep).drop (prior.filter keep).length).take run.length) = run := by
  rw [List.filter_append, List.filter_append, keep_run keep run covered, List.append_assoc,
    List.drop_left' rfl, List.take_left' rfl]

/-- At each offset, the furthest end among ranges that have started
already determines membership in the union, even with repeated probes. -/
def probeReach (i : Nat) : List (Nat × Nat) → Nat
  | [] => 0
  | (first, stop) :: rest => max (if first ≤ i then stop else 0) (probeReach i rest)

theorem probe_reach_iff (i : Nat) (ranges : List (Nat × Nat)) :
    i < probeReach i ranges ↔ ∃ r ∈ ranges, r.1 ≤ i ∧ i < r.2 := by
  induction ranges with
  | nil => simp [probeReach]
  | cons r rest ih =>
    obtain ⟨first, stop⟩ := r
    have chooseEnd (a b : Nat) : i < max a b ↔ i < a ∨ i < b := by
      rw [Nat.max_def]
      split <;> omega
    rw [probeReach, chooseEnd, ih]
    by_cases h : first ≤ i <;> simp [h]

inductive Direction where
  | backward
  | forward
  | nearest
  deriving DecidableEq

abbrev Sample := Int × Nat

/-- Per-key candidate pair of `query/src/temporal_join.rs`. The input is the nondecreasing
run after authorization. Forward alone stops before equal timestamps. -/
def neighbors (d : Direction) (t : Int) (xs : List Sample) : Option Sample × Option Sample :=
  let consumed := fun x : Sample => decide (x.1 < t ∨ (d ≠ .forward ∧ x.1 = t))
  ((xs.takeWhile consumed).getLast?, (xs.dropWhile consumed).head?)

def choose (d : Direction) (t : Int) (limit : Option Nat)
    (pair : Option Sample × Option Sample) : Option Sample :=
  let distance := fun x : Sample => (t - x.1).natAbs
  let candidate := match d, pair.1, pair.2 with
    | .backward, a, _ => a
    | .forward, _, b => b
    | .nearest, some a, some b => if distance b < distance a then some b else some a
    | .nearest, some a, none => some a
    | .nearest, none, b => b
  candidate.filter fun x => limit.all (fun n => decide (distance x ≤ n))

def admittedSamples (slice : Slice) (closed : List Nat) : List Sample :=
  slice.samples.filterMap fun x =>
    if closed.contains x.2.unit then none else some (x.1, x.2.value)

def asof (d : Direction) (t : Int) (limit : Option Nat) (slice : Slice) (closed : List Nat) :=
  choose d t limit (neighbors d t (admittedSamples slice closed))

/-- The selected cut need only preserve the two adjacent candidates for
this probe, even when older samples differ. -/
theorem asof_neighbors (s t : Image) (c : Nat) (d : Direction) (instant : Int)
    (a b : Slice) (hs : s.freeze.history c = some a) (ht : t.history c = some b)
    (left : CutView.select s.pins.frozenFloor s.pins.head c = .admitted)
    (right : CutView.select t.pins.floor t.pins.head c = .admitted)
    (ls : s.undone c = false) (lt : t.undone c = false)
    (near : neighbors d instant (admittedSamples a s.closed) =
      neighbors d instant (admittedSamples b t.closed)) (limit : Option Nat) :
    s.freeze.read c (asof d instant limit) = t.read c (asof d instant limit) := by
  have selected : CutView.select s.freeze.pins.floor s.freeze.pins.head c = .admitted := left
  have survives : s.freeze.undone c = false := ls
  simp only [Image.read, survives, lt, Bool.false_eq_true, ite_false, selected, right, hs, ht]
  exact congrArg (fun pair => Result.answer (choose d instant limit pair)) near

/-- After a common release, another independent collection and another
question use the residual register. No second agreement premise is needed. -/
theorem after_release (s : Image) (name c key : Nat) (time valid : Int)
    (d : Direction) (instant : Int) (limit : Option Nat) :
    let a := (s.freeze.release name time).map Image.freeze
    let b := ((s.reclaim []).release name time).map (fun r => r.reclaim [])
    a.map (fun r => r.read c (primary valid)) = b.map (fun r => r.read c (primary valid)) ∧
    a.map (fun r => r.read c (asof d instant limit)) = b.map (fun r => r.read c (asof d instant limit)) ∧
    a.map (fun r => r.redeem c key) = b.map (fun r => r.redeem c key) := by
  dsimp only
  have same : Image.freeze = fun r => r.reclaim [] := funext same_capture
  rw [same_capture s, same]
  exact ⟨rfl, rfl, rfl⟩

namespace Controls

private def held (extra : List (Nat × Nat)) : Image where
  pins := ⟨42, 47, (1, 42) :: extra, none⟩
  restores := []
  closed := []
  history := fun c => if 42 ≤ c ∧ c ≤ 47 then
    some ⟨[⟨0, 10, false, 42, ⟨8, 42⟩⟩], [(0, ⟨8, 42⟩), (10, ⟨9, 43⟩)], some (175 + Int.ofNat c)⟩
    else none
  claims := fun c key => if c = 42 ∧ key = 7 then some ⟨[8], 42⟩ else none

/-- Equal first read and claim, distinct second read and claim.
The release publishes control 48 and the row written at 42 still wins there. -/
theorem release_separates :
    let a := (held []).freeze
    let b := (held [(2, 42)]).freeze
    let x := (a.release 1 223).map Image.freeze
    let y := (b.release 1 223).map Image.freeze
    a.pins.floor = b.pins.floor ∧
    a.read 42 (primary 0) = b.read 42 (primary 0) ∧
    a.redeem 42 7 = b.redeem 42 7 ∧
    x.map (fun r => r.read 42 (primary 0)) = some .retired ∧
    y.map (fun r => r.read 42 (primary 0)) = some (.answer (some (42, some 42))) ∧
    x.map (fun r => r.redeem 42 7) = some none ∧ y.map (fun r => r.redeem 42 7) = some (some 42) ∧
    x.map (fun r => r.read 48 (fun slice _ => slice.recorded)) = some (.answer (some 223)) ∧
    x.map (fun r => r.read 48 (primary 0)) = some (.answer (some (42, some 42))) ∧
    x.map (fun r => r.read 48 (primary 10)) = some (.answer none) ∧
    (a.release 1 222).isNone = true := by
  decide

theorem ledger_separates :
    let a := (held []).freeze
    let b := { a with closed := [8] }
    a.read 42 (primary 0) = .answer (some (42, some 42)) ∧
    b.read 42 (primary 0) = .answer none ∧
    a.redeem 42 7 = some 42 ∧ b.redeem 42 7 = none ∧
    a.read 42 (asof .nearest 5 (some 5)) = .answer (some (0, 42)) ∧
    b.read 42 (asof .nearest 5 (some 5)) = .answer (some (10, 43)) ∧
    b.read 42 (asof .nearest 5 (some 4)) = .answer none := by
  decide

theorem equal_times :
    let xs : List Sample := [(5, 1), (5, 2)]
    choose .forward 5 (some 0) (neighbors .forward 5 xs) = some (5, 1) ∧
    choose .backward 5 (some 0) (neighbors .backward 5 xs) = some (5, 2) ∧
    choose .nearest 5 (some 0) (neighbors .nearest 5 xs) = some (5, 2) := by
  decide

theorem other_blockers :
    let p : Pins := ⟨42, 47, [], some 45⟩
    p.frozenFloor = 45 ∧ p.liveFloor [43] = 43 ∧
    { p with reaction := none }.frozenFloor = 47 := by
  decide

end Controls
end RTDB.Read.FrozenHistory
