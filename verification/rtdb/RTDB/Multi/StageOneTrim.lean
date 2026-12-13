import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §8 "Trim, stage 1" (V5, CONVERGENCE R2.1 "Stage-1 trim and forced flush"): the trim of home's shared log keeps
every shard's replay, and the log above the trim point stays within `2U` and the frames since the last flush.

`replay_start(s)` is the log position after shard `s`'s root `through` while `s` has a frame above it, and the log tail
otherwise; `trim_point` is the least `replay_start` over the shards, at most the tail.
(a) Every frame a shard's replay reads from its root (a frame of the shard above its root) lies at or above the trim
point, so trimming below it removes none (`no_frame_a_replay_reads_lies_below_the_trim_point`); and every such frame
lies at or above every earlier trim point whatever is appended, rooted or trimmed since
(`every_frame_a_replay_reads_lies_above_every_earlier_trim_point`): a shard's replay start falls below an earlier trim
point only over positions that hold none of its frames.
(b) `must_flush` names every shard whose own frames above its root exceed `U`, and the laggard while the log above the
trim point holds at least `2U`; the laggard is the shard whose replay start is the trim point, below the tail, and past
`2U` (with `U > 0`) one exists.
(c) `admit` always admits home and the laggard, admits every shard below `2U`, and refuses any other shard at or past
`2U`; a refused batch's versions are released (`gateSubmit`), so they are holes (V5).
(d) A ledger every named shard has been flushed for (`must_flush` empty) holds less than `2U` above its trim point;
trimmed, then given any frames with no flush, the log above the trim point stays below `2U` plus those frames' bytes,
so below `2U` plus one frame when one lands before the next flush. A flush roots its shard at the tail, leaving it idle.
(e) At N = 1 the ledger is not built (`shells/stage-one-trim.json`).

Production correspondence (`shells/stage-one-trim.json`): `rust/crates/shard/src/owner/flush.rs`
`TrimLedger::{rooted, appended, own_bytes, replay_start, trim_point, above, laggard, must_flush, admit, trim}`,
`TrimGate::submit` (the release before the refusal), `TrimGate::enforce`.

The ledger is `TrimLedger`: a frame entry is a batch's bytes at its last frame's log position, as `TrimGate::submit`
enters it. `shards` is the root map's keys in key order, so `laggard`'s first shard at the least replay start is
`min_by_key((replay_start, shard))`.
-/

namespace RTDB.Multi.StageOneTrim

structure Entry where
  lsn : Nat
  shard : Nat
  bytes : Nat
  deriving DecidableEq, Repr

def sumBytes : List Entry → Nat
  | [] => 0
  | f :: rest => f.bytes + sumBytes rest

/-- The least of `g` over `l`, starting from `init`. -/
def minOver (g : Nat → Nat) (init : Nat) : List Nat → Nat
  | [] => init
  | s :: rest => min (g s) (minOver g init rest)

structure Ledger where
  u : Nat
  tail : Nat
  shards : List Nat
  root : Nat → Nat
  frames : List Entry

namespace Ledger

/-- A frame of `s` above `s`'s root: one `s`'s replay from its root reads. -/
def aboveRoot (L : Ledger) (s : Nat) (f : Entry) : Bool := decide (f.shard = s) && decide (L.root s < f.lsn)

def hasAbove (L : Ledger) (s : Nat) : Bool := L.frames.any (L.aboveRoot s)

def replayStart (L : Ledger) (s : Nat) : Nat := if L.hasAbove s = true then L.root s + 1 else L.tail

def trimPoint (L : Ledger) : Nat := minOver L.replayStart L.tail L.shards

def above (L : Ledger) : Nat := sumBytes (L.frames.filter (fun f => decide (L.trimPoint ≤ f.lsn)))

def ownBytes (L : Ledger) (s : Nat) : Nat := sumBytes (L.frames.filter (L.aboveRoot s))

def laggard (L : Ledger) : Option Nat :=
  L.shards.find? (fun s => decide (L.replayStart s < L.tail) && decide (L.replayStart s = L.trimPoint))

def mustFlush (L : Ledger) : List Nat :=
  L.shards.filter (fun s => decide (L.u < L.ownBytes s) || (decide (2 * L.u ≤ L.above) && decide (L.laggard = some s)))

/-- `TrimLedger::admit`: home always, every shard below `2U`, the laggard always. -/
def admits (L : Ledger) (s : Nat) : Bool :=
  decide (s = 0) || decide (L.above < 2 * L.u) || decide (L.laggard = some s)

/-- `TrimLedger::rooted`: a root never moves back. -/
def rooted (L : Ledger) (s through : Nat) : Ledger :=
  { L with
    shards := if s ∈ L.shards then L.shards else L.shards ++ [s],
    root := fun x => if x = s then (if s ∈ L.shards then max (L.root s) through else through) else L.root x }

/-- `TrimLedger::appended`: a shard with no root replays from its entry. -/
def appended (L : Ledger) (s lsn bytes : Nat) : Ledger :=
  { L with
    shards := if s ∈ L.shards then L.shards else L.shards ++ [s],
    root := fun x => if x = s ∧ s ∉ L.shards then lsn - 1 else L.root x,
    frames := L.frames ++ [⟨lsn, s, bytes⟩],
    tail := max L.tail (lsn + 1) }

/-- `TrimLedger::trim`: forgets every frame below the trim point. -/
def trim (L : Ledger) : Ledger := { L with frames := L.frames.filter (fun f => decide (L.trimPoint ≤ f.lsn)) }

def sumAll (L : Ledger) : Nat := sumBytes L.frames

/-- Every frame's shard has a root entry, and every frame lies below the tail. -/
def WF (L : Ledger) : Prop := ∀ f ∈ L.frames, f.shard ∈ L.shards ∧ f.lsn < L.tail

/-- Every frame below the trim point is forgotten. -/
def Trimmed (L : Ledger) : Prop := ∀ f ∈ L.frames, L.trimPoint ≤ f.lsn

/-- `T` is at most the tail and at most every frame a replay reads. -/
def Reads (T : Nat) (L : Ledger) : Prop := T ≤ L.tail ∧ ∀ f ∈ L.frames, L.root f.shard < f.lsn → T ≤ f.lsn

end Ledger

open Ledger

/-! ## Sums and minima -/

theorem sumBytes_append (a b : List Entry) : sumBytes (a ++ b) = sumBytes a + sumBytes b := by
  induction a with
  | nil => simp [sumBytes]
  | cons f rest ih =>
    simp only [List.cons_append, sumBytes, ih]
    omega

theorem sumBytes_filter_le (p : Entry → Bool) : ∀ (l : List Entry), sumBytes (l.filter p) ≤ sumBytes l
  | [] => by simp [sumBytes]
  | f :: rest => by
    have ih := sumBytes_filter_le p rest
    by_cases h : p f = true
    · rw [List.filter_cons_of_pos h]
      simp only [sumBytes]
      omega
    · rw [List.filter_cons_of_neg h]
      simp only [sumBytes]
      omega

theorem sumBytes_filter_of_all (p : Entry → Bool) :
    ∀ (l : List Entry), (∀ f ∈ l, p f = true) → sumBytes (l.filter p) = sumBytes l
  | [] => fun _ => rfl
  | f :: rest => fun h => by
    rw [List.filter_cons_of_pos (h f (by simp))]
    simp only [sumBytes]
    rw [sumBytes_filter_of_all p rest (fun g hg => h g (by simp [hg]))]

theorem sumBytes_filter_none (p : Entry → Bool) :
    ∀ (l : List Entry), (∀ f ∈ l, p f = false) → sumBytes (l.filter p) = 0
  | [] => fun _ => rfl
  | f :: rest => fun h => by
    have n : ¬ p f = true := by
      rw [h f (by simp)]
      exact Bool.false_ne_true
    rw [List.filter_cons_of_neg n]
    exact sumBytes_filter_none p rest (fun g hg => h g (by simp [hg]))

theorem exists_of_sumBytes_pos : ∀ (l : List Entry), 0 < sumBytes l → ∃ f, f ∈ l
  | [] => fun h => by simp [sumBytes] at h
  | f :: _ => fun _ => ⟨f, by simp⟩

theorem minOver_le_init (g : Nat → Nat) (init : Nat) : ∀ (l : List Nat), minOver g init l ≤ init
  | [] => Nat.le_refl _
  | s :: rest => by
    have ih := minOver_le_init g init rest
    show min (g s) (minOver g init rest) ≤ init
    omega

theorem minOver_le (g : Nat → Nat) (init : Nat) : ∀ (l : List Nat) (s : Nat), s ∈ l → minOver g init l ≤ g s
  | [] => fun s h => by cases h
  | x :: rest => fun s h => by
    show min (g x) (minOver g init rest) ≤ g s
    rcases List.mem_cons.mp h with e | m
    · rw [e]
      omega
    · have ih := minOver_le g init rest s m
      omega

theorem minOver_attained (g : Nat → Nat) (init : Nat) :
    ∀ (l : List Nat), minOver g init l = init ∨ ∃ s ∈ l, g s = minOver g init l := by
  intro l
  induction l with
  | nil => exact Or.inl rfl
  | cons s rest ih =>
    show min (g s) (minOver g init rest) = init ∨ ∃ x ∈ s :: rest, g x = min (g s) (minOver g init rest)
    by_cases h : g s ≤ minOver g init rest
    · right
      exact ⟨s, by simp, (Nat.min_eq_left h).symm⟩
    · have e : min (g s) (minOver g init rest) = minOver g init rest := Nat.min_eq_right (by omega)
      rw [e]
      rcases ih with ih | ⟨x, hx, hgx⟩
      · exact Or.inl ih
      · exact Or.inr ⟨x, by simp [hx], hgx⟩

/-! ## (a) Trimming below the trim point removes no frame a replay reads -/

theorem the_trim_point_is_at_most_the_tail (L : Ledger) : L.trimPoint ≤ L.tail := minOver_le_init _ _ _

theorem no_frame_a_replay_reads_lies_below_the_trim_point (L : Ledger) (wf : L.WF) (f : Entry) (hf : f ∈ L.frames)
    (read : L.root f.shard < f.lsn) : L.trimPoint ≤ f.lsn := by
  unfold Ledger.WF at wf
  have has : L.hasAbove f.shard = true := by
    unfold Ledger.hasAbove
    exact List.any_eq_true.mpr ⟨f, hf, by simp [Ledger.aboveRoot, read]⟩
  have rs : L.replayStart f.shard = L.root f.shard + 1 := by
    unfold Ledger.replayStart
    rw [ite_eq_left has]
  have le : L.trimPoint ≤ L.replayStart f.shard := minOver_le L.replayStart L.tail L.shards f.shard (wf f hf).1
  omega

/-- One stage-1 ledger operation: a batch entered at the tail, a root recorded, or a trim. -/
inductive Op where
  | append (s bytes : Nat)
  | root (s through : Nat)
  | trim

def Ledger.step (L : Ledger) : Op → Ledger
  | .append s bytes => L.appended s L.tail bytes
  | .root s through => L.rooted s through
  | .trim => L.trim

def Ledger.steps (L : Ledger) : List Op → Ledger
  | [] => L
  | op :: rest => (L.step op).steps rest

theorem appended_keeps_wf (L : Ledger) (s bytes : Nat) (wf : L.WF) : (L.appended s L.tail bytes).WF := by
  unfold Ledger.WF at wf ⊢
  intro f hf
  rcases List.mem_append.mp hf with old | new
  · obtain ⟨mem, lt⟩ := wf f old
    refine ⟨?_, ?_⟩
    · show f.shard ∈ (if s ∈ L.shards then L.shards else L.shards ++ [s])
      split
      · exact mem
      · exact List.mem_append.mpr (Or.inl mem)
    · show f.lsn < max L.tail (L.tail + 1)
      omega
  · have e : f = ⟨L.tail, s, bytes⟩ := List.mem_singleton.mp new
    rw [e]
    refine ⟨?_, ?_⟩
    · show s ∈ (if s ∈ L.shards then L.shards else L.shards ++ [s])
      split
      · assumption
      · exact List.mem_append.mpr (Or.inr (List.mem_singleton.mpr rfl))
    · show L.tail < max L.tail (L.tail + 1)
      omega

theorem rooted_keeps_wf (L : Ledger) (s through : Nat) (wf : L.WF) : (L.rooted s through).WF := by
  unfold Ledger.WF at wf ⊢
  intro f hf
  obtain ⟨mem, lt⟩ := wf f hf
  refine ⟨?_, lt⟩
  show f.shard ∈ (if s ∈ L.shards then L.shards else L.shards ++ [s])
  split
  · exact mem
  · exact List.mem_append.mpr (Or.inl mem)

theorem trim_keeps_wf (L : Ledger) (wf : L.WF) : L.trim.WF := by
  unfold Ledger.WF at wf ⊢
  intro f hf
  exact wf f ((List.mem_filter.mp hf).1)

theorem appended_keeps_reads {T : Nat} (L : Ledger) (s bytes : Nat) (wf : L.WF) (r : Reads T L) :
    Reads T (L.appended s L.tail bytes) := by
  unfold Ledger.WF at wf
  unfold Ledger.Reads at r ⊢
  obtain ⟨tl, fr⟩ := r
  refine ⟨?_, ?_⟩
  · show T ≤ max L.tail (L.tail + 1)
    omega
  · intro f hf h
    rcases List.mem_append.mp hf with old | new
    · have mem := (wf f old).1
      have hn : ¬ (f.shard = s ∧ s ∉ L.shards) := fun ⟨e, ns⟩ => ns (e ▸ mem)
      have same : (L.appended s L.tail bytes).root f.shard = L.root f.shard := by
        show (if f.shard = s ∧ s ∉ L.shards then L.tail - 1 else L.root f.shard) = L.root f.shard
        rw [ite_eq_right hn]
      rw [same] at h
      exact fr f old h
    · have e : f = ⟨L.tail, s, bytes⟩ := List.mem_singleton.mp new
      rw [e]
      exact tl

theorem rooted_keeps_reads {T : Nat} (L : Ledger) (s through : Nat) (wf : L.WF) (r : Reads T L) :
    Reads T (L.rooted s through) := by
  unfold Ledger.WF at wf
  unfold Ledger.Reads at r ⊢
  obtain ⟨tl, fr⟩ := r
  refine ⟨tl, ?_⟩
  intro f hf h
  apply fr f hf
  have grow : L.root f.shard ≤ (L.rooted s through).root f.shard := by
    show L.root f.shard ≤ (if f.shard = s then (if s ∈ L.shards then max (L.root s) through else through)
      else L.root f.shard)
    by_cases e : f.shard = s
    · rw [ite_eq_left e]
      have mem : s ∈ L.shards := e ▸ (wf f hf).1
      rw [ite_eq_left mem, e]
      omega
    · rw [ite_eq_right e]
      exact Nat.le_refl _
  omega

theorem trim_keeps_reads {T : Nat} (L : Ledger) (r : Reads T L) : Reads T L.trim := by
  unfold Ledger.Reads at r ⊢
  obtain ⟨tl, fr⟩ := r
  exact ⟨tl, fun f hf h => fr f ((List.mem_filter.mp hf).1) h⟩

theorem steps_keep_reads (T : Nat) : ∀ (ops : List Op) (L : Ledger), L.WF → Reads T L →
    (L.steps ops).WF ∧ Reads T (L.steps ops) := by
  intro ops
  induction ops with
  | nil => intro L wf r; exact ⟨wf, r⟩
  | cons op rest ih =>
    intro L wf r
    show ((L.step op).steps rest).WF ∧ Reads T ((L.step op).steps rest)
    apply ih
    · cases op with
      | append s bytes => exact appended_keeps_wf L s bytes wf
      | root s through => exact rooted_keeps_wf L s through wf
      | trim => exact trim_keeps_wf L wf
    · cases op with
      | append s bytes => exact appended_keeps_reads L s bytes wf r
      | root s through => exact rooted_keeps_reads L s through wf r
      | trim => exact trim_keeps_reads L r

/-- Whatever is appended, rooted or trimmed after a trim point is taken, every frame a shard's replay reads from its
root lies at or above it: a replay start that falls below it later does so only over positions holding none of that
shard's frames. -/
theorem every_frame_a_replay_reads_lies_above_every_earlier_trim_point (L : Ledger) (wf : L.WF) (ops : List Op) :
    ∀ f ∈ (L.steps ops).frames, (L.steps ops).root f.shard < f.lsn → L.trimPoint ≤ f.lsn := by
  have start : Reads L.trimPoint L := by
    unfold Ledger.Reads
    exact ⟨the_trim_point_is_at_most_the_tail L,
      fun f hf h => no_frame_a_replay_reads_lies_below_the_trim_point L wf f hf h⟩
  have r := (steps_keep_reads L.trimPoint ops L wf start).2
  unfold Ledger.Reads at r
  exact r.2

/-! ## (b) Who must flush, and the laggard -/

theorem a_shard_over_u_must_flush (L : Ledger) (s : Nat) (mem : s ∈ L.shards) (over : L.u < L.ownBytes s) :
    s ∈ L.mustFlush := by
  unfold Ledger.mustFlush
  exact List.mem_filter.mpr ⟨mem, by simp [over]⟩

theorem the_laggard_must_flush_past_2u (L : Ledger) (s : Nat) (lag : L.laggard = some s) (full : 2 * L.u ≤ L.above) :
    s ∈ L.mustFlush := by
  have lag' := lag
  unfold Ledger.laggard at lag'
  have mem : s ∈ L.shards := List.mem_of_find?_eq_some lag'
  unfold Ledger.mustFlush
  exact List.mem_filter.mpr ⟨mem, by simp [full, lag]⟩

theorem the_laggard_holds_the_trim_point (L : Ledger) (s : Nat) (lag : L.laggard = some s) :
    L.replayStart s = L.trimPoint ∧ L.trimPoint < L.tail := by
  unfold Ledger.laggard at lag
  have p := List.find?_some lag
  simp only [Bool.and_eq_true, decide_eq_true_eq] at p
  obtain ⟨p1, p2⟩ := p
  exact ⟨p2, by omega⟩

theorem past_2u_a_laggard_exists (L : Ledger) (wf : L.WF) (pos : 0 < L.u) (full : 2 * L.u ≤ L.above) :
    ∃ s, L.laggard = some s := by
  have some_ : 0 < L.above := by omega
  unfold Ledger.above at some_
  obtain ⟨f, hf⟩ := exists_of_sumBytes_pos _ some_
  have hf' := List.mem_filter.mp hf
  have atOrAbove : L.trimPoint ≤ f.lsn := of_decide_eq_true hf'.2
  have wf' := wf
  unfold Ledger.WF at wf'
  have below : f.lsn < L.tail := (wf' f hf'.1).2
  have lt : L.trimPoint < L.tail := by omega
  rcases minOver_attained L.replayStart L.tail L.shards with e | ⟨s, mem, hs⟩
  · exfalso
    have same : L.trimPoint = L.tail := e
    omega
  · have hs' : L.replayStart s = L.trimPoint := hs
    unfold Ledger.laggard
    cases h : L.shards.find? (fun s => decide (L.replayStart s < L.tail) && decide (L.replayStart s = L.trimPoint)) with
    | none =>
      exfalso
      have n := List.find?_eq_none.mp h s mem
      apply n
      simp [hs', lt]
    | some x => exact ⟨x, rfl⟩

/-! ## (c) Admission -/

theorem home_is_always_admitted (L : Ledger) : L.admits 0 = true := by
  simp [Ledger.admits]

theorem below_2u_every_shard_is_admitted (L : Ledger) (s : Nat) (under : L.above < 2 * L.u) : L.admits s = true := by
  simp [Ledger.admits, under]

theorem the_laggard_is_always_admitted (L : Ledger) (s : Nat) (lag : L.laggard = some s) : L.admits s = true := by
  simp [Ledger.admits, lag]

theorem past_2u_another_shard_is_refused (L : Ledger) (s : Nat) (notHome : s ≠ 0) (full : 2 * L.u ≤ L.above)
    (notLaggard : L.laggard ≠ some s) : L.admits s = false := by
  have n : ¬ L.above < 2 * L.u := Nat.not_lt.mpr full
  simp [Ledger.admits, notHome, n, notLaggard]

/-- `TrimGate::submit`: a batch the ledger refuses is submitted with no frame and every frame's version released, then
refused. -/
def gateSubmit (L : Ledger) (s : Nat) (versions released : List Nat) : List Nat × Bool :=
  if L.admits s = true then (released, true) else (released ++ versions, false)

theorem a_refused_batch_releases_its_versions (L : Ledger) (s : Nat) (versions released : List Nat)
    (refused : L.admits s = false) : (gateSubmit L s versions released).2 = false ∧
      ∀ v ∈ versions, v ∈ (gateSubmit L s versions released).1 := by
  have n : ¬ L.admits s = true := by
    rw [refused]
    exact Bool.false_ne_true
  unfold gateSubmit
  rw [ite_eq_right n]
  exact ⟨rfl, fun v hv => List.mem_append.mpr (Or.inr hv)⟩

/-! ## (d) The bound -/

theorem settled_below_2u (L : Ledger) (wf : L.WF) (pos : 0 < L.u) (settled : L.mustFlush = []) :
    L.above < 2 * L.u := by
  by_cases full : 2 * L.u ≤ L.above
  · exfalso
    obtain ⟨s, lag⟩ := past_2u_a_laggard_exists L wf pos full
    have mem := the_laggard_must_flush_past_2u L s lag full
    rw [settled] at mem
    cases mem
  · omega

theorem trim_keeps_hasAbove (L : Ledger) (wf : L.WF) (s : Nat) : L.trim.hasAbove s = L.hasAbove s := by
  unfold Ledger.hasAbove
  apply Bool.eq_iff_iff.mpr
  constructor
  · intro h
    obtain ⟨f, hf, hp⟩ := List.any_eq_true.mp h
    exact List.any_eq_true.mpr ⟨f, (List.mem_filter.mp hf).1, hp⟩
  · intro h
    obtain ⟨f, hf, hp⟩ := List.any_eq_true.mp h
    refine List.any_eq_true.mpr ⟨f, ?_, hp⟩
    have hp' : f.shard = s ∧ L.root s < f.lsn := by
      unfold Ledger.aboveRoot at hp
      simp only [Bool.and_eq_true, decide_eq_true_eq] at hp
      exact hp
    have read : L.root f.shard < f.lsn := by
      rw [hp'.1]
      exact hp'.2
    exact List.mem_filter.mpr ⟨hf, decide_eq_true (no_frame_a_replay_reads_lies_below_the_trim_point L wf f hf read)⟩

theorem trim_keeps_replay_starts (L : Ledger) (wf : L.WF) (s : Nat) : L.trim.replayStart s = L.replayStart s := by
  have h := trim_keeps_hasAbove L wf s
  show (if L.trim.hasAbove s = true then L.root s + 1 else L.tail) = (if L.hasAbove s = true then L.root s + 1 else L.tail)
  rw [h]

theorem trim_keeps_trim_point (L : Ledger) (wf : L.WF) : L.trim.trimPoint = L.trimPoint := by
  have same : L.trim.replayStart = L.replayStart := funext (trim_keeps_replay_starts L wf)
  show minOver L.trim.replayStart L.tail L.shards = minOver L.replayStart L.tail L.shards
  rw [same]

theorem trim_trims (L : Ledger) (wf : L.WF) : L.trim.Trimmed := by
  intro f hf
  rw [trim_keeps_trim_point L wf]
  exact of_decide_eq_true (List.mem_filter.mp hf).2

theorem above_le_sumAll (L : Ledger) : L.above ≤ L.sumAll := sumBytes_filter_le _ _

theorem trimmed_sumAll (L : Ledger) (t : L.Trimmed) : L.sumAll = L.above := by
  show sumBytes L.frames = sumBytes (L.frames.filter (fun f => decide (L.trimPoint ≤ f.lsn)))
  rw [sumBytes_filter_of_all (fun f => decide (L.trimPoint ≤ f.lsn)) L.frames (fun f hf => decide_eq_true (t f hf))]

theorem trim_keeps_above (L : Ledger) (wf : L.WF) : L.trim.above = L.above := by
  have all := trimmed_sumAll L.trim (trim_trims L wf)
  have e : L.trim.sumAll = L.above := rfl
  omega

theorem sumAll_appended (L : Ledger) (s lsn bytes : Nat) : (L.appended s lsn bytes).sumAll = L.sumAll + bytes := by
  show sumBytes (L.frames ++ [⟨lsn, s, bytes⟩]) = sumBytes L.frames + bytes
  rw [sumBytes_append]
  simp [sumBytes]

/-- Frames entered at the tail, in order, with no flush or trim between them. -/
def Ledger.appendAll (L : Ledger) : List (Nat × Nat) → Ledger
  | [] => L
  | (s, bytes) :: rest => (L.appended s L.tail bytes).appendAll rest

def bytesOf : List (Nat × Nat) → Nat
  | [] => 0
  | (_, bytes) :: rest => bytes + bytesOf rest

theorem sumAll_appendAll : ∀ (fs : List (Nat × Nat)) (L : Ledger), (L.appendAll fs).sumAll = L.sumAll + bytesOf fs := by
  intro fs
  induction fs with
  | nil => intro L; rfl
  | cons x rest ih =>
    intro L
    obtain ⟨s, bytes⟩ := x
    show ((L.appended s L.tail bytes).appendAll rest).sumAll = L.sumAll + (bytes + bytesOf rest)
    rw [ih, sumAll_appended]
    omega

/-- Once every shard `must_flush` names is flushed and the log is trimmed, any frames landing before the next flush
leave the log above the trim point below `2U` plus their bytes. -/
theorem the_log_above_the_trim_point_stays_within_2u_and_the_frames_since_the_flush (L : Ledger) (wf : L.WF)
    (pos : 0 < L.u) (settled : L.mustFlush = []) (fs : List (Nat × Nat)) :
    (L.trim.appendAll fs).above < 2 * L.u + bytesOf fs := by
  have below := settled_below_2u L wf pos settled
  have keep := trim_keeps_above L wf
  have all := trimmed_sumAll L.trim (trim_trims L wf)
  have grow := sumAll_appendAll fs L.trim
  have le := above_le_sumAll (L.trim.appendAll fs)
  omega

theorem one_frame_before_the_flush_stays_within_2u_and_one_frame (L : Ledger) (wf : L.WF) (pos : 0 < L.u)
    (settled : L.mustFlush = []) (s bytes frame : Nat) (small : bytes ≤ frame) :
    (L.trim.appendAll [(s, bytes)]).above < 2 * L.u + frame := by
  have h := the_log_above_the_trim_point_stays_within_2u_and_the_frames_since_the_flush L wf pos settled [(s, bytes)]
  have e : bytesOf [(s, bytes)] = bytes := by simp [bytesOf]
  omega

/-- A flush roots its shard at the tail: none of its frames is above its root, and it counts as the tail. -/
theorem a_flush_at_the_tail_leaves_its_shard_idle (L : Ledger) (wf : L.WF) (s : Nat) :
    (L.rooted s (L.tail - 1)).ownBytes s = 0 ∧ (L.rooted s (L.tail - 1)).replayStart s = L.tail := by
  unfold Ledger.WF at wf
  have high : L.tail - 1 ≤ (L.rooted s (L.tail - 1)).root s := by
    show L.tail - 1 ≤ (if s = s then (if s ∈ L.shards then max (L.root s) (L.tail - 1) else L.tail - 1) else L.root s)
    rw [ite_eq_left rfl]
    split <;> omega
  have none_ : ∀ f ∈ (L.rooted s (L.tail - 1)).frames, (L.rooted s (L.tail - 1)).aboveRoot s f = false := by
    intro f hf
    have lt : f.lsn < L.tail := (wf f hf).2
    have n : ¬ ((L.rooted s (L.tail - 1)).root s < f.lsn) := by omega
    unfold Ledger.aboveRoot
    simp [n]
  refine ⟨sumBytes_filter_none _ _ none_, ?_⟩
  have h : (L.rooted s (L.tail - 1)).hasAbove s = false :=
    List.any_eq_false.mpr (fun f hf c => by rw [none_ f hf] at c; cases c)
  show (if (L.rooted s (L.tail - 1)).hasAbove s = true then (L.rooted s (L.tail - 1)).root s + 1 else L.tail) = L.tail
  simp [h]

/-! ## Controls -/

namespace Controls

/-- Home and shard 1 rooted through the tail; shard 2 idle, rooted long ago at 0. -/
def idle : Ledger :=
  { u := 100, tail := 4, shards := [0, 1, 2], root := fun s => if s = 2 then 0 else 3,
    frames := [⟨1, 1, 10⟩, ⟨2, 0, 10⟩, ⟨3, 1, 10⟩] }

/-- Mutation: an idle shard's replay start counted as its root, not the tail. -/
def trimPointAtRoot (L : Ledger) : Nat := minOver (fun s => L.root s + 1) L.tail L.shards

theorem counting_an_idle_shard_at_its_root_pins_the_trim :
    trimPointAtRoot idle = 1 ∧ idle.trimPoint = 4 := by
  decide

/-- Three shards each under `U`, the log above the trim point past `2U`. -/
def full : Ledger :=
  { u := 100, tail := 4, shards := [0, 1, 2, 3], root := fun _ => 0,
    frames := [⟨1, 1, 90⟩, ⟨2, 2, 60⟩, ⟨3, 3, 60⟩] }

/-- Mutation: the laggard dropped from `must_flush` past `2U`: nothing is flushed while the others are refused. -/
def mustFlushWithoutTheLaggard (L : Ledger) : List Nat := L.shards.filter (fun s => decide (L.u < L.ownBytes s))

theorem dropping_the_laggard_deadlocks :
    mustFlushWithoutTheLaggard full = [] ∧ full.admits 2 = false ∧ full.admits 3 = false ∧ full.mustFlush = [1] := by
  decide

/-- Mutation: the laggard refused too. -/
def admitsNotTheLaggard (L : Ledger) (s : Nat) : Bool := decide (s = 0) || decide (L.above < 2 * L.u)

theorem refusing_the_laggard_keeps_its_flush_from_landing :
    admitsNotTheLaggard full 1 = false ∧ full.admits 1 = true ∧ full.laggard = some 1 := by
  decide

/-- Mutation: a refused batch submitted without releasing its versions. -/
def gateSubmitKeeping (L : Ledger) (s : Nat) (versions released : List Nat) : List Nat × Bool :=
  if L.admits s = true then (released, true) else (released, false)

theorem refusing_without_release_leaves_a_version_unreleased :
    (7 ∉ (gateSubmitKeeping full 2 [7] []).1) ∧ (7 ∈ (gateSubmit full 2 [7] []).1) := by
  decide

end Controls

end RTDB.Multi.StageOneTrim
