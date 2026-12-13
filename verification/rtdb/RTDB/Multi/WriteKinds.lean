import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §3 steps 1-3, §5, §6.3, §13 A3, V9 (Pass E-window, DeadlineJudgedAtOrdering): every live write kind runs on the
writer of the shard owning its anchor at N > 1.

The window at a grant. A shard writer decides each admitted request at its grant `(v, t, witnessed_lo)` through the
write kernel (`decide_write`, `decide_ops`), with `window_now` the grant's `witnessed_lo` where the write names a
`not_before`, else the admission floor raised to `witnessed_lo` (`floor.max(grant.witnessed_lo)`), and the decision's
time `window_now.max(t)`:
- a write whose `not_before` the witness has not reached is `NotYet`, with no frame and its version released; a write
  is never appended while `witnessed_lo < not_before` (`not_yet_iff_the_witness_is_below_not_before`,
  `a_write_is_appended_only_once_its_window_opened`, `every_granted_version_is_framed_or_released`);
- the decision's time is at least `witnessed_lo` and the grant's time (`the_decision_time_is_at_least_the_witness_and_the_grant`),
  and, home granting at or above the ask's floor, it is `max(witnessed_lo, t)`
  (`the_decision_time_is_the_grant_s_or_the_witness_s`);
- (b) a timed write's deadline is judged at that time in its one record: at `t ≥ before` it is appended refused
  `rtdb/window-expired` with no effects (`a_write_at_or_past_its_deadline_is_refused`), and below its deadline it decides
  as (a) (`a_write_before_its_deadline_decides`); its ask names no terminal (`Ask::of`, `Slots::One`: shell);
- (a) every appended decision is at exactly the granted version (`a_decision_appends_at_its_grant`).
(c) Routing: `Routes::owner` sends a request doing anything but row work to home, any other to its anchor's owner, and
`ShardWriter::route` admits a request only on its anchor's owner, and one doing anything but row work only on home,
refusing it `Moved` naming home elsewhere (`a_home_only_write_runs_only_on_home`,
`a_home_only_write_on_another_shard_is_moved_to_home`, `a_row_write_runs_on_its_anchor_s_owner`,
`a_home_only_write_anchored_at_home_runs_on_home`). Since 69d4bd95b5 home refuses one whose anchor is a place another
shard owns with the definite `SHARD_HOME_ONLY_ANCHOR_ELSEWHERE` (`is_definite`), on its first attempt and before any
`Moved`, whatever reroutes remain (`a_home_only_write_anchored_off_home_is_refused_definitely_at_home`,
`a_home_only_write_anchored_off_home_is_refused_before_any_moved`); the reroute loop it replaced is the ablation
`Controls.admitAtReroute`.
(d) A cross-shard write runs alone (`ShardWriter::run`), reads every other shard at `v − 1` (`peer_context`), is refused
`SHARD_CROSS_SHARD` when timed (`admit_cross`), and splits its decision into each participant's share by place
(`decide_cross`): every effect lies in exactly its owner's share, and a decision with an effect at a shard that is not a
participant is retried (`an_effect_lies_in_exactly_its_owner_s_share`, `a_decision_missing_no_participant_covers_every_effect`,
`a_timed_or_home_only_write_is_never_cross_shard`).
(e) A scoped write is refused `SHARD_UNSUPPORTED` in stage 1, and at N = 1 none of these arms runs (shell-only).

The serving grant of (a) (home's writer epoch, unexpired on the keepers' witnessed upper bound at dispatch and on the
writer's clock at admission) is shell-only.

Production correspondence (`shells/write-kinds.json`):
- `rust/crates/shard/src/owner/writer.rs`: `ShardWriter::{run, decide_granted, admit_ready, route}`.
- `rust/crates/shard/src/owner/writer/entry.rs`: `Kind::check_grant`.
- `rust/crates/shard/src/owner/writer/cross.rs`: `peer_context`, `ShardWriter::{admit_cross, decide_cross}`.
- `rust/crates/shard/src/owner/port.rs`: `Ask::of`; `rust/crates/shard/src/multi/home.rs`:
  `Home::grant_for` (`Slots::One`).
- `rust/crates/shard/src/multi/lane.rs`: `Routes::owner`, the `REROUTES` reroute of a `Moved`.
- `rust/crates/shard/src/owner/port.rs`: `SHARD_HOME_ONLY_ANCHOR_ELSEWHERE`, `home_only_anchor_elsewhere`,
  `is_definite` (rules `a home-only write anchored at another shard's place is refused definitely at home, without a
  reroute` in `shells/write-kinds.json` and `only a stale, overloaded or late refusal is definite` in
  `shells/refused-holes.json`); test
  `a_home_only_write_anchored_at_another_shard_s_place_is_refused_definitely_at_home`.
- `rust/crates/writer/src/pipeline/writer.rs`: the N > 1 arms of `run`; `rust/crates/shard/src/multi/sharded.rs`:
  `WriterCore::{shard_granted, shard_adapter}`.
- `rust/crates/tx/src/transact/decide.rs`: `decide_write`'s `not_before` check and decision time, `decide_ops`'s
  deadline.
-/

namespace RTDB.Multi.WriteKinds

/-! ## The window at a grant -/

/-- A write's window; a valid one is non-empty (`rtdb/invalid-window` otherwise). -/
structure Win where
  notBefore : Option Nat
  before : Option Nat
  deriving DecidableEq

/-- One grant: its version, its system time `t`, and the keepers' witnessed lower bound. -/
structure Grant where
  version : Nat
  time : Nat
  lo : Nat
  deriving DecidableEq

/-- A decision at a grant: `NotYet` (no frame), or appended at a version, refused `rtdb/window-expired` or not. -/
inductive Decided where
  | notYet
  | appended (version : Nat) (expired : Bool)
  deriving DecidableEq

/-- `window_now`: the witnessed lower bound where the write names a `not_before`, else the floor raised to it. -/
def windowNow (floor : Nat) (g : Grant) (w : Win) : Nat :=
  match w.notBefore with
  | some _ => g.lo
  | none => max floor g.lo

/-- The decision's time, `now.max(cut.system_time)`, the cut's time the grant's. -/
def decisionTime (floor : Nat) (g : Grant) (w : Win) : Nat := max (windowNow floor g w) g.time

/-- `check_not_before(not_before, now)`: pending while `now < not_before`. -/
def pending (floor : Nat) (g : Grant) (w : Win) : Bool :=
  match w.notBefore with
  | some nb => decide (windowNow floor g w < nb)
  | none => false

/-- `decide_ops`'s deadline: expired at or past `before`. -/
def expiredAt (floor : Nat) (g : Grant) (w : Win) : Bool :=
  match w.before with
  | some b => decide (b ≤ decisionTime floor g w)
  | none => false

/-- The kernel's decision of a write with a valid window at its grant. -/
def decideAt (floor : Nat) (g : Grant) (w : Win) : Decided :=
  if pending floor g w then .notYet else .appended g.version (expiredAt floor g w)

theorem not_yet_iff_the_witness_is_below_not_before (floor : Nat) (g : Grant) (w : Win) :
    decideAt floor g w = .notYet ↔ ∃ nb, w.notBefore = some nb ∧ g.lo < nb := by
  unfold decideAt pending windowNow
  cases h : w.notBefore with
  | none => simp
  | some nb =>
    by_cases lt : g.lo < nb
    · simp [lt]
    · simp [lt]

/-- A write is never appended while the witness is below its `not_before`. -/
theorem a_write_is_appended_only_once_its_window_opened {floor : Nat} {g : Grant} {w : Win} {v : Nat} {e : Bool}
    (d : decideAt floor g w = .appended v e) : ∀ nb, w.notBefore = some nb → nb ≤ g.lo := by
  intro nb h
  rcases Nat.lt_or_ge g.lo nb with lt | ge
  · have notYet : decideAt floor g w = .notYet :=
      (not_yet_iff_the_witness_is_below_not_before floor g w).mpr ⟨nb, h, lt⟩
    rw [notYet] at d
    cases d
  · exact ge

/-- (a) Every appended decision is at exactly the granted version. -/
theorem a_decision_appends_at_its_grant {floor : Nat} {g : Grant} {w : Win} {v : Nat} {e : Bool}
    (d : decideAt floor g w = .appended v e) : v = g.version := by
  unfold decideAt at d
  by_cases p : pending floor g w = true
  · rw [ite_eq_left p] at d
    cases d
  · rw [ite_eq_right p] at d
    injection d with hv he
    exact hv.symm

theorem the_decision_time_is_at_least_the_witness_and_the_grant (floor : Nat) (g : Grant) (w : Win) :
    g.lo ≤ decisionTime floor g w ∧ g.time ≤ decisionTime floor g w := by
  unfold decisionTime windowNow
  cases h : w.notBefore with
  | none => exact ⟨Nat.le_trans (Nat.le_max_right floor g.lo) (Nat.le_max_left _ _), Nat.le_max_right _ _⟩
  | some nb => exact ⟨Nat.le_max_left _ _, Nat.le_max_right _ _⟩

/-- Home grants a time at or above the ask's floor, so the decision's time is the grant's or the witness's. -/
theorem the_decision_time_is_the_grant_s_or_the_witness_s (floor : Nat) (g : Grant) (w : Win)
    (floorBelow : floor ≤ g.time) : decisionTime floor g w = max g.lo g.time := by
  unfold decisionTime windowNow
  cases h : w.notBefore with
  | some nb => rfl
  | none =>
    show max (max floor g.lo) g.time = max g.lo g.time
    apply Nat.le_antisymm
    · exact Nat.max_le.mpr ⟨Nat.max_le.mpr ⟨Nat.le_trans floorBelow (Nat.le_max_right _ _), Nat.le_max_left _ _⟩,
        Nat.le_max_right _ _⟩
    · exact Nat.max_le.mpr ⟨Nat.le_trans (Nat.le_max_right floor g.lo) (Nat.le_max_left _ _), Nat.le_max_right _ _⟩

/-- (b) A timed write granted at or past its deadline is appended refused `rtdb/window-expired`, with no effects. -/
theorem a_write_at_or_past_its_deadline_is_refused {floor : Nat} {g : Grant} {w : Win} {v b : Nat} {e : Bool}
    (d : decideAt floor g w = .appended v e) (hb : w.before = some b) (past : b ≤ g.time) : e = true := by
  unfold decideAt at d
  by_cases p : pending floor g w = true
  · rw [ite_eq_left p] at d
    cases d
  · rw [ite_eq_right p] at d
    injection d with hv he
    rw [← he]
    unfold expiredAt
    rw [hb]
    exact decide_eq_true (Nat.le_trans past (the_decision_time_is_at_least_the_witness_and_the_grant floor g w).2)

/-- (b) A timed write decided below its deadline is not refused for it: it decides as an ordinary write. -/
theorem a_write_before_its_deadline_decides {floor : Nat} {g : Grant} {w : Win} {b : Nat}
    (hb : w.before = some b) (early : decisionTime floor g w < b) : expiredAt floor g w = false := by
  unfold expiredAt
  rw [hb]
  exact decide_eq_false (Nat.not_le_of_lt early)

/-- `decide_granted`'s plan for one decision: the frames it submits and the granted versions it releases (the grant
names no terminal). -/
def plan (g : Grant) : Decided → List Nat × List Nat
  | .notYet => ([], [g.version])
  | .appended v _ => ([v], [])

/-- Every granted version is either the frame's or released, once: a `NotYet` leaves a hole, never a wait. -/
theorem every_granted_version_is_framed_or_released (floor : Nat) (g : Grant) (w : Win) :
    (plan g (decideAt floor g w)).1 ++ (plan g (decideAt floor g w)).2 = [g.version] := by
  cases d : decideAt floor g w with
  | notYet => rfl
  | appended v e =>
    show [v] ++ [] = [g.version]
    rw [a_decision_appends_at_its_grant d, List.append_nil]

/-! ## (c) Routing -/

/-- `Routes::owner`: home for a request doing anything but row work, else its anchor's owner (home is `0`). -/
def routeTo (homeOnly : Bool) (anchorOwner : Nat) : Nat := if homeOnly then 0 else anchorOwner

/-- A refusal of `ShardWriter::route`: `Moved` naming a shard (Busy, retried by the lane), or (69d4bd95b5) the definite
`SHARD_HOME_ONLY_ANCHOR_ELSEWHERE` naming the anchor's owner. -/
inductive Refusal where
  | moved (s : Nat)
  | homeOnlyAnchorElsewhere (owner : Nat)
  deriving DecidableEq

/-- `is_definite` on a routing refusal: `SHARD_HOME_ONLY_ANCHOR_ELSEWHERE` is, `Moved` is not. -/
def isDefinite : Refusal → Bool
  | .moved _ => false
  | .homeOnlyAnchorElsewhere _ => true

/-- `ShardWriter::route`, misplaced rows aside: `none` admitted, else its refusal. Home refuses a home-only write
anchored at another shard's place definitely, before any `Moved`; otherwise a request is moved to its anchor's owner,
and a home-only one off home to home. -/
def admitAt (shard anchorOwner : Nat) (homeOnly : Bool) : Option Refusal :=
  if shard = 0 ∧ homeOnly = true ∧ anchorOwner ≠ 0 then some (.homeOnlyAnchorElsewhere anchorOwner)
  else if anchorOwner ≠ shard then some (.moved anchorOwner)
  else if shard ≠ 0 ∧ homeOnly = true then some (.moved 0) else none

theorem a_home_only_write_runs_only_on_home {shard a : Nat} (admitted : admitAt shard a true = none) : shard = 0 := by
  by_cases z : shard = 0
  · exact z
  · unfold admitAt at admitted
    rw [ite_eq_right (fun h : shard = 0 ∧ true = true ∧ a ≠ 0 => z h.1)] at admitted
    by_cases h1 : a ≠ shard
    · rw [ite_eq_left h1] at admitted
      cases admitted
    · rw [ite_eq_right h1, ite_eq_left (show shard ≠ 0 ∧ true = true from ⟨z, rfl⟩)] at admitted
      cases admitted

theorem a_home_only_write_on_another_shard_is_moved_to_home {s : Nat} (other : s ≠ 0) :
    admitAt s s true = some (.moved 0) := by
  unfold admitAt
  rw [ite_eq_right (fun h : s = 0 ∧ true = true ∧ s ≠ 0 => other h.1), ite_eq_right (show ¬ (s ≠ s) from fun h => h rfl),
    ite_eq_left (show s ≠ 0 ∧ true = true from ⟨other, rfl⟩)]

theorem a_row_write_runs_on_its_anchor_s_owner (a : Nat) : admitAt (routeTo false a) a false = none := by
  show admitAt a a false = none
  unfold admitAt
  rw [ite_eq_right (fun h : a = 0 ∧ false = true ∧ a ≠ 0 => absurd h.2.1 (by decide)),
    ite_eq_right (show ¬ (a ≠ a) from fun h => h rfl),
    ite_eq_right (show ¬ (a ≠ 0 ∧ false = true) from fun h => absurd h.2 (by decide))]

theorem a_home_only_write_anchored_at_home_runs_on_home : admitAt (routeTo true 0) 0 true = none := by
  decide

/-- The lane's answer to a request: admitted on a shard, or refused. -/
inductive Outcome where
  | admitted (s : Nat)
  | refused (r : Refusal)
  deriving DecidableEq

def answer : Option Refusal → Nat → Outcome
  | none, target => .admitted target
  | some r, _ => .refused r

def isMoved : Option Refusal → Bool
  | some (.moved _) => true
  | _ => false

/-- The lane (`Routes::owner`, then `REROUTES` reroutes of a `Moved`): with `hops` reroutes left, a request is sent
to `routeTo`; a `Moved` is routed again while reroutes remain and is otherwise answered (`SHARD_MOVED`, Busy); any other
refusal, and an admission, is answered at once. The placement is fixed over the reroutes. -/
def laneRun (route : Nat → Nat → Bool → Option Refusal) (homeOnly : Bool) (a : Nat) : Nat → Outcome
  | 0 => answer (route (routeTo homeOnly a) a homeOnly) (routeTo homeOnly a)
  | hops + 1 =>
    if isMoved (route (routeTo homeOnly a) a homeOnly) = true then laneRun route homeOnly a hops
    else answer (route (routeTo homeOnly a) a homeOnly) (routeTo homeOnly a)

/-- (c, 69d4bd95b5) Home refuses a request doing anything but row work whose anchor is a place a shard `s ≠ 0` owns,
definitely, with `SHARD_HOME_ONLY_ANCHOR_ELSEWHERE` naming `s`. -/
theorem a_home_only_write_anchored_off_home_is_refused_definitely_at_home {s : Nat} (other : s ≠ 0) :
    routeTo true s = 0 ∧ admitAt (routeTo true s) s true = some (.homeOnlyAnchorElsewhere s) ∧
      isDefinite (.homeOnlyAnchorElsewhere s) = true := by
  refine ⟨rfl, ?_, rfl⟩
  show admitAt 0 s true = some (.homeOnlyAnchorElsewhere s)
  unfold admitAt
  rw [ite_eq_left (show 0 = 0 ∧ true = true ∧ s ≠ 0 from ⟨rfl, rfl, other⟩)]

/-- (c) It is refused on its first attempt, before any `Moved`, whatever the reroutes left: the lane answers the
definite refusal and never reroutes it. -/
theorem a_home_only_write_anchored_off_home_is_refused_before_any_moved {s : Nat} (other : s ≠ 0) :
    ∀ hops, laneRun admitAt true s hops = .refused (.homeOnlyAnchorElsewhere s) := by
  have atHome := (a_home_only_write_anchored_off_home_is_refused_definitely_at_home other).2.1
  intro hops
  cases hops with
  | zero =>
    have e : laneRun admitAt true s 0 = answer (admitAt (routeTo true s) s true) (routeTo true s) := rfl
    rw [e, atHome] <;> rfl
  | succ k =>
    have e : laneRun admitAt true s (k + 1) =
        (if isMoved (admitAt (routeTo true s) s true) = true then laneRun admitAt true s k
          else answer (admitAt (routeTo true s) s true) (routeTo true s)) := rfl
    rw [e, atHome] <;> rfl

/-! ## (d) A cross-shard write -/

/-- `admit_cross`: a write doing anything but row work, or a timed one, is refused `SHARD_CROSS_SHARD`. -/
def admitsCross (homeOnly timed : Bool) : Bool := !homeOnly && !timed

theorem a_timed_or_home_only_write_is_never_cross_shard (homeOnly timed : Bool) (h : homeOnly = true ∨ timed = true) :
    admitsCross homeOnly timed = false := by
  rcases h with hh | ht
  · simp [admitsCross, hh]
  · simp [admitsCross, ht]

/-- `decide_cross`'s share of shard `s`: the decision's effects, by place, at places `s` owns (`retaining_places`). -/
def share (owner : Nat → Nat) (effects : List Nat) (s : Nat) : List Nat := effects.filter (fun p => decide (owner p = s))

/-- An effect lies in its owner's share and in no other. -/
theorem an_effect_lies_in_exactly_its_owner_s_share (owner : Nat → Nat) {effects : List Nat} {p : Nat}
    (hp : p ∈ effects) (s : Nat) : p ∈ share owner effects s ↔ owner p = s := by
  unfold share
  rw [List.mem_filter]
  constructor
  · intro h
    exact of_decide_eq_true h.2
  · intro h
    exact ⟨hp, decide_eq_true h⟩

/-- The shards an effect lies at that are not participants: the decision is `Missed` and retried naming them. -/
def missed (owner : Nat → Nat) (effects participants : List Nat) : List Nat :=
  effects.filter (fun p => decide (owner p ∉ participants))

/-- A decision missing no participant leaves every effect in a participant's share. -/
theorem a_decision_missing_no_participant_covers_every_effect (owner : Nat → Nat) {effects participants : List Nat}
    (none_missed : missed owner effects participants = []) {p : Nat} (hp : p ∈ effects) :
    owner p ∈ participants ∧ p ∈ share owner effects (owner p) := by
  refine ⟨?_, (an_effect_lies_in_exactly_its_owner_s_share owner hp (owner p)).mpr rfl⟩
  by_cases inside : owner p ∈ participants
  · exact inside
  · have m : p ∈ missed owner effects participants := List.mem_filter.mpr ⟨hp, decide_eq_true inside⟩
    rw [none_missed] at m
    simp at m

/-! ## Controls -/

namespace Controls

/-- The witness at 3, the shard's clock at 10, the grant's time 12; a write not before 5. -/
def g : Grant := ⟨7, 12, 3⟩
def opensAt5 : Win := ⟨some 5, none⟩

/-- Mutation: `not_before` judged on the admission floor: the write is appended while the witness is below it. -/
def decideOnFloor (floor : Nat) (g : Grant) (w : Win) : Decided :=
  match w.notBefore with
  | some nb => if floor < nb then .notYet else .appended g.version false
  | none => .appended g.version false

theorem judging_not_before_on_the_floor_commits_early :
    decideOnFloor 10 g opensAt5 = .appended 7 false ∧ decideAt 10 g opensAt5 = .notYet := by
  decide

/-- Mutation: `not_before` judged on the grant's time (or its `commit_ts`): appended while the witness is below it. -/
def decideOnGrantTime (g : Grant) (w : Win) : Decided :=
  match w.notBefore with
  | some nb => if g.time < nb then .notYet else .appended g.version false
  | none => .appended g.version false

theorem judging_not_before_on_the_grant_s_time_commits_early :
    decideOnGrantTime g opensAt5 = .appended 7 false ∧ decideAt 1 g opensAt5 = .notYet := by
  decide

/-- Mutation: the floor not raised to the witness: the decision's time falls below `witnessed_lo`. -/
def decisionTimeUnfloored (floor : Nat) (g : Grant) : Nat := max floor g.time

theorem an_unfloored_decision_decides_below_the_witness :
    decisionTimeUnfloored 1 ⟨7, 2, 5⟩ < 5 ∧ 5 ≤ decisionTime 1 ⟨7, 2, 5⟩ ⟨none, none⟩ := by
  decide

/-- Mutation: the deadline judged on the shard's clock rather than the grant's time: a write past it commits. -/
def expiredOnClock (floor : Nat) (w : Win) : Bool :=
  match w.before with
  | some b => decide (b ≤ floor)
  | none => false

theorem judging_the_deadline_on_the_clock_commits_past_it :
    expiredOnClock 1 ⟨none, some 5⟩ = false ∧ expiredAt 1 ⟨7, 9, 0⟩ ⟨none, some 5⟩ = true := by
  decide

/-- Mutation: a catalog write admitted on a shard other than home. -/
def admitAnywhere (shard anchorOwner : Nat) (homeOnly : Bool) : Option Refusal :=
  if anchorOwner ≠ shard then some (.moved anchorOwner) else none

theorem admitting_a_catalog_write_off_home :
    admitAnywhere 2 2 true = none ∧ admitAt 2 2 true = some (.moved 0) := by
  decide

/-- Mutation (the code before 69d4bd95b5; the shell's "reroute it"): home moves a home-only write anchored at another
shard's place to that shard, as it moves any request. -/
def admitAtReroute (shard anchorOwner : Nat) (homeOnly : Bool) : Option Refusal :=
  if anchorOwner ≠ shard then some (.moved anchorOwner)
  else if shard ≠ 0 ∧ homeOnly = true then some (.moved 0) else none

/-- A home-only write anchored at shard 1's place: rerouted, it bounces home, `Moved`, home until the two reroutes run
out and is answered `Moved` (Busy, retryable, never definite), admitted nowhere; refused at home, it is answered the
definite refusal on its first attempt. -/
theorem rerouting_a_home_only_write_anchored_elsewhere_never_refuses_it_definitely :
    laneRun admitAtReroute true 1 2 = .refused (.moved 1) ∧ isDefinite (.moved 1) = false ∧
      admitAtReroute 1 1 true = some (.moved 0) ∧
      laneRun admitAt true 1 2 = .refused (.homeOnlyAnchorElsewhere 1) := by
  decide

/-- Mutation: a timed cross-shard write admitted (`admit_cross` without its `window.before` refusal). -/
def admitsCrossUntimed (homeOnly timed : Bool) : Bool := !homeOnly

theorem admitting_a_timed_cross_shard_write : admitsCrossUntimed false true = true ∧ admitsCross false true = false := by
  decide

end Controls

end RTDB.Multi.WriteKinds
