import Std
import RTDB.Multi.OwnWake

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 stage 2 (§3, §8 merge step 2, §9 split step 1, V1, V5, V9): a lost own-log append is resolved definitely.

(a) While an append to a shard's own log whose answer was lost is unresolved, home takes the shard as complete through
no version at or above a lost one (`OwnStreams::lost_through` in `complete_through` and `completeness`).
(b) It is resolved only from a read of the log after a takeover that fenced every earlier seat (the port's
`recover_lost`, the writer's `reopen`, `fail_over_own` with the shard's epoch fence): nothing the old seat appends lands
after, so a lost frame the read holds landed and one it does not hold never lands. The read starts below the lowest
lost version (`lost_floor`), so it holds every lost frame that landed.
(c) A lost frame home owed that did not land is owed again (`refused_own`), one that landed is reported landed, and
`landed_own` forwards each version at most once however often it is reported.
(d) A copied adopted tail past `U` is refused (`copied_within`) before the receiver applies or appends anything.

Production correspondence (`shells/lost-own.json`):
- `rust/crates/writer/src/multi/shard/home/own.rs`: `OwnStreams::lost_through`, `Home::{lost_own, lost_mail_own,
  lost_floor, resolve_lost_own, landed_own}`.
- `rust/crates/writer/src/multi/shard/home.rs`: `Home::complete_through`, `ShardPort::completeness` for `Home`.
- `rust/crates/writer/src/multi/shard/own_log.rs`: `OwnLogPort::{recover_held, reopen}`, `fail_over_own`,
  `copied_within`, `adopt_own`, `merge_own_into_home`.
-/

namespace RTDB.Multi.LostOwn

open RTDB.Multi.OwnWake (Log append takeOver an_old_seat_appends_nothing_after_the_takeover)

/-! ## (a) Completeness waits on every lost append -/

/-- `lost_through`: an unresolved lost append at or below `v`. -/
def lostThrough (lost : List Nat) (v : Nat) : Bool := lost.any (fun l => decide (l ≤ v))

/-- `completeness` with the lost check, over whatever else it requires (`rest`). -/
def complete (rest : Bool) (lost : List Nat) (v : Nat) : Bool := rest && !lostThrough lost v

theorem no_version_at_or_above_a_lost_append_is_complete (rest : Bool) (lost : List Nat) (l v : Nat)
    (hl : l ∈ lost) (hv : l ≤ v) : complete rest lost v = false := by
  have h : lostThrough lost v = true := by
    unfold lostThrough
    rw [List.any_eq_true]
    exact ⟨l, hl, by simp [hv]⟩
  simp [complete, h]

/-- With nothing lost, completeness is what it was. -/
theorem with_nothing_lost_completeness_is_unchanged (rest : Bool) (v : Nat) : complete rest [] v = rest := by
  simp [complete, lostThrough]

/-! ## (b) Resolution only after the takeover, from below the lowest lost version -/

/-- The resolution's read: the log's frames above `floor`. -/
def readAbove (floor : Nat) (frames : List Nat) : List Nat := frames.filter (fun v => decide (floor < v))

/-- After the takeover, a read of the log is what the log holds for good: nothing the old seat appends lands, so a
lost frame the read holds landed and one it does not hold never lands. -/
theorem the_read_after_the_takeover_is_final (l : Log) (late : List Nat) (floor : Nat) :
    readAbove floor (late.foldl (fun acc v => append acc l.epoch v) (takeOver l)).frames =
      readAbove floor (takeOver l).frames := by
  rw [an_old_seat_appends_nothing_after_the_takeover l late]

/-- `lost_floor`: the version below the lowest lost one. -/
def lostFloor (lost : List Nat) : Nat := (lost.foldl min (lost.headD 0)) - 1

theorem foldl_min_le (l : List Nat) : ∀ (start : Nat), l.foldl min start ≤ start := by
  induction l with
  | nil => intro start; exact Nat.le_refl _
  | cons x rest ih =>
    intro start
    rw [List.foldl_cons]
    exact Nat.le_trans (ih (min start x)) (Nat.min_le_left _ _)

theorem foldl_min_le_mem (l : List Nat) : ∀ (start v : Nat), v ∈ l → l.foldl min start ≤ v := by
  induction l with
  | nil => intro start v h; simp at h
  | cons x rest ih =>
    intro start v h
    rw [List.foldl_cons]
    rcases List.mem_cons.mp h with hx | hr
    · rw [hx]
      exact Nat.le_trans (foldl_min_le rest (min start x)) (Nat.min_le_right _ _)
    · exact ih (min start x) v hr

/-- The read above `lost_floor` holds every lost frame the log holds: none that landed is taken for one that did not. -/
theorem the_read_from_the_lowest_lost_version_holds_every_lost_frame_that_landed (lost frames : List Nat) (v : Nat)
    (positive : ∀ l ∈ lost, 0 < l) (hl : v ∈ lost) (landed : v ∈ frames) : v ∈ readAbove (lostFloor lost) frames := by
  unfold readAbove lostFloor
  rw [List.mem_filter]
  refine ⟨landed, ?_⟩
  have hmin : lost.foldl min (lost.headD 0) ≤ v := foldl_min_le_mem lost _ v hl
  have hpos : 0 < v := positive v hl
  simp only [decide_eq_true_eq]
  omega

/-! ## (c) Each lost frame is owed again or reported landed, and forwarded at most once -/

/-- `resolve_lost_own`: the lost frames the read holds are reported landed; the owed ones it does not hold are owed
again (`refused_own`). -/
def reportedLanded (lost read : List Nat) : List Nat := lost.filter (fun v => decide (v ∈ read))
def owedAgain (mail read : List Nat) : List Nat := mail.filter (fun v => decide (v ∉ read))

theorem a_lost_owed_frame_is_landed_or_owed_again_never_both (lost mail read : List Nat) (v : Nat)
    (owed : v ∈ mail) (inLost : v ∈ lost) :
    (v ∈ reportedLanded lost read ∧ v ∉ owedAgain mail read) ∨ (v ∉ reportedLanded lost read ∧ v ∈ owedAgain mail read) := by
  unfold reportedLanded owedAgain
  by_cases hr : v ∈ read
  · left
    simp [List.mem_filter, inLost, hr]
  · right
    simp [List.mem_filter, owed, hr]

/-- Occurrences of `v`. -/
def occ (v : Nat) : List Nat → Nat
  | [] => 0
  | x :: rest => (if x = v then 1 else 0) + occ v rest

theorem occ_append (v : Nat) (l r : List Nat) : occ v (l ++ r) = occ v l + occ v r := by
  induction l with
  | nil => simp [occ]
  | cons x rest ih => simp [occ, ih, Nat.add_assoc]

theorem occ_zero_of_not_mem (v : Nat) : ∀ (l : List Nat), v ∉ l → occ v l = 0 := by
  intro l
  induction l with
  | nil => intro _; rfl
  | cons x rest ih =>
    intro h
    have hx : x ≠ v := fun e => h (by simp [e])
    have hr : v ∉ rest := fun m => h (by simp [m])
    simp [occ, hx, ih hr]

/-- `landed_own`'s forward: a version already forwarded is not forwarded again. -/
def forward (fwd : List Nat) (x : Nat) : List Nat := if x ∈ fwd then fwd else fwd ++ [x]

theorem forward_keeps_once (fwd : List Nat) (x v : Nat) (h : occ v fwd ≤ 1) : occ v (forward fwd x) ≤ 1 := by
  unfold forward
  by_cases hx : x ∈ fwd
  · rw [if_pos hx]
    exact h
  · rw [if_neg hx, occ_append]
    by_cases hv : x = v
    · rw [hv] at hx
      rw [occ_zero_of_not_mem v fwd hx]
      simp [occ, hv]
    · simp [occ, hv, h]

/-- A frame reported landed any number of times, by its port's recovery and by its writer's reopen, is forwarded at
most once. -/
theorem a_landed_frame_is_forwarded_at_most_once (reports : List Nat) (v : Nat) :
    ∀ (fwd : List Nat), occ v fwd ≤ 1 → occ v (reports.foldl forward fwd) ≤ 1 := by
  induction reports with
  | nil => intro fwd h; exact h
  | cons x rest ih =>
    intro fwd h
    rw [List.foldl_cons]
    exact ih (forward fwd x) (forward_keeps_once fwd x v h)

/-! ## (d) The copied tail's bound comes first -/

/-- `adopt_own` and `merge_own_into_home`: the copied tail is checked against `U` before the receiver applies it. -/
def adopt (bytes unpublished : Nat) (state : List Nat) (tail : List Nat) : Except String (List Nat) :=
  if unpublished < bytes then .error "rtdb.shard/tail-over-u" else .ok (state ++ tail)

theorem a_tail_past_u_is_refused_before_anything_is_applied (bytes unpublished : Nat) (state tail : List Nat)
    (over : unpublished < bytes) : adopt bytes unpublished state tail = .error "rtdb.shard/tail-over-u" := by
  simp [adopt, over]

/-! ## Controls -/

namespace Controls

/-- Mutation: completeness without the lost check. -/
def completeWithoutLost (rest : Bool) (lost : List Nat) (v : Nat) : Bool := rest

theorem dropping_the_lost_check_takes_a_lost_version_complete :
    completeWithoutLost true [4] 6 = true ∧ complete true [4] 6 = false := by
  decide

/-- Mutation: the lost frames resolved before the takeover; the old seat's lost frame lands after the read, which
reported it missing, so it is owed again though it landed. -/
theorem resolving_before_the_takeover_misses_a_late_landing :
    readAbove 3 (⟨2, [4]⟩ : Log).frames = [4] ∧ readAbove 3 (append ⟨2, [4]⟩ 2 5).frames = [4, 5] ∧
      owedAgain [5] (readAbove 3 (⟨2, [4]⟩ : Log).frames) = [5] := by
  decide

/-- Mutation: the stream read from above the highest lost version misses a lower lost frame that landed. -/
def highestFloor (lost : List Nat) : Nat := (lost.foldl max 0) - 1

theorem reading_from_the_highest_lost_version_misses_a_landed_one :
    4 ∉ readAbove (highestFloor [4, 7]) [4, 7] ∧ 4 ∈ readAbove (lostFloor [4, 7]) [4, 7] := by
  decide

/-- Mutation: a landed frame forwarded each time it is reported. -/
theorem forwarding_every_report_forwards_twice :
    occ 5 ([5, 5].foldl (fun fwd x => fwd ++ [x]) []) = 2 ∧ occ 5 ([5, 5].foldl forward []) = 1 := by
  decide

/-- Mutation: `U` checked after the receiver applied the tail. -/
def adoptCheckingAfter (bytes unpublished : Nat) (state tail : List Nat) : List Nat × Bool :=
  (state ++ tail, decide (unpublished < bytes))

theorem checking_u_after_applying_leaves_the_tail_applied :
    adoptCheckingAfter 9 4 [1] [2] = ([1, 2], true) ∧ adopt 9 4 [1] [2] = .error "rtdb.shard/tail-over-u" := by
  refine ⟨by decide, ?_⟩
  simp [adopt]

end Controls

end RTDB.Multi.LostOwn
