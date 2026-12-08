import Std
import RTDB.Multi.Completeness
import RTDB.Multi.ParkHandBack

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V5, V1, V3, §9 step 4 ("closed by H's next frame"): a refused batch's versions are holes at once, and a lost
submission's at the shard's next frame.

The task names `verification/future/ShardedOrder.tla`'s `Refuse`/`Lose`/`Pass` actions. That parked study models no
outstanding sets, so this is a Lean model over `RTDB.Multi.Completeness`'s home instead, whose `release`, `append` and
`fence` steps are `Home::{release, append_group, fence}` on the outstanding sets.

(a) A batch home refuses (`Stale`, or `Overloaded` through the trim gate) takes every version it names, frames and
released alike, out of its shard's outstanding set in the same step. It is a `release` of them all. So once nothing
lower is outstanding, `completeness(s, v)` answers true through them.
(b) When a frame of `s` at `w` lands (`HomeState::passed`), no version `≤ w` of `s` stays outstanding, the stream's last
is `w`, and no later frame of `s` lands at or below `w` (`Completeness.done_lasts`). So a lower version left unwritten
is never appended later.
(c) On a submission whose outcome is unknown, the shard writer sends home nothing: `attempt` returns the error and
`transact_batch` marks the writer `uncertain`. The versions stay outstanding through every step of home's that does
not close them: a frame of `s` at or above them, their release, or a fence of `s` through them.
(d) Before it decides another batch, an uncertain writer catches up (`settle` → `catch_up`). It folds what home holds
of its stream above `stream_applied`, so its applied stream becomes home's, and its next decision sees the lost batch
exactly when it landed (V3).
(e) At N = 1 nothing here runs: no shard writer, no outstanding set.

Production correspondence (`shells/refused-holes.json`):
- `rust/crates/writer/src/multi/shard/home.rs`: `Home::append_group`'s refusal (`refuse`), its append (`passed`, the
  stream's last), `Home::release`.
- `rust/crates/writer/src/multi/shard/writer.rs`: `ShardWriter::{transact_batch, attempt, settle, catch_up,
  close_holes}`, the `uncertain` flag (`onSubmitError`, `settle`).
- `rust/crates/writer/src/multi/shard/port.rs`: `is_definite`.
-/

namespace RTDB.Multi.RefusedHoles

open RTDB.Multi.Completeness
open RTDB.Multi.ParkHandBack (top le_top top_le)

/-! ## (a) A refused batch -/

/-- `append_group`'s refusal of `s`'s batch naming `vs`: every version leaves the outstanding set at once. -/
def refuse (h : Home) (s : Nat) (vs : List Nat) : Home :=
  ⟨h.last, upd h.outstanding s ((h.outstanding s).filter (fun x => decide (x ∉ vs))), h.head⟩

theorem a_refusal_is_a_release_of_every_named_version (h : Home) (s : Nat) (vs : List Nat) :
    h.step (.release s vs) = some (refuse h s vs) := rfl

theorem every_refused_version_leaves_at_once (h : Home) (s : Nat) (vs : List Nat) :
    ∀ x ∈ vs, x ∉ (refuse h s vs).outstanding s := by
  intro x hx hmem
  have hmem' : x ∈ upd h.outstanding s ((h.outstanding s).filter (fun x => decide (x ∉ vs))) s := hmem
  rw [upd_self, List.mem_filter] at hmem'
  exact (of_decide_eq_true hmem'.2) hx

/-- Once nothing lower than `v` but the refused versions was outstanding, completeness answers true through `v`. -/
theorem a_refused_batch_completes_its_shard {h : Home} {s v : Nat} {vs : List Nat} (taken : v ≤ h.last)
    (covered : ∀ x ∈ h.outstanding s, x ≤ v → x ∈ vs) : complete (refuse h s vs) s v = true := by
  have hall : ((refuse h s vs).outstanding s).all (fun x => decide (v < x)) = true := by
    rw [List.all_eq_true]
    intro x hx
    have hx' : x ∈ upd h.outstanding s ((h.outstanding s).filter (fun x => decide (x ∉ vs))) s := hx
    rw [upd_self, List.mem_filter] at hx'
    apply decide_eq_true
    by_cases le : x ≤ v
    · exact absurd (covered x hx'.1 le) (of_decide_eq_true hx'.2)
    · omega
  have hlast : decide (v ≤ (refuse h s vs).last) = true := decide_eq_true taken
  unfold complete
  rw [hlast, hall]
  simp

/-! ## (b) A landed frame passes every lower version -/

theorem an_appended_frame_passes_every_lower_version {h h' : Home} {s w : Nat} (step : h.step (.append s w) = some h') :
    (∀ x ∈ h'.outstanding s, w < x) ∧ h'.head s = some w := by
  simp only [Home.step] at step
  split at step
  · cases step
    refine ⟨?_, ?_⟩
    · intro x hx
      simp only [upd_self, List.mem_filter, decide_eq_true_eq] at hx
      exact hx.2
    · simp only [upd_self]
  · cases step

/-- (b) A version of `s` at or below a landed frame's is never appended later: the stream's next frame lies above. -/
theorem a_lower_version_is_never_appended_later {h h' h'' : Home} {s w : Nat} (step : h.step (.append s w) = some h')
    (es : List Event) (r : h'.run es = some h'') : ∀ x, Event.append s x ∈ es → w < x :=
  (done_lasts s w es h' h'' (Or.inl ⟨w, (an_appended_frame_passes_every_lower_version step).2, Nat.le_refl w⟩) r).2

/-! ## (c) A lost submission's versions stay outstanding -/

/-- Whether home's step `e` closes `s`'s outstanding version `x`. -/
def closes (s x : Nat) : Event → Bool
  | .take _ _ => false
  | .append t w => decide (t = s) && decide (x ≤ w)
  | .release t vs => decide (t = s) && decide (x ∈ vs)
  | .fence t through => decide (t = s) && decide (x ≤ through)

theorem step_keeps_outstanding {h h' : Home} {e : Event} {s x : Nat} (hx : x ∈ h.outstanding s)
    (open_ : closes s x e = false) (step : h.step e = some h') : x ∈ h'.outstanding s := by
  cases e with
  | take t vs =>
    simp only [Home.step] at step
    split at step
    · cases step
      show x ∈ upd h.outstanding t (h.outstanding t ++ vs) s
      by_cases ht : s = t
      · subst ht
        rw [upd_self]
        exact List.mem_append.mpr (Or.inl hx)
      · rw [upd_other h.outstanding _ ht]
        exact hx
    · cases step
  | append t w =>
    simp only [Home.step] at step
    split at step
    · cases step
      show x ∈ upd h.outstanding t ((h.outstanding t).filter (fun y => decide (w < y))) s
      by_cases ht : s = t
      · subst ht
        have above : ¬ x ≤ w := by simpa [closes] using open_
        rw [upd_self, List.mem_filter]
        exact ⟨hx, decide_eq_true (by omega)⟩
      · rw [upd_other h.outstanding _ ht]
        exact hx
    · cases step
  | release t vs =>
    simp only [Home.step] at step
    cases step
    show x ∈ upd h.outstanding t ((h.outstanding t).filter (fun y => decide (y ∉ vs))) s
    by_cases ht : s = t
    · subst ht
      have kept : x ∉ vs := by simpa [closes] using open_
      rw [upd_self, List.mem_filter]
      exact ⟨hx, decide_eq_true kept⟩
    · rw [upd_other h.outstanding _ ht]
      exact hx
  | fence t through =>
    simp only [Home.step] at step
    split at step
    · cases step
      show x ∈ upd h.outstanding t ((h.outstanding t).filter (fun y => decide (through < y))) s
      by_cases ht : s = t
      · subst ht
        have above : ¬ x ≤ through := by simpa [closes] using open_
        rw [upd_self, List.mem_filter]
        exact ⟨hx, decide_eq_true (by omega)⟩
      · rw [upd_other h.outstanding _ ht]
        exact hx
    · cases step

/-- (c) A version outstanding when its submission's outcome is lost stays outstanding until a frame of its stream at or
above it lands, it is released, or a fence of its shard passes it. -/
theorem a_lost_version_stays_outstanding_until_closed (s x : Nat) : ∀ (es : List Event) (h h' : Home),
    x ∈ h.outstanding s → (∀ e ∈ es, closes s x e = false) → h.run es = some h' → x ∈ h'.outstanding s := by
  intro es
  induction es with
  | nil =>
    intro h h' hx _ r
    simp only [Home.run] at r
    cases r
    exact hx
  | cons e rest ih =>
    intro h h' hx open_ r
    simp only [Home.run] at r
    split at r
    · cases r
    · rename_i mid hs
      exact ih mid h' (step_keeps_outstanding hx (open_ e List.mem_cons_self) hs)
        (fun e' he' => open_ e' (List.mem_cons_of_mem _ he')) r

/-- The shard writer's view of its own stream: whether its last submission's outcome is unknown, and the versions of its
stream it folded, in order. -/
structure Writer where
  uncertain : Bool
  applied : List Nat

/-- `transact_batch` on a submission error: a definite refusal was home's own step; anything else marks the writer
uncertain. Either way the writer sends home nothing. -/
def onSubmitError (w : Writer) (definite : Bool) : Writer × List Event :=
  ({ w with uncertain := w.uncertain || !definite }, [])

theorem a_lost_submission_releases_nothing (w : Writer) (definite : Bool) : (onSubmitError w definite).2 = [] := rfl

theorem an_unknown_outcome_marks_the_writer_uncertain (w : Writer) : (onSubmitError w false).1.uncertain = true := by
  simp [onSubmitError]

/-! ## (d) The catch-up before the next decision -/

/-- `stream_applied`: the newest version of its stream the writer folded, 0 for none. -/
def appliedThrough (w : Writer) : Nat := top w.applied

/-- `catch_up`: folds home's frames of the stream above `stream_applied`, and the outcome is known. -/
def catchUp (w : Writer) (stream : List Nat) : Writer :=
  { uncertain := false, applied := w.applied ++ stream.filter (fun v => decide (appliedThrough w < v)) }

/-- `settle`, which `attempt` runs first. -/
def settle (w : Writer) (stream : List Nat) : Writer := if w.uncertain then catchUp w stream else w

theorem filter_keep {f : Nat → Bool} : ∀ {l : List Nat}, (∀ a ∈ l, f a = true) → l.filter f = l
  | [], _ => rfl
  | a :: rest, all => by
    have ha : f a = true := all a List.mem_cons_self
    have ih := filter_keep (fun b hb => all b (List.mem_cons_of_mem _ hb))
    simp [List.filter_cons, ha, ih]

/-- What home forwards above the writer's applied prefix is the rest of its stream. -/
theorem forwarded_is_the_rest {p q : List Nat} (rising : (p ++ q).Pairwise (· < ·)) (positive : ∀ v ∈ q, 1 ≤ v) :
    (p ++ q).filter (fun v => decide (top p < v)) = q := by
  rw [List.filter_append]
  have hp : p.filter (fun v => decide (top p < v)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro a ha
    have := le_top a p ha
    simp only [decide_eq_true_eq]
    omega
  have hq : q.filter (fun v => decide (top p < v)) = q := by
    apply filter_keep
    intro b hb
    have across := (List.pairwise_append.mp rising).2.2
    have bound : top p ≤ b - 1 := top_le (b - 1) p (fun a ha => by
      have := across a ha b hb
      omega)
    have := positive b hb
    exact decide_eq_true (by omega)
  rw [hp, hq, List.nil_append]

/-- (d) An uncertain writer's applied stream is home's once it settles, given that it folded a prefix of home's stream
(it applies only frames home appended), which rises (V1) and holds no version 0. -/
theorem a_settled_writer_holds_home_s_stream {w : Writer} {rest : List Nat}
    (rising : (w.applied ++ rest).Pairwise (· < ·)) (positive : ∀ v ∈ rest, 1 ≤ v) (unknown : w.uncertain = true) :
    (settle w (w.applied ++ rest)).applied = w.applied ++ rest := by
  rw [settle, if_pos unknown]
  show w.applied ++ (w.applied ++ rest).filter (fun v => decide (top w.applied < v)) = w.applied ++ rest
  rw [forwarded_is_the_rest rising positive]

/-- (d, V3) The next decision sees the lost batch's version exactly when it landed. -/
theorem the_next_decision_sees_the_lost_batch_iff_it_landed {w : Writer} {rest : List Nat}
    (rising : (w.applied ++ rest).Pairwise (· < ·)) (positive : ∀ v ∈ rest, 1 ≤ v) (unknown : w.uncertain = true)
    (v : Nat) : v ∈ (settle w (w.applied ++ rest)).applied ↔ v ∈ w.applied ++ rest := by
  rw [a_settled_writer_holds_home_s_stream rising positive unknown]

theorem a_settled_writer_is_certain {w : Writer} (stream : List Nat) (unknown : w.uncertain = true) :
    (settle w stream).uncertain = false := by
  rw [settle, if_pos unknown]
  rfl

/-! ## Controls -/

namespace Controls

def busy : Home := ⟨6, fun s => if s = 1 then [4, 5] else [], fun _ => none⟩

/-- Mutation: a refused batch keeps its versions outstanding; completeness then waits for a fence. -/
theorem keeping_a_refused_batch_outstanding_blocks_completeness :
    complete busy 1 5 = false ∧ complete (refuse busy 1 [4, 5]) 1 5 = true := by
  decide

/-- Mutation: a lost submission's versions released at the shard's catch-up: completeness then answers through a
version whose frame may still land. -/
theorem releasing_a_lost_version_completes_through_a_frame_still_in_flight :
    complete (refuse busy 1 [4, 5]) 1 5 = true ∧ complete busy 1 5 = false := by
  decide

/-- Mutation: a landing clears every outstanding version, above it too; the shard's next granted frame is then refused. -/
def appendClearing (h : Home) (s w : Nat) : Home := ⟨h.last, upd h.outstanding s [], upd h.head s (some w)⟩

theorem clearing_above_the_landed_frame_refuses_the_next_one :
    ((appendClearing busy 1 4).step (.append 1 5)).isNone = true ∧
      ((busy.step (.append 1 4)).bind (fun h => h.step (.append 1 5))).isSome = true := by
  decide

/-- Mutation: the next batch decided without the catch-up; a landed lost batch is then missed. -/
def settleSkipping (w : Writer) (stream : List Nat) : Writer := w

theorem skipping_the_catch_up_misses_a_landed_batch :
    3 ∉ (settleSkipping ⟨true, [1, 2]⟩ [1, 2, 3]).applied ∧ 3 ∈ (settle ⟨true, [1, 2]⟩ [1, 2, 3]).applied := by
  decide

end Controls

end RTDB.Multi.RefusedHoles
