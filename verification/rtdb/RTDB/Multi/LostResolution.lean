import Std
import RTDB.Multi.Completeness

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §3 steps 5-6, §5, V5, V9: a shard writer resolves every submission whose outcome it lost, as today's
`recover_writer` resolves an `Unknown`.

(a) A submission that fails with anything but a definite refusal (`is_definite`: home's `Stale`, the trim gate's
`Overloaded`, home's `SHARD_LATE`) is followed by `reopen_lost(before)`, `before` read off `stream_applied` before the
submission. `Home::reopen` refuses a writer whose epochs are no longer current, then, for a shard other than home, commits
`Home::fence(shard)` (a `Place` of its ranges under `epoch + 1`) before it reads the stream's end
(`HomeLog::stream_end(shard, after)`). From the fence's commit `admit_batch` refuses every frame of the old epoch (V9,
`RTDB.Multi.ShardFence`), so the frames of the old epoch read then are exactly those that will ever land
(`no_old_frame_lands_after_the_fence`, `the_end_read_after_the_fence_is_final`).
(b) The writer folds exactly those frames (`recover_decoded` over `reopened.landed`), answers each request whose frame
landed by the receipt at its own version and key, and every other request by the submission's error
(`terminal_error`), and holds the fence's epoch (`hold_epoch(reopened.epoch)`), which is the current one
(`a_request_is_answered_by_a_receipt_iff_its_frame_landed`, `the_writer_holds_the_current_epoch`).
(c) Retired (a timed write is one record, answered as in (b)).
(d) After the resolution no version the batch was granted is outstanding at home: the fence drops every outstanding
version of the shard at or below its `Place` (`outstanding.retain(|version| *version > fenced.through)`), and every
version the batch was granted lies below that `Place`, which takes a fresh version above every one taken before
(`Sequencer::took`; a premise here) (`no_granted_version_is_outstanding_after_the_fence`).
(e) A definite refusal asks no reopen, so no needless fence gates the shard's grants; a port that cannot reopen leaves
the writer as today's path leaves it: the attempt fails with the submission's error and `transact_batch` marks the writer
uncertain (`uncertain |= !is_definite`), so its next attempt catches up first (`settle`)
(`a_definite_refusal_asks_no_reopen`, `a_lost_outcome_asks_a_reopen`, `a_failed_reopen_is_today_s_catch_up`,
`a_resolved_submission_leaves_the_writer_certain`).

Scope: (a) and (d) are proved for a shard other than home, the only one `Home::reopen` fences. Home's own writer
(`shard == ShardId::HOME`) is reopened without a fence and its stream's end read at once; see the question under the task
in PROOF-TASKS.md. Premises, bound in the shell, not modelled: home is its log's one appender, so a lost append of a
group has landed or never will once a later append of home's (the fence's `Place`) commits, as in
`RTDB.Multi.LostEnding`; `recover_decoded` releases one receipt per landed transaction frame, at its version and key.

Production correspondence (`shells/lost-resolution.json`; the definite set and the uncertain flag also in
`shells/refused-holes.json`, the fence's drop in `shells/shard-fence.json`, the held epoch in `shells/reader-epoch.json`):
- `rust/crates/writer/src/multi/shard/writer.rs`: `ShardWriter::{transact_batch, attempt, append_control_frame,
  reopen_lost, stream_applied}`.
- `rust/crates/writer/src/multi/shard/port.rs`: `is_definite`.
- `rust/crates/writer/src/multi/shard/home.rs`: `<Home as ShardPort>::reopen`, `Home::fence`.
-/

namespace RTDB.Multi.LostResolution

/-! ## (a) The fence commits before the stream's end is read -/

/-- What home holds of one shard's stream above `before`: the placement map's current epoch of the shard, and the frames
landed there, as `(epoch, version)` in landing order. -/
structure Stream where
  epoch : Nat
  landed : List (Nat × Nat)
  deriving DecidableEq

inductive Event where
  /-- A frame at `v` under epoch `e` reaches home's append: `admit_batch` admits it only under the current epoch. -/
  | arrive (e v : Nat)
  /-- `Home::fence`'s `Place` commits: the shard's epoch is bumped. -/
  | fence

def Stream.step (s : Stream) : Event → Stream
  | .arrive e v => if e = s.epoch then { s with landed := s.landed ++ [(e, v)] } else s
  | .fence => { s with epoch := s.epoch + 1 }

def Stream.run (s : Stream) (events : List Event) : Stream := events.foldl Stream.step s

/-- `stream_end` read for the submission of epoch `e`: its frames that landed, in landing order. -/
def readEnd (s : Stream) (e : Nat) : List Nat := (s.landed.filter (fun f => decide (f.1 = e))).map Prod.snd

theorem a_step_never_lowers_the_epoch (s : Stream) (event : Event) : s.epoch ≤ (s.step event).epoch := by
  cases event with
  | arrive e v =>
    by_cases current : e = s.epoch
    · have stepped : s.step (.arrive e v) = { s with landed := s.landed ++ [(e, v)] } := by
        simp only [Stream.step]
        rw [if_pos current]
      rw [stepped]
      exact Nat.le_refl _
    · have stepped : s.step (.arrive e v) = s := by
        simp only [Stream.step]
        rw [if_neg current]
      rw [stepped]
      exact Nat.le_refl _
  | fence => exact Nat.le_succ _

/-- One step after the fence of epoch `e` adds no frame of `e`. -/
theorem a_step_after_the_fence_adds_no_old_frame {s : Stream} {e : Nat} (fenced : e < s.epoch) (event : Event) :
    readEnd (s.step event) e = readEnd s e := by
  cases event with
  | arrive e' v =>
    by_cases current : e' = s.epoch
    · have stepped : s.step (.arrive e' v) = { s with landed := s.landed ++ [(e', v)] } := by
        simp only [Stream.step]
        rw [if_pos current]
      rw [stepped]
      have other : ¬ e' = e := by
        intro same
        rw [same] at current
        omega
      simp [readEnd, other]
    · have stepped : s.step (.arrive e' v) = s := by
        simp only [Stream.step]
        rw [if_neg current]
      rw [stepped]
  | fence => rfl

/-- (a) Once the fence of epoch `e` committed, no frame of `e` lands, whatever follows. -/
theorem no_old_frame_lands_after_the_fence :
    ∀ (later : List Event) (s : Stream) (e : Nat), e < s.epoch → readEnd (s.run later) e = readEnd s e
  | [], _, _, _ => rfl
  | event :: rest, s, e, fenced => by
    have raised : e < (s.step event).epoch := Nat.lt_of_lt_of_le fenced (a_step_never_lowers_the_epoch s event)
    have tail := no_old_frame_lands_after_the_fence rest (s.step event) e raised
    unfold Stream.run at tail ⊢
    rw [List.foldl_cons, tail]
    exact a_step_after_the_fence_adds_no_old_frame fenced event

/-- `Home::reopen` for a shard other than home whose epoch `e` is current: the fence commits, then the end is read. -/
def reopen (s : Stream) (e : Nat) : Stream × List Nat :=
  let fenced := s.step .fence
  (fenced, readEnd fenced e)

/-- (a) The frames the reopen reads are exactly the submission's frames that will ever land. -/
theorem the_end_read_after_the_fence_is_final {s : Stream} {e : Nat} (current : s.epoch = e) (later : List Event) :
    readEnd ((reopen s e).1.run later) e = (reopen s e).2 := by
  have fenced : e < (reopen s e).1.epoch := by
    show e < s.epoch + 1
    rw [current]
    exact Nat.lt_succ_self _
  exact no_old_frame_lands_after_the_fence later (reopen s e).1 e fenced

/-! ## (b) The answers and the epoch -/

inductive Answer where
  | receipt (version key : Nat)
  | error
  deriving DecidableEq

/-- `attempt`'s answer to a request planned at `version` with `key`: the receipt at its own version and key among those
the reopen released, else the submission's error. -/
def answer (receipts : List (Nat × Nat)) (version key : Nat) : Answer :=
  if (version, key) ∈ receipts then .receipt version key else .error

/-- (b) A request is answered by a receipt iff its frame landed, and by the submission's error otherwise. -/
theorem a_request_is_answered_by_a_receipt_iff_its_frame_landed (receipts : List (Nat × Nat)) (version key : Nat) :
    (answer receipts version key = .receipt version key ↔ (version, key) ∈ receipts) ∧
      ((version, key) ∉ receipts → answer receipts version key = .error) := by
  refine ⟨⟨?_, ?_⟩, ?_⟩
  · intro answered
    by_cases found : (version, key) ∈ receipts
    · exact found
    · unfold answer at answered
      rw [if_neg found] at answered
      cases answered
  · intro found
    unfold answer
    rw [if_pos found]
  · intro missing
    unfold answer
    rw [if_neg missing]

/-- (b) The writer holds the fence's epoch, `epoch + 1`, which is the current one: its next batch is not stale. -/
theorem the_writer_holds_the_current_epoch {s : Stream} {e : Nat} (current : s.epoch = e) :
    (reopen s e).1.epoch = e + 1 := by
  show s.epoch + 1 = e + 1
  rw [current]

/-! ## (d) No granted version stays outstanding -/

open RTDB.Multi.Completeness in
/-- (d) The fence's `Place` at `through` drops every outstanding version of the shard at or below it, so no version the
lost batch was granted, each below the `Place`, stays outstanding. -/
theorem no_granted_version_is_outstanding_after_the_fence {h h' : Home} {shard through : Nat} {granted : List Nat}
    (fenced : h.step (.fence shard through) = some h') (below : ∀ g ∈ granted, g ≤ through) :
    ∀ g ∈ granted, g ∉ h'.outstanding shard := by
  intro g hg mem
  simp only [Home.step] at fenced
  by_cases taken : through ≤ h.last
  · rw [if_pos taken] at fenced
    have same := Option.some.inj fenced
    rw [← same] at mem
    have kept : g ∈ upd h.outstanding shard ((h.outstanding shard).filter (fun x => decide (through < x))) shard := mem
    rw [upd_self, List.mem_filter] at kept
    exact absurd (of_decide_eq_true kept.2) (Nat.not_lt.mpr (below g hg))
  · rw [if_neg taken] at fenced
    cases fenced

/-! ## (e) A definite refusal, a lost outcome and a port that cannot reopen -/

inductive Failure where
  /-- `is_definite`: nothing of the submission is appended, now or later. -/
  | definite
  /-- Any other failure: the outcome is unknown. -/
  | unknown

/-- What a failed submission leaves: whether a reopen (a fence) was asked, whether the batch was resolved, and whether
the writer is left uncertain. -/
structure Handled where
  reopened : Bool
  resolved : Bool
  uncertain : Bool
  deriving DecidableEq

/-- `attempt`'s submission arm and `transact_batch`'s `uncertain |= !is_definite`: `reopen` is `reopen_lost`'s result,
`none` where the port could not reopen. -/
def handle (failure : Failure) (reopen : Option (List Nat)) : Handled :=
  match failure, reopen with
  | .definite, _ => ⟨false, false, false⟩
  | .unknown, some _ => ⟨true, true, false⟩
  | .unknown, none => ⟨true, false, true⟩

theorem a_definite_refusal_asks_no_reopen (reopen : Option (List Nat)) :
    (handle .definite reopen).reopened = false ∧ (handle .definite reopen).uncertain = false := by
  cases reopen <;> exact ⟨rfl, rfl⟩

theorem a_lost_outcome_asks_a_reopen (reopen : Option (List Nat)) : (handle .unknown reopen).reopened = true := by
  cases reopen <;> rfl

/-- (e) A port that cannot reopen leaves today's path: unresolved, the writer uncertain, so its next attempt catches up. -/
theorem a_failed_reopen_is_today_s_catch_up : handle .unknown none = ⟨true, false, true⟩ := rfl

theorem a_resolved_submission_leaves_the_writer_certain (landed : List Nat) :
    (handle .unknown (some landed)).resolved = true ∧ (handle .unknown (some landed)).uncertain = false :=
  ⟨rfl, rfl⟩

/-! ## Controls -/

namespace Controls

/-- Epoch 3 current, nothing landed yet. -/
def lost : Stream := ⟨3, []⟩

/-- Mutation: the stream's end read before the fence commits: a late frame of the old epoch then lands unread. -/
def reopenReadingFirst (s : Stream) (e : Nat) : Stream × List Nat := (s.step .fence, readEnd s e)

theorem reading_the_end_before_the_fence_misses_a_late_frame :
    (reopenReadingFirst lost 3).2 = [] ∧ readEnd ((lost.step (.arrive 3 7)).step .fence) 3 = [7] ∧
      readEnd ((reopen lost 3).1.run [.arrive 3 7]) 3 = [] := by
  decide

/-- Mutation: a request answered by any receipt of its key: a request at 8 whose frame did not land takes the receipt of
the frame at 7. -/
def answerByKey (receipts : List (Nat × Nat)) (version key : Nat) : Answer :=
  match receipts.find? (fun r => decide (r.2 = key)) with
  | some r => .receipt r.1 key
  | none => .error

theorem answering_by_key_answers_a_request_that_did_not_land :
    answerByKey [(7, 1)] 8 1 = .receipt 7 1 ∧ answer [(7, 1)] 8 1 = .error := by
  decide

/-- Mutation: the fence keeps the old epoch's outstanding versions: a granted version that did not land stays
outstanding, and completeness through it stalls. -/
def unfenced : Completeness.Home := ⟨9, fun _ => [5], fun _ => none⟩

theorem keeping_a_granted_version_stalls_completeness :
    Completeness.complete unfenced 1 5 = false ∧
      Completeness.complete
        ⟨9, Completeness.upd unfenced.outstanding 1 ((unfenced.outstanding 1).filter (fun x => decide (9 < x))),
          unfenced.head⟩ 1 5 = true := by
  decide

/-- Mutation: a reopen after a definite refusal: a needless fence gates every shard's grants. -/
def handleAlways (failure : Failure) (reopen : Option (List Nat)) : Handled :=
  match reopen with
  | some _ => ⟨true, true, false⟩
  | none => ⟨true, false, true⟩

theorem reopening_after_a_definite_refusal_fences :
    (handleAlways .definite (some [])).reopened = true ∧ (handle .definite (some [])).reopened = false := by
  decide

end Controls

end RTDB.Multi.LostResolution
