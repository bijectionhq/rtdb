import Std
import RTDB.Multi.OwnWake

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V7 (with V1, V5, V9, §6.8, §9 "Moving a shard to stage 2"): the version lease and the beacon.

(a) No version above, and no time above, the lease home holds goes to a shard whose stream lives in its own database:
`take` and the cross-shard slot path run `check_lease`, which admits a grant only within the lease, and home holds a
lease only once a `VersionLease` committed in home's log (`leased`, from `append_group`), as the maximum of the
committed ones' bounds, never lowered.
(b) A home resuming over a log holding a lease resumes above both bounds (`Home::open`;
`RTDB.Multi.OwnWake.a_new_home_grants_above_the_old_lease`), so it grants nothing at or below them again.
(c) After a takeover each moved shard is unknown through the old lease (`unknown_through`): it counts as complete through
a version at or below it only once its stream's head reaches that version (V1: nothing lower lands after), or once a
frame above the lease landed and cleared it (`below_lost_lease`, `landed_own`). The beacon is such a frame: a version the
new home takes fresh, above its resumed last, hence above the old lease.
(d) The frames home owes a moved participant (§6.8) are owed again ahead of anything owed since when a port gives them
back (`remail`), and the shard's own log admits a frame only above its stream's head (`admit_batch`), so they land at the
versions home chose, in version order with the shard's own frames, each once.
(e) Home's log admits no frame of a moved shard above its `Stream` (`in_home_log`).

Production correspondence (`shells/version-lease.json`):
- `writer/src/multi/shard/home/own.rs`: `Home::{check_lease, beacon, landed_own, remail}`, `OwnStreams::leased`.
- `writer/src/multi/shard/home.rs`: `Home::{open, take, append_group, grant_slot_for, admit_batch, in_home_log}`.
-/

namespace RTDB.Multi.VersionLease

/-! ## (a) Grants within the lease -/

structure Lease where
  through : Nat
  time : Nat
  deriving DecidableEq

/-- `check_lease`: a grant's last version and time within the lease home holds; none before its first. -/
def checkLease (lease : Option Lease) (last time : Nat) : Bool :=
  match lease with
  | some l => decide (last ≤ l.through) && decide (time ≤ l.time)
  | none => false

theorem a_grant_to_an_own_log_shard_lies_within_the_lease (lease : Option Lease) (last time : Nat)
    (h : checkLease lease last time = true) : ∃ l, lease = some l ∧ last ≤ l.through ∧ time ≤ l.time := by
  cases lease with
  | none => simp [checkLease] at h
  | some l =>
    simp only [checkLease, Bool.and_eq_true, decide_eq_true_eq] at h
    exact ⟨l, rfl, h.1, h.2⟩

/-- `leased`: home takes a committed lease, keeping the larger of each bound. -/
def leased (lease : Option Lease) (through time : Nat) : Lease :=
  match lease with
  | some l => ⟨max l.through through, max l.time time⟩
  | none => ⟨through, time⟩

/-- The lease home holds after the committed `VersionLease` records `records`, from a held lease `acc`. -/
def hold (acc : Lease) (records : List Lease) : Option Lease :=
  records.foldl (fun held r => some (leased held r.through r.time)) (some acc)

/-- Home holds the maximum of the committed leases' bounds: never a bound no committed record reached. -/
theorem home_holds_the_maximum_of_the_committed_leases : ∀ (records : List Lease) (acc : Lease),
    hold acc records = some ⟨records.foldl (fun m r => max m r.through) acc.through,
      records.foldl (fun m r => max m r.time) acc.time⟩
  | [], acc => rfl
  | r :: rest, acc => home_holds_the_maximum_of_the_committed_leases rest ⟨max acc.through r.through, max acc.time r.time⟩

theorem foldl_max_ge (f : Lease → Nat) : ∀ (records : List Lease) (m : Nat), m ≤ records.foldl (fun m r => max m (f r)) m
  | [], m => Nat.le_refl m
  | r :: rest, m => Nat.le_trans (Nat.le_max_left m (f r)) (foldl_max_ge f rest (max m (f r)))

/-- The lease home holds never falls as more leases commit. -/
theorem the_lease_home_holds_never_falls (acc : Lease) (records : List Lease) :
    ∃ l, hold acc records = some l ∧ acc.through ≤ l.through ∧ acc.time ≤ l.time := by
  refine ⟨_, home_holds_the_maximum_of_the_committed_leases records acc, ?_, ?_⟩
  · exact foldl_max_ge (fun r => r.through) records acc.through
  · exact foldl_max_ge (fun r => r.time) records acc.time

/-! ## (b) and (c): the resume, the unknown floor and the beacon -/

/-- `below_lost_lease`: unknown through `floor`, and the stream's head short of `v`. -/
def belowLost (unknown head : Option Nat) (v : Nat) : Bool :=
  match unknown with
  | some floor => decide (v ≤ floor) && !(match head with
    | some h => decide (v ≤ h)
    | none => false)
  | none => false

/-- Completeness through a version at or below the old lease holds only once the stream's head reaches it. -/
theorem an_old_lease_version_is_complete_only_once_the_head_reaches_it (floor v : Nat) (head : Option Nat)
    (hv : v ≤ floor) (complete : belowLost (some floor) head v = false) : ∃ h, head = some h ∧ v ≤ h := by
  cases head with
  | none => simp [belowLost, hv] at complete
  | some h =>
    have hle : v ≤ h := by
      cases hd : decide (v ≤ h) with
      | true => exact of_decide_eq_true hd
      | false =>
        have hc : belowLost (some floor) (some h) v = true := by simp [belowLost, hv, hd]
        rw [hc] at complete
        exact absurd complete Bool.true_ne_false
    exact ⟨h, rfl, hle⟩

/-- `landed_own`: a landed frame raises the head, and clears the unknown floor once above it. -/
def landUnknown (unknown : Option Nat) (f : Nat) : Option Nat :=
  match unknown with
  | some floor => if floor < f then none else some floor
  | none => none

/-- A frame above the old lease clears it: nothing is below a lost lease any more. -/
theorem a_frame_above_the_old_lease_clears_it (floor f : Nat) (head : Option Nat) (above : floor < f) (v : Nat) :
    belowLost (landUnknown (some floor) f) head v = false := by
  simp [landUnknown, above, belowLost]

/-- `Home::open` resumes above the old lease (`resumeLast`), and the beacon takes the next version: it lies above the
old lease, so its landing clears the unknown floor (V5, V7). -/
theorem the_beacon_lies_above_the_old_lease_and_clears_it (last floor : Nat) (head : Option Nat) (v : Nat) :
    floor < RTDB.Multi.OwnWake.resumeLast last floor + 1 ∧
      belowLost (landUnknown (some floor) (RTDB.Multi.OwnWake.resumeLast last floor + 1)) head v = false :=
  ⟨RTDB.Multi.OwnWake.a_new_home_grants_above_the_old_lease last floor,
    a_frame_above_the_old_lease_clears_it floor _ head (RTDB.Multi.OwnWake.a_new_home_grants_above_the_old_lease last floor) v⟩

/-! ## (d) Owed frames land in order, once -/

/-- `remail`: batches given back are owed ahead of what was owed since. -/
def remail (givenBack later : List Nat) : List Nat := givenBack ++ later

theorem frames_given_back_are_owed_first_in_their_order (givenBack later : List Nat) :
    (remail givenBack later).take givenBack.length = givenBack := by
  simp [remail]

/-- `admit_batch`: a batch is admitted to the stream only in version order and above the stream's head. -/
def admits (head : Nat) (batch : List Nat) : Prop := batch.Pairwise (· < ·) ∧ ∀ b ∈ batch, head < b

/-- Appending an admitted batch to a stream in version order whose versions lie at or below its head keeps it in
version order: the owed frames land at the versions home chose, in order with the shard's own, each once. -/
theorem an_admitted_batch_keeps_the_stream_in_version_order (stream batch : List Nat) (head : Nat)
    (ordered : stream.Pairwise (· < ·)) (atHead : ∀ a ∈ stream, a ≤ head) (h : admits head batch) :
    (stream ++ batch).Pairwise (· < ·) := by
  refine List.pairwise_append.mpr ⟨ordered, h.1, ?_⟩
  intro a ha b hb
  have h1 := atHead a ha
  have h2 := h.2 b hb
  omega

/-- A version once landed is never admitted again. -/
theorem a_landed_version_is_never_admitted_again (stream batch : List Nat) (head v : Nat)
    (atHead : ∀ a ∈ stream, a ≤ head) (landed : v ∈ stream) (h : admits head batch) : v ∉ batch := by
  intro hv
  have h1 := atHead v landed
  have h2 := h.2 v hv
  omega

/-! ## (e) Home's log holds no moved frame above `Stream` -/

/-- `in_home_log`: a batch of a moved stream is refused once a frame lies above its `Stream`. -/
def inHomeLog (since : Option Nat) (batch : List Nat) : Bool :=
  match since with
  | some s => !batch.any (fun v => decide (s < v))
  | none => true

theorem home_s_log_admits_no_moved_frame_above_stream (s : Nat) (batch : List Nat)
    (h : inHomeLog (some s) batch = true) : ∀ v ∈ batch, v ≤ s := by
  intro v hv
  have hn : batch.any (fun v => decide (s < v)) = false := by
    simpa [inHomeLog] using h
  have hv' : ¬ (decide (s < v) = true) := by
    intro hlt
    have hany : batch.any (fun v => decide (s < v)) = true := List.any_eq_true.mpr ⟨v, hv, hlt⟩
    rw [hn] at hany
    exact Bool.false_ne_true hany
  simp only [decide_eq_true_eq] at hv'
  omega

/-! ## Controls -/

namespace Controls

/-- Mutation: a grant admitted past the lease while a renewal is in flight. -/
def checkLeaseRenewing (renewing : Bool) (lease : Option Lease) (last time : Nat) : Bool :=
  renewing || checkLease lease last time

theorem granting_while_renewing_grants_past_the_lease :
    checkLeaseRenewing true (some ⟨10, 100⟩) 12 50 = true ∧ checkLease (some ⟨10, 100⟩) 12 50 = false := by
  decide

/-- Mutation: a new home resuming at its log's last version, ignoring the lease: its next grant, 4, the old home may
have granted. -/
theorem resuming_at_the_log_s_last_regrants_the_old_lease :
    3 + 1 ≤ 10 ∧ 10 < RTDB.Multi.OwnWake.resumeLast 3 10 + 1 := by
  decide

/-- Mutation: completeness without `below_lost_lease`: version 9 of the old lease, which the stream does not show, is
taken complete. -/
theorem dropping_below_lost_lease_takes_a_hole_for_a_frame :
    belowLost (some 10) none 9 = true ∧ belowLost none none 9 = false := by
  decide

/-- Mutation: a beacon at or below the old lease clears nothing: version 9 stays unknown. -/
theorem a_beacon_at_the_lease_leaves_it_unknown :
    belowLost (landUnknown (some 10) 10) (some 7) 9 = true ∧ belowLost (landUnknown (some 10) 11) (some 7) 9 = false := by
  decide

/-- Mutation: home's log admitting a moved shard's frame above `Stream`. -/
theorem admitting_a_moved_frame_above_stream_splits_the_stream :
    inHomeLog (some 4) [3, 6] = false ∧ inHomeLog (some 4) [3] = true := by
  decide

end Controls

end RTDB.Multi.VersionLease
