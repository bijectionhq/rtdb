import Logkeeper.KeyHome
import RTDB.Reclaim.CheckpointReplayClosure
import RTDB.Reclaim.CheckpointSourceHandoff
import RTDB.Reclaim.CheckpointMetadataRetention
import RTDB.Reclaim.ReplicaTrimAdmission
import RTDB.Reclaim.Step

namespace RTDB.Reclaim

def TrimSafe (s : State) (through : Position) : Prop :=
  ∀ pos, 0 < pos → pos ≤ through → ¬ s.reach (.pos pos)

private noncomputable def maxPrefix (safe : Nat → Prop) : Nat → Nat
  | 0 => 0
  | n + 1 => by
    classical
    exact if safe (n + 1) then n + 1 else maxPrefix safe n

private theorem maxPrefix_safe (safe : Nat → Prop) (zero : safe 0) (n : Nat) :
    safe (maxPrefix safe n) := by
  classical
  induction n with
  | zero => exact zero
  | succ n ih =>
    by_cases h : safe (n + 1)
    · simp [maxPrefix, h]
    · simpa [maxPrefix, h] using ih

private theorem maxPrefix_max (safe : Nat → Prop) (n t : Nat) (bounded : t ≤ n)
    (eligible : safe t) : t ≤ maxPrefix safe n := by
  classical
  induction n with
  | zero => simpa [maxPrefix] using bounded
  | succ n ih =>
    by_cases h : safe (n + 1)
    · simpa [maxPrefix, h] using bounded
    · have ne : t ≠ n + 1 := fun same => h (same ▸ eligible)
      have lo : t ≤ n := by omega
      simpa [maxPrefix, h] using ih lo

noncomputable def trimBound (s : State) : Position := maxPrefix (TrimSafe s) s.head

theorem trim_bound_safe (s : State) : TrimSafe s (trimBound s) := by
  exact maxPrefix_safe (TrimSafe s)
    (fun n positive zero => False.elim (Nat.not_lt_zero 0 (Nat.lt_of_lt_of_le positive zero))) s.head

theorem trim_bound_max {s : State} {through : Position} (applied : through ≤ s.head)
    (safe : TrimSafe s through) : through ≤ trimBound s :=
  maxPrefix_max (TrimSafe s) s.head through applied safe

def recoverySuffix (through : Position) (suffix : Option Position) : Prop :=
  suffix = some (through + 1)

structure ClosureComplete (s : State) (id : RootId) (checkpoint : Position) : Prop where
  root : ∃ value ckpt, s.live id value ∧ value.owner = .recovery ckpt ∧
    recoverySuffix checkpoint value.target.suffix ∧ s.known value.target

theorem recovery_suffix_reached {s : State} {id : RootId} {checkpoint p : Position}
    (complete : ClosureComplete s id checkpoint) (later : checkpoint < p)
    (applied : p ≤ s.head) : s.reach (.pos p) := by
  obtain ⟨root, _, live, _, suffix, _⟩ := complete.root
  apply Reach.seed
  exact Or.inr (Or.inr ⟨id, root, live, Or.inr (Or.inr ⟨checkpoint + 1, p, suffix, rfl, Nat.succ_le_of_lt later, applied⟩)⟩)

theorem recovery_not_trimmed {s : State} {id : RootId} {checkpoint p : Position}
    (complete : ClosureComplete s id checkpoint) (later : checkpoint < p) (applied : p ≤ s.head) :
    ¬ p ≤ trimBound s := by
  intro trimmed
  exact trim_bound_safe s p (Nat.lt_of_le_of_lt (Nat.zero_le checkpoint) later) trimmed (recovery_suffix_reached complete later applied)

theorem authenticated_checkpoint_dependencies {s : State} {id : RootId} {root : Root}
    {image : RTDB.Core.ObjectName} {required : Names} (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (complete : ∀ name, required name → Reach s.edges (· = .obj image) name) :
    Subset required s.reach := by
  intro name member
  have pin : s.reach (.obj image) :=
    .seed (Or.inr (Or.inr ⟨id, root, live, Or.inl imagePinned⟩))
  exact closure_least
    (edges := s.edges) (closed := s.reach)
    (fun x (here : x = .obj image) => here.symm ▸ pin)
    (fun _ _ reaches edge => .edge reaches edge) name (complete name member)

theorem authenticated_replay_dependencies {s : State} {id : RootId} {root : Root}
    {checkpoint : Position} {image : RTDB.Core.ObjectName}
    {baseReads : Names} {tailReads : Position → Names}
    (complete : ClosureComplete s id checkpoint) (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (baseEdges : ∀ name, baseReads name → Reach s.edges (· = .obj image) name)
    (tailEdges : ∀ position, checkpoint < position → position ≤ s.head →
      ∀ name, tailReads position name → Reach s.edges (· = .pos position) name) :
    Subset (fun name => baseReads name ∨
      ∃ position, checkpoint < position ∧ position ≤ s.head ∧ tailReads position name) s.reach := by
  intro name required
  rcases required with inBase | ⟨position, later, applied, inTail⟩
  · exact authenticated_checkpoint_dependencies live imagePinned baseEdges name inBase
  · have retained := recovery_suffix_reached complete later applied
    exact closure_least (edges := s.edges) (closed := s.reach)
      (fun x (here : x = .pos position) => here.symm ▸ retained)
      (fun _ _ reaches edge => .edge reaches edge) name (tailEdges position later applied name inTail)

theorem active_recovery_survives_trim {s : State} {id : RootId} {checkpoint : Position}
    (complete : ClosureComplete s id checkpoint) (inv : s.inv)
    (inHistory : checkpoint < s.head) : s.floor ≤ checkpoint := by
  apply Classical.byContradiction
  intro passed
  have reached := recovery_suffix_reached (p := checkpoint + 1) complete
    (Nat.lt_succ_self checkpoint) (Nat.succ_le_of_lt inHistory)
  have past := Nat.succ_le_of_lt (Nat.lt_of_not_ge passed)
  exact inv.2.1 (checkpoint + 1) (Nat.zero_lt_succ _) past reached

def sourceCode (coord : RTDB.Core.Coord) : Nat :=
  (coord.t - RTDB.Core.tMin).toNat * 18446744073709551616 + coord.ord

private theorem mixed_radix_order {atime btime : Int} {aord bord : Nat}
    (aOrdinal : aord < 18446744073709551616) (bOrdinal : bord < 18446744073709551616) :
    atime < btime ∨ atime = btime ∧ aord < bord ↔
      atime * 18446744073709551616 + aord < btime * 18446744073709551616 + bord := by
  omega

theorem source_code_order {a b : RTDB.Core.Coord}
    (aTime : RTDB.Core.tMin ≤ a.t) (bTime : RTDB.Core.tMin ≤ b.t)
    (aOrdinal : a.ord < 18446744073709551616) (bOrdinal : b.ord < 18446744073709551616) :
    a < b ↔ sourceCode a < sourceCode b := by
  change (a.t < b.t ∨ a.t = b.t ∧ a.ord < b.ord) ↔ _
  have code (coord : RTDB.Core.Coord) (time : RTDB.Core.tMin ≤ coord.t) :
      (sourceCode coord : Int) = (coord.t - RTDB.Core.tMin) * 18446744073709551616 + coord.ord := by
    simp [sourceCode, Int.toNat_of_nonneg (Int.sub_nonneg.mpr time)]
  have timeEq : a.t - RTDB.Core.tMin = b.t - RTDB.Core.tMin ↔ a.t = b.t := by
    constructor
    · intro shifted
      simpa using congrArg (· + RTDB.Core.tMin) shifted
    · intro equal
      rw [equal]
  rw [← @Int.ofNat_lt (sourceCode a) (sourceCode b), code a aTime, code b bTime]
  simpa only [Int.sub_lt_sub_right_iff, timeEq] using
    mixed_radix_order (atime := a.t - RTDB.Core.tMin) (btime := b.t - RTDB.Core.tMin) aOrdinal bOrdinal

def trimBoundSrc (resolved firstReached : Option Nat) : Option Nat :=
  resolved.bind fun watermark =>
    match firstReached with
    | none => some watermark
    | some 0 => none
    | some (Nat.succ before) => some (min watermark before)

theorem trim_bound_src_safe {resolved firstReached : Option Nat} {through : Nat}
    (allowed : trimBoundSrc resolved firstReached = some through) :
    (∃ watermark, resolved = some watermark ∧ through ≤ watermark) ∧
      ∀ retained, firstReached = some retained → through < retained := by
  cases resolved with
  | none => simp [trimBoundSrc] at allowed
  | some watermark =>
    cases firstReached with
    | none =>
      simp [trimBoundSrc] at allowed
      subst through
      exact ⟨⟨watermark, rfl, Nat.le_refl _⟩, by simp⟩
    | some retained =>
      cases retained with
      | zero => simp [trimBoundSrc] at allowed
      | succ before =>
        simp [trimBoundSrc] at allowed
        subst through
        refine ⟨⟨watermark, rfl, Nat.min_le_left _ _⟩, ?_⟩
        intro retained same
        have eq := Option.some.inj same
        subst retained
        exact Nat.lt_succ_of_le (Nat.min_le_right _ _)


def resolvedSourceTrimBound (resolved : Nat) (firstRequired : Option Nat) : Option Nat :=
  trimBoundSrc (some resolved) firstRequired

theorem retained_trie_payload_is_reached {s : State} {id : RootId} {root : Root}
    {image : RTDB.Core.ObjectName} {tries : List (CheckpointReplayClosure.Trie Name)}
    {trie : CheckpointReplayClosure.Trie Name} (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (complete : ∀ file ∈ CheckpointReplayClosure.closure tries, Reach s.edges (· = .obj image) file)
    (recorded : trie ∈ tries) (required : CheckpointReplayClosure.payloadRequired trie) :
    s.reach trie.data ∧ s.reach trie.metadata := by
  have capturedReach : Subset (· ∈ CheckpointReplayClosure.closure tries) s.reach :=
    authenticated_checkpoint_dependencies live imagePinned complete
  have both := CheckpointReplayClosure.a_required_payload_keeps_both_files recorded required
  exact ⟨capturedReach _ both.1, capturedReach _ both.2⟩

theorem retained_trie_artefact_is_reached {s : State} {id : RootId} {root : Root}
    {image : RTDB.Core.ObjectName} {tries : List (CheckpointReplayClosure.Trie Name)}
    {trie : CheckpointReplayClosure.Trie Name} {file : Name} (live : s.live id root)
    (imagePinned : .obj image ∈ root.target.names)
    (complete : ∀ file ∈ CheckpointReplayClosure.closure tries, Reach s.edges (· = .obj image) file)
    (recorded : trie ∈ tries) (usable : trie.state ≠ .garbage) (attached : file ∈ trie.artefacts) :
    s.reach file := by
  have capturedReach : Subset (· ∈ CheckpointReplayClosure.closure tries) s.reach :=
    authenticated_checkpoint_dependencies live imagePinned complete
  exact capturedReach _ (CheckpointReplayClosure.a_usable_member_keeps_its_artefact recorded usable attached)

end RTDB.Reclaim

namespace RTDB.Reclaim.Residual

/-- A durable residual intent projects one key from the CAS-merged lease record.
A missing region, transient failure or live key supplies no tombstone. -/
inductive Wait where
  | pending
  | untilTime (deadline : Nat)
  deriving DecidableEq

open Logkeeper.KeyHome

/-- The final pair of successful reads for this path, after the keeper
answer. A fresh primary recheck may follow the secondary. An interrupted
observation, damaged replica or pre-answer sample cannot settle the probe. -/
def retirementAfter (run : Run) (answer : Nat) : Option (Nat × Nat) → Bool
  | none => false
  | some (p, s) => decide (answer ≤ p ∧ answer ≤ s ∧
      observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .retired)

example (run : Run) (answer : Nat) : ¬ retirementAfter run answer none := by
  simp [retirementAfter]

theorem retirement_after_read {run : Run} {answer p s : Nat}
    (seen : retirementAfter run answer (some (p, s))) :
    answer ≤ p ∧ answer ≤ s ∧ (run.h p).primary = .retired ∧
      bothBucketsRetired (run.h s) = true := by
  simp only [retirementAfter, decide_eq_true_eq] at seen
  obtain ⟨hp, hs, pair⟩ := seen
  obtain ⟨clean, primary, secondary⟩ := (observe_retired_iff_both_retired _).mp pair
  exact ⟨hp, hs, primary, (bothBucketsRetired_iff _).mpr
    ⟨clean, run.secondary_retired_implies_primary_retired s secondary, secondary⟩⟩

/-- A delayed primary refusal cannot release a still-live secondary. -/
theorem partial_probe_waits {run : Run} {answer p s : Nat}
    (partialCopy : (run.h s).secondary ≠ .retired) :
    ¬ retirementAfter run answer (some (p, s)) := by
  intro seen
  exact partialCopy ((bothBucketsRetired_iff _).mp (retirement_after_read seen).2.2.2).2.2

def reopen (run : Run) (answer : Nat) (samples : Option (Nat × Nat))
    (previous upper duration : Nat) : Wait :=
  if retirementAfter run answer samples then .untilTime (max previous (upper + duration)) else .pending

/-- The prior attempt may have lost its reply across a split. The retry
reads only this generation's primary. After a successful follow a second
restart can still fail to read a damaged secondary. A successful fresh
pair starts the lease wait, even if a different sender landed the copy. -/
theorem interrupted_reopen {run : Run} {p s retry done answer a b : Nat}
    (seen : observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .unsettled)
    (later : p ≤ retry) (follow : Followed run retry done)
    (restart : done ≤ answer) (first : answer ≤ a) (second : answer ≤ b)
    (previous upper duration : Nat) :
    reopen run answer (some (a, b)) previous upper duration =
      if (run.h b).damaged then .pending else .untilTime (max previous (upper + duration)) := by
  have terminalAt := (run.interrupted_close seen later).1
  have primary := (follow.erased terminalAt (Nat.le_trans restart first)).1
  have secondary := (follow.erased terminalAt (Nat.le_trans restart second)).2
  cases damage : (run.h b).damaged <;>
    simp [reopen, retirementAfter, first, second, primary, secondary, damage, observeVerdict]

/-- Fair service only supplies eventual bucket convergence. This still
requires a later scheduled observation and a witnessed lease deadline. -/
theorem fair_retry_samples {run : Run} {p s healed : Nat}
    (seen : observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .unsettled)
    (hp : p ≤ healed) (hs : s ≤ healed)
    (clean : ∀ t, healed ≤ t → (run.h t).damaged = false)
    (fair : ∀ t, healed ≤ t → Copy (run.h t).secondary (run.h t).primary →
      ∃ u, t ≤ u ∧ (run.h u).secondary ≠ (run.h t).secondary) :
    ∃ done, ∀ a b, done ≤ a → done ≤ b → retirementAfter run done (some (a, b)) := by
  obtain ⟨done, _, stable⟩ := run.interrupted_converges seen hp hs clean fair
  refine ⟨done, ?_⟩
  intro a b ha hb
  have pa := (observe_retired_iff_both_retired _).mp (stable a ha)
  have pb := (observe_retired_iff_both_retired _).mp (stable b hb)
  simp only [retirementAfter, decide_eq_true_eq]
  exact ⟨ha, hb, (observe_retired_iff_both_retired _).mpr ⟨pb.1, pa.2.1, pb.2.2⟩⟩

/-- Split the distinct pending row at a continuously registered identity.
Indices are initial predecessors, successors, final predecessors, committed
bypasses and newly introduced predecessors. The split is at the winning
CAS, even if its answer is lost. A retry in place, failed prefix match,
uncommitted write or restart leaves both lists unchanged (zero steps).
A crossing can come from an older scan or a non-Unsettled sample. Rotating
ahead ++ [target] ++ passed to the back puts exactly suffix before ahead. -/
inductive LeaseRounds : List Nat → List Nat → List Nat → Nat → Nat → Prop where
  | stop (ahead behind) : LeaseRounds ahead behind ahead 0 0
  | append {ahead behind finalAhead n debt} (id : Nat)
      (rest : LeaseRounds ahead (behind ++ [id]) finalAhead n debt) :
      LeaseRounds ahead behind finalAhead n debt
  | settle {ahead behind : List Nat} {finalAhead n debt} (keep : Nat → Bool)
      (rest : LeaseRounds (ahead.filter keep) (behind.filter keep) finalAhead n debt) :
      LeaseRounds ahead behind finalAhead n debt
  | rotate {served ahead behind finalAhead n debt} (unsettled : Nat → Bool)
      (full : (List.filter unsettled served).length = 16)
      (rest : LeaseRounds ahead (behind ++ served) finalAhead n debt) :
      LeaseRounds (served ++ ahead) behind finalAhead (n + 1) debt
  | cross {ahead passed suffix finalAhead : List Nat} {n debt}
      (rest : LeaseRounds (suffix ++ ahead) passed finalAhead n debt) :
      LeaseRounds ahead (passed ++ suffix) finalAhead n (suffix.length + debt)

theorem lease_bypass_cost {ahead behind finalAhead n debt}
    (steps : LeaseRounds ahead behind finalAhead n debt) :
    finalAhead.length + 16 * n ≤ ahead.length + debt := by
  induction steps with
  | stop => simp
  | append _ _ ih => exact ih
  | settle keep _ ih =>
    exact Nat.le_trans ih (Nat.add_le_add_right (List.length_filter_le keep _) _)
  | rotate unsettled full _ ih =>
    have spent := Nat.le_trans (Nat.le_of_eq full.symm) (List.length_filter_le unsettled _)
    rw [List.length_append]
    omega
  | cross _ ih =>
    rw [List.length_append] at ih
    omega

private theorem in_budget (ahead tail : List Nat) (target limit : Nat)
    (room : ahead.length < limit) : target ∈ (ahead ++ target :: tail).take limit := by
  induction ahead generalizing limit with
  | nil =>
    cases limit with
    | zero => omega
    | succ n => simp
  | cons x xs ih =>
    cases limit with
    | zero => omega
    | succ n =>
      simp only [List.length_cons] at room
      exact List.mem_cons.mpr (.inr (ih n (by omega)))

/-- The scan spends budget only on Unsettled probes. No target dispatch
constructor or unused round credit. The tail can be completely unknown. -/
theorem fourth_round_attempt {ahead behind finalAhead rotations debt}
    (steps : LeaseRounds ahead behind finalAhead rotations debt)
    (budget : ahead.length + debt < 16 * (rotations + 1))
    (eligible : Nat → Bool) (target : Nat) (tail : List Nat) (fresh : eligible target = true) :
    target ∈ ((finalAhead ++ target :: tail).filter eligible).take 16 := by
  have cost := lease_bypass_cost steps
  have bound := List.length_filter_le eligible finalAhead
  rw [List.filter_append, List.filter_cons_of_pos fresh]
  exact in_budget _ _ _ _ (by omega)

theorem three_bypasses_suffice {ahead behind finalAhead : List Nat}
    (capacity : ahead.length + 1 + behind.length ≤ 64)
    (steps : LeaseRounds ahead behind finalAhead 3 0) :
    finalAhead.length < 16 := by
  have := lease_bypass_cost steps
  omega

/-- Only probes through the target are needed. The installed port must
actually be polled for each budgeted item in this observed prefix. A
returned None with no port installed cannot discharge this condition. -/
def ServicedScan (target start : Nat) (polled : Nat → Nat → Prop) : Prop :=
  ∃ ahead behind finalAhead rotations debt, ∃ eligible : Nat → Bool,
    LeaseRounds ahead behind finalAhead rotations debt ∧
    ahead.length + debt < 16 * (rotations + 1) ∧
    eligible target = true ∧
    ∀ id ∈ ((finalAhead ++ [target]).filter eligible).take 16,
      ∃ retry, start ≤ retry ∧ polled id retry

theorem ServicedScan.attempt {target start : Nat} {polled : Nat → Nat → Prop}
    (scan : ServicedScan target start polled) :
    ∃ retry, start ≤ retry ∧ polled target retry := by
  obtain ⟨_, _, _, _, _, eligible, steps, budget, fresh, polls⟩ := scan
  exact polls target (fourth_round_attempt steps budget eligible target [] fresh)

/-- Prefix replay after cancellation, or sorting the row on each read,
leaves the seventeenth address out on every invocation. -/
example (invocations : Nat) :
    ∀ batch ∈ List.replicate invocations ((List.range 17).take 16), 16 ∉ batch := by
  intro batch selected
  induction invocations with
  | zero => simp at selected
  | succ n ih =>
    rw [List.replicate_succ] at selected
    rcases List.mem_cons.mp selected with same | tail
    · subst batch
      decide
    · exact ih tail

/-- The scan projections and port observations are fixed independently
of bucket service. Correspondence with the running host remains external.
A failed or interrupted scan cannot spend a bypass. Even a polled call
may fail before service resumes. No successful call is assumed to exist. -/
theorem scheduled_retry_samples {run : Run} {p s healed : Nat}
    (seen : observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .unsettled)
    (hp : p ≤ healed) (hs : s ≤ healed)
    (clean : ∀ t, healed ≤ t → (run.h t).damaged = false)
    (target : Nat) (polled : Nat → Nat → Prop)
    (scans : ∀ t, healed ≤ t → Copy (run.h t).secondary (run.h t).primary →
      ∀ start, t ≤ start →
        (∃ u, t ≤ u ∧ (run.h u).secondary ≠ (run.h t).secondary) ∨
        ServicedScan target start polled)
    (service : ∀ t, healed ≤ t → Copy (run.h t).secondary (run.h t).primary →
      ∃ start, t ≤ start ∧ ∀ retry, start ≤ retry → polled target retry →
        (∃ u, t ≤ u ∧ (run.h u).secondary ≠ (run.h t).secondary) ∨
        ∃ u, retry ≤ u ∧ Followed run retry u) :
    ∃ done, ∀ a b, done ≤ a → done ≤ b → retirementAfter run done (some (a, b)) := by
  apply fair_retry_samples seen hp hs clean
  intro t ht lag
  obtain ⟨start, afterLag, responsive⟩ := service t ht lag
  rcases scans t ht lag start afterLag with moved | window
  · exact moved
  obtain ⟨retry, afterStart, actual⟩ := window.attempt
  rcases responsive retry afterStart actual with moved | ⟨u, landed, followed⟩
  · exact moved
  have later := Nat.le_trans afterLag afterStart
  have terminalAt := (run.interrupted_close seen (Nat.le_trans hp (Nat.le_trans ht later))).1
  have copied := (followed.erased terminalAt (Nat.le_refl u)).2
  refine ⟨u, Nat.le_trans later landed, ?_⟩
  intro same
  rw [← same, copied] at lag
  cases lag

def discharged (lower : Nat) : Wait → Prop
  | .pending => False
  | .untilTime deadline => deadline ≤ lower

theorem restart_release {run : Run} {answer previous upper duration lower : Nat}
    {samples : Option (Nat × Nat)}
    (release : discharged lower (reopen run answer samples previous upper duration)) :
    (∃ p s, samples = some (p, s) ∧ answer ≤ p ∧ answer ≤ s ∧
      (run.h p).primary = .retired ∧ bothBucketsRetired (run.h s) = true) ∧
      previous ≤ lower ∧ upper + duration ≤ lower := by
  unfold reopen at release
  split at release
  · rename_i seen
    refine ⟨?_, ?_⟩
    · cases samples with
      | none => simp [retirementAfter] at seen
      | some pair =>
        obtain ⟨p, s⟩ := pair
        exact ⟨p, s, rfl, retirement_after_read seen⟩
    · change max previous (upper + duration) ≤ lower at release
      omega
  · exact False.elim release

/-- The outstanding lease began before regional confirmation. The witnessed
upper bound is sampled after confirmation, including on a restarted pass. -/
theorem cached_key_expired {run : Run} {answer previous upper duration lower start : Nat}
    {samples : Option (Nat × Nat)} (issued : start ≤ upper)
    (release : discharged lower (reopen run answer samples previous upper duration)) :
    start + duration ≤ lower :=
  Nat.le_trans (Nat.add_le_add_right issued duration) (restart_release release).2.2

example (run : Run) : ¬ discharged 100 (reopen run 0 none 0 1 4) := by
  simp [reopen, retirementAfter, discharged]

example (run : Run) (cuts : Option (Nat × Nat)) (seen : retirementAfter run 0 cuts) :
    ¬ discharged 4 (reopen run 0 cuts 0 1 4) ∧ discharged 5 (reopen run 0 cuts 0 1 4) := by
  simp [reopen, seen, discharged]

/-- Consume the authenticated successor links in order. Segment identities
remain distinct when several predecessors contribute zero positions. -/
def reaches (predecessor : Nat → Option Nat) (parent : Nat) : Nat → List Nat → Prop
  | head, [] => head = parent
  | head, next :: rest =>
    head ≠ parent ∧ predecessor head = some next ∧ reaches predecessor parent next rest

theorem same_walk {pred : Nat → Option Nat} {parent head : Nat} {left right : List Nat}
    (a : reaches pred parent head left) (b : reaches pred parent head right) :
    left = right := by
  induction left generalizing head right with
  | nil =>
    cases right with
    | nil => rfl
    | cons y ys => exact False.elim (b.1 a)
  | cons x xs ih =>
    cases right with
    | nil => exact False.elim (a.1 b)
    | cons y ys =>
      have same : x = y := Option.some.inj (a.2.1.symm.trans b.2.1)
      subst y
      exact congrArg (List.cons x) (ih a.2.2 b.2.2)

example : reaches (fun n => some (n - 1)) 1 3 [2, 1] := by simp [reaches]
example : ¬ reaches (fun n => some (n - 1)) 1 3 [1] := by simp [reaches]

/-- A settled journal path must contain each authenticated link even when no
position distinguishes it from the next. The list excludes the head. -/
theorem journal_cannot_skip {pred : Nat → Option Nat} {parent head : Nat}
    {full journal : List Nat} (walk : reaches pred parent head full)
    (tile : reaches pred parent head journal) {id : Nat} (needed : id ∈ full) :
    id ∈ journal := by
  rw [← same_walk walk tile]
  exact needed

/-- A cold key may still be cached by any member reading an older root. -/
theorem every_reader_expired {run : Run} {answer previous upper duration lower : Nat}
    {samples : Option (Nat × Nat)}
    (readers : List Nat) (bounded : ∀ start ∈ readers, start ≤ upper)
    (release : discharged lower (reopen run answer samples previous upper duration)) :
    ∀ start ∈ readers, start + duration ≤ lower := by
  intro start member
  exact cached_key_expired (bounded start member) release

/-- Count intervening writes to this unsealed lease row, starting at zero.
Only an executed atomic store comparison records counts at GET and at
comparison. A sealed refusal, failed store or pre-send crash has no such
entry. A committed write with a lost reply still has one.
The counts are proof coordinates, never a comparison of opaque tags.
After the first match there is no obligation to issue more operations. -/
def LeaseWindow (attempt : Nat → Option (Nat × Nat)) : Prop :=
  ∀ i, i < 8 →
    (∀ j, j < i → ∃ read current, attempt j = some (read, current) ∧ read < current) →
    ∃ read current, attempt i = some (read, current) ∧ read ≤ current ∧ current < 8 ∧
      ∀ j earlier last, j < i → attempt j = some (earlier, last) → last ≤ read

theorem lease_window_match {attempt : Nat → Option (Nat × Nat)} (window : LeaseWindow attempt) :
    ∃ i < 8, ∃ tag, attempt i = some (tag, tag) := by
  by_contra missed
  have conflict : ∀ i, i < 8 → ∃ read current, attempt i = some (read, current) ∧
      read < current ∧ i < current ∧ current < 8 := by
    intro i
    induction i using Nat.strongRecOn with
    | ind i ih =>
      intro inside
      obtain ⟨read, current, sent, ordered, bounded, serial⟩ := window i inside (by
        intro j before
        obtain ⟨a, b, call, stale, _⟩ := ih j before (by omega)
        exact ⟨a, b, call, stale⟩)
      have stale : read < current := by
        have ne : read ≠ current := by
          intro same
          subst current
          exact missed ⟨i, inside, read, sent⟩
        omega
      refine ⟨read, current, sent, stale, ?_, bounded⟩
      by_cases zero : i = 0
      · omega
      obtain ⟨a, b, call, _, spent, _⟩ := ih (i-1) (by omega) (by omega)
      have := serial (i-1) a b (by omega) call
      omega
  obtain ⟨_, _, _, _, spent, bounded⟩ := conflict 7 (by decide)
  omega

/-- Cuts index the fixed database's actual raw LISTs, winning cursor
comparisons and target first polls. A winner records the source LIST cut,
input cursor and normalized names. Concurrent LISTs can overlap. Only
the winning reservations are ordered, including a no-write small batch. -/
def IdleWindow (runs : Nat → Address → Run) (db : Nat) (key : Address)
    (raw : Nat → Nat → List (Address × Option Nat))
    (winner : Nat → Nat → Option (Nat × Nat × List Nat))
    (poll : Nat → Address → Nat → Option Nat)
    (polled : Nat → Address → Nat → Prop) (start : Nat) : Prop :=
  ∃ (n : Nat) (scan reserve cursor : Nat → Nat) (names : Nat → List Nat),
    (∀ i < n, start ≤ scan i ∧ scan i ≤ reserve i ∧
      winner db (reserve i) = some (scan i, cursor i, names i)) ∧
    (∀ i j, i < j → j < n → scan i ≠ scan j ∧ reserve i < reserve j) ∧
    (∀ i < n, ∃ (ahead behind : List Nat) (arrivals : Nat → List Nat),
      (((runs db key).h (scan i)).primary = .retired →
        (key, none) ∈ raw (scan i) db ∨ (key, some 4) ∈ raw (scan i) db) ∧
      (∀ b ∈ retirementCandidates (raw (scan i) ((Idle.dispatch (ahead.length + 1)
        (ahead ++ db :: behind) arrivals).reverse.headD 0)), b.path ∈ names i)) ∧
    (∀ i < n, (names i).Pairwise (· < ·)) ∧
    (∀ i < n, ∀ x ∈ names i, x < 2^128) ∧
    (∀ i < n, cursor (i+1) = Sweep.advance (cursor i) (names i)) ∧
    (∀ i < n, ∀ time, poll db key (reserve i) = some time →
      reserve i ≤ time ∧ polled db key time) ∧
    Sweep.distance key.path (cursor 0) +
      Sweep.losses key.path cursor names (fun i => poll db key (reserve i)) n *
        (2^128 + key.path + 1) < n

theorem IdleWindow.attempt {runs : Nat → Address → Run} {db start : Nat} {key : Address}
    {raw : Nat → Nat → List (Address × Option Nat)}
    {winner : Nat → Nat → Option (Nat × Nat × List Nat)}
    {poll : Nat → Address → Nat → Option Nat} {polled : Nat → Address → Nat → Prop}
    (window : IdleWindow runs db key raw winner poll polled start)
    (installed : ((runs db key).h start).primary = .retired) :
    ∃ listed reserved retry c ids, start ≤ listed ∧ listed ≤ reserved ∧ reserved ≤ retry ∧
      winner db reserved = some (listed, c, ids) ∧ key.path ∈ Sweep.batch c ids ∧
      poll db key reserved = some retry ∧ polled db key retry := by
  obtain ⟨n, scan, reserve, cursor, names, source, _, lists, ordered, bounded,
    advanced, actual, paid⟩ := window
  have visible : ∀ i < n, key.path ∈ names i := by
    intro i hi
    obtain ⟨ahead, behind, arrivals, listed, normalized⟩ := lists i hi
    exact normalized key (Idle.discovered_turn ahead behind db arrivals (runs db) key
      installed (source i hi).1 (raw (scan i)) listed)
  obtain ⟨i, hi, selected, retry, called⟩ :=
    Sweep.first_poll key.path n cursor names (fun i => poll db key (reserve i))
      ordered bounded visible advanced paid
  obtain ⟨afterStart, afterList, won⟩ := source i hi
  obtain ⟨afterWin, reached⟩ := actual i hi retry called
  exact ⟨scan i, reserve i, retry, cursor i, names i, afterStart, afterList, afterWin,
    won, selected, called, reached⟩

example {poll : Nat → Address → Nat → Option Nat} {db other cut time : Nat} {key : Address}
    (_elsewhere : poll other key cut = some time) (silent : poll db key cut = none) :
    ¬ ∃ retry, poll db key cut = some retry := by simp [silent]

/-- A responsive provider need only apply a delivered conditional copy
when its observed secondary still matches. A race can consume revision
space instead. No reply from the sender is used. -/
theorem joint_retirement_progress {run : Run} {p s healed : Nat}
    (seen : observeVerdict ⟨(run.h p).primary, (run.h s).secondary, (run.h s).damaged⟩ = .unsettled)
    (hp : p ≤ healed) (hs : s ≤ healed)
    (clean : ∀ t, healed ≤ t → (run.h t).damaged = false)
    (runs : Nat → Address → Run) (db : Nat) (key : Address) (scope : runs db key = run)
    (raw : Nat → Nat → List (Address × Option Nat))
    (winner : Nat → Nat → Option (Nat × Nat × List Nat))
    (poll : Nat → Address → Nat → Option Nat) (polled : Nat → Address → Nat → Prop)
    (scans : ∀ start, healed ≤ start → (run.h start).secondary ≠ .retired →
      ∃ finish, start ≤ finish ∧
        ((∀ u, start ≤ u → u ≤ finish → (run.h u).secondary = (run.h start).secondary) →
          ServicedScan key.path start (fun id => polled db ⟨key.home, id⟩) ∨
          IdleWindow runs db key raw winner poll polled start))
    (responsive : ∀ retry, healed ≤ retry → polled db key retry →
      ∃ read inspect send, retry ≤ read ∧ read ≤ inspect ∧ inspect ≤ send ∧
        (Copy (run.h inspect).secondary (run.h read).primary →
          (run.h send).secondary = (run.h inspect).secondary →
          (run.h (send+1)).secondary = (run.h read).primary)) :
    ∃ done, ∀ a b, done ≤ a → done ≤ b → retirementAfter run done (some (a, b)) := by
  have changes (t retry : Nat) (ht : healed ≤ t)
      (enabled : Copy (run.h t).secondary (run.h t).primary)
      (later : t ≤ retry) (called : polled db key retry) :
      ∃ u, t ≤ u ∧ (run.h u).secondary ≠ (run.h t).secondary := by
    obtain ⟨read, inspect, send, began, first, second, applyCopy⟩ :=
      responsive retry (Nat.le_trans ht later) called
    apply Classical.byContradiction
    intro stalled
    have same (u : Nat) (after : t ≤ u) : (run.h u).secondary = (run.h t).secondary :=
      Classical.byContradiction fun ne => stalled ⟨u, after, ne⟩
    have primary (u : Nat) (after : t ≤ u) :=
      (run.interrupted_close seen (Nat.le_trans hp (Nat.le_trans ht after))).1
    have copy : Copy (run.h inspect).secondary (run.h read).primary := by
      rw [same inspect (by omega), primary read (by omega), ← primary t (Nat.le_refl _)]
      exact enabled
    have landed := applyCopy copy ((same send (by omega)).trans (same inspect (by omega)).symm)
    rw [same (send+1) (by omega), primary read (by omega)] at landed
    rw [landed] at enabled
    cases enabled
  refine scheduled_retry_samples seen hp hs clean key.path (fun id => polled db ⟨key.home, id⟩) ?_ ?_
  · intro t ht enabled start later
    by_cases moved : ∃ u, t ≤ u ∧ (run.h u).secondary ≠ (run.h t).secondary
    · exact Or.inl moved
    have same (u : Nat) (after : t ≤ u) : (run.h u).secondary = (run.h t).secondary :=
      Classical.byContradiction fun ne => moved ⟨u, after, ne⟩
    have lag : (run.h start).secondary ≠ .retired := by
      intro terminalAt
      rw [← same start later, terminalAt] at enabled
      cases enabled
    obtain ⟨_, _, scan⟩ := scans start (by omega) lag
    rcases scan (fun u hu _ => (same u (by omega)).trans (same start later).symm) with queue | idle
    · exact Or.inr queue
    have installed : ((runs db key).h start).primary = .retired := by
      rw [scope]
      exact (run.interrupted_close seen (by omega)).1
    obtain ⟨_, _, retry, _, _, fromStart, afterList, afterWin, _, _, _, called⟩ :=
      idle.attempt installed
    exact Or.inl (changes t retry ht enabled (by omega) called)
  · intro t ht enabled
    exact ⟨t, Nat.le_refl _, fun retry later called => Or.inl (changes t retry ht enabled later called)⟩

/-- recover_segment_leases probes by identity even beyond the follow budget.
Use the final confirmation GETs and the upper sample taken afterwards.
A matched replacement removes confirmed names and joins the maximum in
the same mutation. Other scopes can raise that maximum on overflow. -/
theorem delivered_recovery {run : Run} {done a b upper duration target : Nat}
    (stable : ∀ p s, done ≤ p → done ≤ s → retirementAfter run done (some (p, s)))
    (first : done ≤ a) (second : done ≤ b)
    (attempt : Nat → Option (Nat × Nat)) (window : LeaseWindow attempt)
    (previous overflow : Nat → Nat) (before pending : Nat → List Nat) (deadline : Nat → Nat)
    (confirmed : Nat → Bool)
    (probe : confirmed target = retirementAfter run done (some (a, b)))
    (registered : ∀ i read current, attempt i = some (read, current) → target ∈ before i)
    (replace : ∀ i tag, attempt i = some (tag, tag) →
      (before i).filter (fun id => !(confirmed id)) ≠ before i →
      pending i = (before i).filter (fun id => !(confirmed id)) ∧
      deadline i = max (overflow i) (max (previous i) (upper + duration))) :
    ∃ i < 8, (∃ tag, attempt i = some (tag, tag)) ∧ target ∉ pending i ∧
      max (previous i) (upper + duration) ≤ deadline i ∧
      ∀ lower, deadline i ≤ lower →
        discharged lower (reopen run done (some (a, b)) (previous i) upper duration) := by
  obtain ⟨i, inside, tag, matched⟩ := lease_window_match window
  have observed := stable a b first second
  have changed : (before i).filter (fun id => !(confirmed id)) ≠ before i := by
    intro same
    have present := registered i tag tag matched
    rw [← same] at present
    simp [probe, observed] at present
  obtain ⟨removed, merged⟩ := replace i tag matched changed
  have joined : max (previous i) (upper + duration) ≤ deadline i := by
    rw [merged]
    exact Nat.le_max_right ..
  refine ⟨i, inside, ⟨tag, matched⟩, ?_, joined, ?_⟩
  · simp [removed, probe, observed]
  intro lower elapsed
  simpa [reopen, observed, discharged] using Nat.le_trans joined elapsed

example : ¬ LeaseWindow (fun _ => none) := by
  intro window
  obtain ⟨_, _, _, equal⟩ := lease_window_match window
  cases equal

example : ¬ LeaseWindow (fun i => some (i, i+1)) := by
  intro window
  obtain ⟨i, _, tag, equal⟩ := lease_window_match window
  simp only [Option.some.injEq, Prod.mk.injEq] at equal
  omega

/-- The journal check consumes the ordered authenticated links through the
barrier. Settling just the parked head cannot hide an older empty segment. -/
theorem parked_skip_covers_older {pred : Nat → Option Nat} {parent head : Nat}
    {full journal : List Nat} {settled : Nat → Bool}
    (walk : reaches pred parent head full) (tile : reaches pred parent head journal)
    (closed : (head :: journal).all settled = true) :
    ∀ id ∈ head :: full, settled id = true := by
  rw [same_walk walk tile]
  exact List.all_eq_true.mp closed

/-- One entry of the expansion of a sealed SwapIntent. The digest also binds
completed puncturing passes. Identifiers stand for their full encodings. -/
structure Target where
  pass : Nat
  attempt : Nat
  ring : Nat
  generation : Nat
  deriving DecidableEq

def floorFor (ring : Nat) : List Target → Nat
  | [] => 0
  | t :: ts => max (if t.ring = ring then t.generation else 0) (floorFor ring ts)

theorem registered_covered {target : Target} {targets : List Target}
    (member : target ∈ targets) : target.generation ≤ floorFor target.ring targets := by
  induction targets with
  | nil => simp at member
  | cons head tail ih =>
    rw [floorFor]
    rcases List.mem_cons.mp member with same | rest
    · subst head
      rw [ite_eq_left rfl]
      exact Nat.le_max_left _ _
    · exact Nat.le_trans (ih rest) (Nat.le_max_right _ _)

/-- The collector reads progress after obtaining the lower bound. If a
registration came too late for that listing, even its first admission
sample would be too late. No bound on a subsequent delivery is used. -/
theorem expired_claim_registered {target : Target} {targets : List Target}
    {registered sampled upper lower listed margin : Nat}
    (published : registered ≤ sampled) (sample : sampled ≤ upper)
    (admission : upper + margin < target.generation)
    (expired : target.generation ≤ lower) (witness : lower ≤ listed)
    (inventory : registered ≤ listed → target ∈ targets) :
    target.generation ≤ floorFor target.ring targets := by
  apply registered_covered
  exact inventory (by omega)

/-- The sealed target names a domain-qualified ring path. The current open
home belongs to the pass, never to the durable digest. Restart reissues
all closes. First collect every followed receipt, then confirm each path
using that same receipt. A terminal receipt admits a logical observation
at the barrier without touching either bucket. -/
def Confirmed (runs : Address → Run) (home : Nat) (targets : List Target)
    (barrier observed : Nat) : Prop :=
  ∀ t ∈ targets, ∃ first closed read done,
    Receipt runs ⟨home, t.ring⟩ (floorFor t.ring targets) first closed ∧
    closed ≤ barrier ∧ barrier ≤ read ∧
    Refresh (runs ⟨home, t.ring⟩) first read done ∧ done ≤ observed

/-- Every retry must use the recorded generation. Includes attempts paused
before acquiring a base and every conditional delivery of an old base. -/
theorem send_before_confirmation {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed landed : Nat} {t : Target} {base : Slot}
    (confirmed : Confirmed runs home targets barrier observed) (member : t ∈ targets)
    (sent : CanLand t.generation base ((runs ⟨home, t.ring⟩).h landed).primary) :
    landed < barrier := by
  obtain ⟨_, _, _, _, receipt, before, _, _, _⟩ := confirmed t member
  apply Nat.lt_of_not_ge
  intro late
  exact (runs ⟨home, t.ring⟩).excludes receipt.result.closed (registered_covered member)
    (Nat.le_trans receipt.followed.ordered (Nat.le_trans before late)) base sent

/-- A successful absence read follows publication and precedes the
create-only archive. Collection inventories after reading that archive.
The historical receipt may have been computed before registration. -/
theorem archived_send_before_confirmation {runs : Address → Run} {home : Nat} {targets : List Target}
    {registered checked archived listed barrier observed landed : Nat} {t : Target} {base : Slot}
    (published : registered ≤ checked) (absent : checked < archived)
    (resumed : archived ≤ listed) (inventory : registered ≤ listed → t ∈ targets)
    (confirmed : Confirmed runs home targets barrier observed)
    (sent : CanLand t.generation base ((runs ⟨home, t.ring⟩).h landed).primary) :
    landed < barrier := by
  exact send_before_confirmation confirmed (inventory (by omega)) sent

/-- An unchanged floor alone would not give coverage of
the actual revision sampled after all closures. Each path has its own read. -/
theorem current_revision_covered {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed now : Nat} {t : Target}
    (confirmed : Confirmed runs home targets barrier observed) (member : t ∈ targets)
    (later : observed ≤ now) :
    ∃ read, barrier ≤ read ∧ read ≤ observed ∧
      Advances ((runs ⟨home, t.ring⟩).h read).primary ((runs ⟨home, t.ring⟩).h now).secondary ∧
      ClosedThrough ((runs ⟨home, t.ring⟩).h now).primary (floorFor t.ring targets) ∧
      ClosedThrough ((runs ⟨home, t.ring⟩).h now).secondary (floorFor t.ring targets) := by
  obtain ⟨first, closed, read, done, receipt, before, after, refresh, completed⟩ := confirmed t member
  have order : read ≤ done := by
    cases refresh with
    | terminal _ endRead | unchanged _ endRead => exact endRead
    | advanced _ follow => exact follow.ordered
  exact ⟨read, after, Nat.le_trans order completed,
    receipt.confirmed rfl (Nat.le_trans before after) refresh (Nat.le_trans completed later)⟩

/-- A durable reader deadline from a prior visit may still apply, but
a secondary behind the primary at this barrier rules out fresh confirmation.
In particular KeyHome.confirmation_control supplies such slots at floor 15. -/
theorem lag_at_barrier_refuses {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed : Nat} {t : Target} (member : t ∈ targets)
    (lag : ¬ Advances ((runs ⟨home, t.ring⟩).h barrier).primary
      ((runs ⟨home, t.ring⟩).h observed).secondary) :
    ¬ Confirmed runs home targets barrier observed := by
  intro accepted
  obtain ⟨read, after, _, follows, _⟩ :=
    current_revision_covered accepted member (Nat.le_refl observed)
  exact lag (((runs ⟨home, t.ring⟩).primary_advances after).trans follows)

theorem regions_stay_closed {runs : Address → Run} {home : Nat} {targets : List Target}
    {barrier observed now : Nat} {t : Target}
    (confirmed : Confirmed runs home targets barrier observed) (member : t ∈ targets)
    (later : observed ≤ now) :
    ClosedThrough ((runs ⟨home, t.ring⟩).h now).primary (floorFor t.ring targets) ∧
    ClosedThrough ((runs ⟨home, t.ring⟩).h now).secondary (floorFor t.ring targets) := by
  obtain ⟨_, _, _, _, closed⟩ := current_revision_covered confirmed member later
  exact closed

/-- Model a successful digest comparison by equality of the canonical
preimages (X-1). The maximum includes every deadline for this digest. -/
def ImageRelease (registered current : List Target) (previous upper duration lower : Nat) : Prop :=
  registered = current ∧ max previous (upper + duration) ≤ lower

theorem rebuild_reopens :
    let a : Target := ⟨1, 1, 7, 15⟩
    let b : Target := ⟨1, 2, 7, 22⟩
    let c : Target := ⟨2, 3, 7, 22⟩
    let sibling : Target := ⟨2, 4, 8, 31⟩
    floorFor 7 [a, sibling] = 15 ∧ floorFor 8 [a, sibling] = 31 ∧
      ¬ ImageRelease [a] [a, sibling] 0 23 4 100 ∧
      floorFor 7 [b, a] = 22 ∧ floorFor 7 [a, b] = 22 ∧
      ¬ ImageRelease [a, b] [a, b, c] 0 23 4 100 ∧
      ¬ ImageRelease [a, b] [a, b] 0 23 4 26 ∧
      ¬ ImageRelease [a, b] [a, b] 28 23 4 27 ∧
      ImageRelease [a, b] [a, b] 28 23 4 28 := by
  unfold ImageRelease
  decide

/-- At time 16 after expiry 15, equality of both live copies still
permits a delayed put. Neither copy has closed that generation. -/
theorem expiry_and_agreement_insufficient :
    let primary := Slot.live ⟨0, by decide⟩ ⟨0, [1], [7]⟩
    let secondary := primary
    (15 : Nat) ≤ 16 ∧ secondary = primary ∧ CanLand 15 primary primary := by
  intro primary secondary
  exact ⟨by decide, rfl, guarded_delivery (payload := [8]) (by change 0 < 15; decide) rfl⟩

end RTDB.Reclaim.Residual
