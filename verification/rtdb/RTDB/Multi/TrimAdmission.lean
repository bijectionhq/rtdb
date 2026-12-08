import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §5 (append-time checks stay with the appender), §8 (stage-1 trim, `2U`), V5: shard timed writes are admitted
as today, and home's writer is under the trim gate.

(a) A batch whose terms carry `admit_before = some t` lands only if the keepers' witnessed lower bound the group's one
appender read before checking it is below `t`, as today's `Authority::append` checks it; with `none` no time check runs,
and a batch of no frame (a release) is never refused for time (`a_cutoff_admits_only_below_it`,
`no_cutoff_admits_every_batch`). A refused batch appends nothing and its versions stop being outstanding at once, so
they are holes (`a_refused_batch_appends_nothing_and_releases_its_versions`). Every shard batch is built with
`admit_before: None` today (bound in the shell), so (a) is a lemma of `admit_terms`.
(b), (c) Retired (no funded shard write and no `Settle` or `Refuse` of a timed write exist).
(d) The trim gate exempts no batch by its kind: its admission reads only the batch's shard and the ledger, and admits a
frame of a shard other than home and the laggard only while the log above the trim point holds less than `2U`
(`a_non_laggard_shard_is_admitted_only_under_twice_u`); a refused batch's versions are released at home before the
refusal. The absolute bound on the bytes above the trim point is the task's question, not proved here.
(e) Home's own writer submits through the trim gate, as every other writer of stage 1 does (bound in the shell).

Production correspondence (`shells/trim-admission.json`):
- `rust/crates/writer/src/multi/shard/home.rs`: `admit_terms` (`admitTerms`), `Home::append_group` (the lower read once
  before the group is checked and appended; the refusal, `refuse`).
- `rust/crates/writer/src/multi/shard/writer.rs`, `home.rs`: every shard batch's `AppendTerms { admit_before: None, .. }`.
- `rust/crates/writer/src/multi/shard/flush.rs`: `TrimLedger::admit` (`admitGate`), `TrimGate::submit`.
- `rust/crates/writer/src/multi/shard/sharded.rs`: `start_shards` (`submit_through` the gate), `writer_parts`.
-/

namespace RTDB.Multi.TrimAdmission

/-- `admit_terms`: a batch with frames whose cutoff the witnessed `lower` has reached is refused. -/
def admitTerms (empty : Bool) (cutoff : Option Nat) (lower : Nat) : Bool :=
  match cutoff with
  | none => true
  | some t => empty || decide (lower < t)

theorem a_cutoff_admits_only_below_it (cutoff lower : Nat) :
    admitTerms false (some cutoff) lower = true ↔ lower < cutoff := by
  simp [admitTerms]

theorem no_cutoff_admits_every_batch (empty : Bool) (lower : Nat) : admitTerms empty none lower = true := rfl

theorem a_release_is_never_refused_for_time (cutoff : Option Nat) (lower : Nat) : admitTerms true cutoff lower = true := by
  cases cutoff <;> simp [admitTerms]

def inB (v : Nat) : List Nat → Bool
  | [] => false
  | o :: os => (v == o) || inB v os

/-- The outstanding versions with `versions` released. -/
def release (versions : List Nat) : List Nat → List Nat
  | [] => []
  | o :: os => if inB o versions = true then release versions os else o :: release versions os

structure Home where
  /-- The versions granted and not yet written or released. -/
  outstanding : List Nat
  /-- The frames appended, by version. -/
  log : List Nat

/-- One batch of the group: appended when its terms admit it, else refused, its versions released at once. -/
def refuse (h : Home) (versions : List Nat) (empty : Bool) (cutoff : Option Nat) (lower : Nat) : Home :=
  if admitTerms empty cutoff lower = true then { h with log := h.log ++ versions }
  else { h with outstanding := release versions h.outstanding }

theorem release_drops (versions : List Nat) (v : Nat) (hv : inB v versions = true) :
    ∀ (os : List Nat), inB v (release versions os) = false
  | [] => rfl
  | o :: os => by
    by_cases ho : inB o versions = true
    · simp only [release]
      rw [if_pos ho]
      exact release_drops versions v hv os
    · have hne : v ≠ o := by
        intro e
        subst e
        exact ho hv
      have rest := release_drops versions v hv os
      simp [release, inB, ho, hne, rest]

theorem a_refused_batch_appends_nothing_and_releases_its_versions (h : Home) (versions : List Nat) (empty : Bool)
    (cutoff : Option Nat) (lower : Nat) (refused : admitTerms empty cutoff lower = false) :
    (refuse h versions empty cutoff lower).log = h.log ∧
      ∀ v, inB v versions = true → inB v (refuse h versions empty cutoff lower).outstanding = false := by
  rw [refuse, if_neg (show ¬ (admitTerms empty cutoff lower = true) by simp [refused])]
  exact ⟨rfl, fun v hv => release_drops versions v hv h.outstanding⟩

theorem a_landed_batch_was_admitted (h : Home) (versions : List Nat) (empty : Bool) (cutoff : Option Nat)
    (lower : Nat) (landed : (refuse h versions empty cutoff lower).log ≠ h.log) :
    admitTerms empty cutoff lower = true := by
  cases ha : admitTerms empty cutoff lower with
  | true => rfl
  | false =>
    exact absurd (a_refused_batch_appends_nothing_and_releases_its_versions h versions empty cutoff lower ha).1 landed

/-! ## (d) The trim gate -/

/-- `TrimLedger::admit`: home's frames and the laggard's always, another shard's only under `2U`. Shard 0 is home. -/
def admitGate (shard above u : Nat) (laggard : Option Nat) : Bool :=
  shard == 0 || decide (above < 2 * u) || laggard == some shard

theorem a_non_laggard_shard_is_admitted_only_under_twice_u (shard above u : Nat) (laggard : Option Nat)
    (notHome : shard ≠ 0) (notLaggard : laggard ≠ some shard) (admitted : admitGate shard above u laggard = true) :
    above < 2 * u := by
  simp [admitGate, notHome, notLaggard] at admitted
  omega

/-! ## Controls -/

namespace Controls

/-- Mutation: the cutoff refused only past it (`lower > cutoff`): a batch due before 5 lands at a witnessed 5. -/
def admitTermsPast (empty : Bool) (cutoff : Option Nat) (lower : Nat) : Bool :=
  match cutoff with
  | none => true
  | some t => empty || decide (lower ≤ t)

theorem admitting_at_the_cutoff_lands_a_late_batch :
    admitTermsPast false (some 5) 5 = true ∧ admitTerms false (some 5) 5 = false := by
  decide

/-- Mutation: a refused batch's versions left outstanding: completeness waits on versions nothing will write. -/
def refuseKeeping (h : Home) (versions : List Nat) (empty : Bool) (cutoff : Option Nat) (lower : Nat) : Home :=
  if admitTerms empty cutoff lower = true then { h with log := h.log ++ versions } else h

theorem keeping_a_refused_version_strands_completeness :
    inB 3 (refuseKeeping ⟨[3], []⟩ [3] false (some 5) 5).outstanding = true ∧
      inB 3 (refuse ⟨[3], []⟩ [3] false (some 5) 5).outstanding = false := by
  decide

/-- Mutation: the gate at `3U`: a non-laggard shard's frame is admitted with `2U` above the trim point. -/
def admitGateLoose (shard above u : Nat) (laggard : Option Nat) : Bool :=
  shard == 0 || decide (above < 3 * u) || laggard == some shard

theorem a_looser_gate_admits_past_twice_u :
    admitGateLoose 2 20 10 (some 1) = true ∧ admitGate 2 20 10 (some 1) = false := by
  decide

end Controls

end RTDB.Multi.TrimAdmission
