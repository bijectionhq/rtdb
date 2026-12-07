import Std

set_option linter.unusedSimpArgs false

/-!
Pass C4: the membership agent's conditional own-tag advertisement and `PoolMembership`'s three-valued liveness.

Production correspondence (`shells/membership.json`):
- `rust/crates/cell/src/membership/agent.rs`: `MembershipConfig::new`, `MembershipAgent::renew_once` (`renew`) and the
  displaced exit of `MembershipAgent::run` (`exitDrain`).
- `rust/crates/cell/src/membership/pool.rs`: `PoolMembership::{install, invalidate, fresh_snapshot, by_writer_key,
  by_node}` (`install`, `fresh`, `lookup`).

Register tags are opaque; times are wall-clock milliseconds read as integers.
-/

namespace RTDB.Cell.Membership

/-- `PresenceState`. -/
inductive Presence (Tag : Type) where
  | starting
  | active (tag : Tag) (expiresAt : Int)
  | lapsed (since : Int) (lastTag : Option Tag)
  | displaced
  deriving DecidableEq

/-- The result of one conditional write of `member/<pool>/<node>`. -/
inductive Outcome (Tag : Type) where
  | applied (tag : Tag)
  | conflict
  | failed
  deriving DecidableEq

/-- The tag a renewal's conditional write expects: the agent's own last observed tag, or the key's absence. -/
def Presence.observed {Tag : Type} : Presence Tag → Option Tag
  | .starting => none
  | .active tag _ => some tag
  | .lapsed _ lastTag => lastTag
  | .displaced => none

/-- A displaced agent returns before it writes. -/
def Presence.writes {Tag : Type} : Presence Tag → Bool
  | .displaced => false
  | _ => true

/-- A failed write: an advertisement whose expiry has passed lapses; nothing else changes. -/
def afterFailure {Tag : Type} (now : Int) : Presence Tag → Presence Tag
  | .active tag expiresAt => if expiresAt ≤ now then .lapsed expiresAt (some tag) else .active tag expiresAt
  | .starting => .starting
  | .lapsed since lastTag => .lapsed since lastTag
  | .displaced => .displaced

/-- The answer to a write made by an agent that is not displaced. -/
def answered {Tag : Type} (ttl now : Int) (prior : Presence Tag) : Outcome Tag → Presence Tag
  | .applied tag => .active tag (now + ttl)
  | .conflict => .displaced
  | .failed => afterFailure now prior

/-- `MembershipAgent::renew_once`. -/
def renew {Tag : Type} (ttl now : Int) : Presence Tag → Outcome Tag → Presence Tag
  | .displaced, _ => .displaced
  | .starting, outcome => answered ttl now .starting outcome
  | .active tag expiresAt, outcome => answered ttl now (.active tag expiresAt) outcome
  | .lapsed since lastTag, outcome => answered ttl now (.lapsed since lastTag) outcome

/-- A conditional write applies only over the tag it expects (`Condition::Matches`, or `Condition::Absent`). -/
def casApplies {Tag : Type} [DecidableEq Tag] (current expected : Option Tag) : Bool :=
  decide (current = expected)

/-- Successive renewals at the given instants with the given write outcomes. -/
def renewAll {Tag : Type} (ttl : Int) : Presence Tag → List (Int × Outcome Tag) → Presence Tag
  | presence, [] => presence
  | presence, (now, outcome) :: rest => renewAll ttl (renew ttl now presence outcome) rest

theorem a_write_overwrites_only_the_observed_tag {Tag : Type} [DecidableEq Tag]
    (current : Option Tag) (presence : Presence Tag)
    (applies : casApplies current presence.observed = true) : current = presence.observed := by
  simpa [casApplies] using applies

theorem an_applied_write_is_observed_as_the_new_tag {Tag : Type} (ttl now : Int) (tag : Tag)
    (prior : Presence Tag) (writing : prior.writes = true) :
    (renew ttl now prior (.applied tag)).observed = some tag := by
  cases prior <;> simp_all [renew, answered, Presence.observed, Presence.writes]

theorem displaced_is_terminal {Tag : Type} (ttl now : Int) (outcome : Outcome Tag) :
    renew ttl now .displaced outcome = .displaced ∧ (Presence.displaced : Presence Tag).writes = false :=
  ⟨rfl, rfl⟩

theorem displaced_stays_displaced {Tag : Type} (ttl : Int) (steps : List (Int × Outcome Tag)) :
    renewAll ttl .displaced steps = .displaced := by
  induction steps with
  | nil => rfl
  | cons step rest previous =>
    obtain ⟨now, outcome⟩ := step
    simpa [renewAll, renew] using previous

theorem a_conflict_displaces {Tag : Type} (ttl now : Int) (prior : Presence Tag) :
    renew ttl now prior .conflict = .displaced := by
  cases prior <;> rfl

theorem only_a_conflict_displaces {Tag : Type} (ttl now : Int) (prior : Presence Tag) (outcome : Outcome Tag)
    (displaced : renew ttl now prior outcome = .displaced) : prior = .displaced ∨ outcome = .conflict := by
  cases prior with
  | displaced => exact Or.inl rfl
  | starting =>
    cases outcome with
    | conflict => exact Or.inr rfl
    | applied _ => simp [renew, answered] at displaced
    | failed => simp [renew, answered, afterFailure] at displaced
  | active _ expiresAt =>
    cases outcome with
    | conflict => exact Or.inr rfl
    | applied _ => simp [renew, answered] at displaced
    | failed =>
      by_cases expired : expiresAt ≤ now
      · simp [renew, answered, afterFailure, expired] at displaced
      · simp [renew, answered, afterFailure, expired] at displaced
  | lapsed _ _ =>
    cases outcome with
    | conflict => exact Or.inr rfl
    | applied _ => simp [renew, answered] at displaced
    | failed => simp [renew, answered, afterFailure] at displaced

theorem a_failed_renewal_never_displaces {Tag : Type} (ttl now : Int) (prior : Presence Tag)
    (live : prior ≠ .displaced) : renew ttl now prior .failed ≠ .displaced := by
  intro displaced
  rcases only_a_conflict_displaces ttl now prior .failed displaced with gone | conflict
  · exact live gone
  · cases conflict

theorem an_advertisement_lapses_only_at_its_expiry {Tag : Type} (ttl now expiresAt since : Int) (tag : Tag)
    (lastTag : Option Tag) (lapsed : renew ttl now (.active tag expiresAt) .failed = .lapsed since lastTag) :
    expiresAt ≤ now ∧ since = expiresAt ∧ lastTag = some tag := by
  by_cases expired : expiresAt ≤ now
  · rw [show renew ttl now (.active tag expiresAt) .failed = .lapsed expiresAt (some tag) by
      simp [renew, answered, afterFailure, expired]] at lapsed
    injection lapsed with sameSince sameTag
    exact ⟨expired, sameSince.symm, sameTag.symm⟩
  · simp [renew, answered, afterFailure, expired] at lapsed

/-- `MembershipConfig::new`: both the TTL and the displaced park deadline are non-zero. -/
structure Config where
  ttl : Int
  parkDeadline : Int
  positive : 0 < ttl ∧ 0 < parkDeadline

/-- The displaced exit of `MembershipAgent::run`: the park-all drain runs under `timeout(parkDeadline, …)` and the
agent then exits `Displaced`. Any other presence keeps running and drains nothing. -/
def exitDrain {Tag : Type} (membershipConfig : Config) (drainTakes : Int) : Presence Tag → Option Int
  | .displaced => some (min drainTakes membershipConfig.parkDeadline)
  | _ => none

theorem a_displaced_agent_exits_within_its_park_deadline {Tag : Type} (membershipConfig : Config) (drainTakes : Int) :
    ∃ spent, exitDrain membershipConfig drainTakes (Presence.displaced : Presence Tag) = some spent ∧
      spent ≤ membershipConfig.parkDeadline ∧ (0 ≤ drainTakes → 0 ≤ spent) := by
  refine ⟨min drainTakes membershipConfig.parkDeadline, rfl, Int.min_le_right _ _, fun started => ?_⟩
  exact Int.le_min.mpr ⟨started, Int.le_of_lt membershipConfig.positive.2⟩

theorem only_a_displaced_agent_drains {Tag : Type} (membershipConfig : Config) (drainTakes : Int) (presence : Presence Tag)
    (live : presence ≠ .displaced) : exitDrain membershipConfig drainTakes presence = none := by
  cases presence with
  | displaced => exact absurd rfl live
  | starting => rfl
  | active _ _ => rfl
  | lapsed _ _ => rfl

/-! `PoolMembership`. -/

structure Snapshot (Member : Type) where
  version : Nat
  updatedAt : Int
  members : List Member
  deriving DecidableEq

/-- `MemberStatus`. -/
inductive Status (Member : Type) where
  | live (member : Member)
  | absent
  | unknown
  deriving DecidableEq

/-- `PoolMembership::install`: a snapshot replaces the held one only at an equal or higher version. -/
def install {Member : Type} (incoming : Snapshot Member) : Option (Snapshot Member) → Option (Snapshot Member)
  | none => some incoming
  | some current => if current.version ≤ incoming.version then some incoming else some current

/-- `PoolMembership::fresh_snapshot`. -/
def fresh {Member : Type} (maxStale now : Int) : Option (Snapshot Member) → Option (Snapshot Member)
  | none => none
  | some snapshot => if now - snapshot.updatedAt ≤ maxStale then some snapshot else none

/-- The live-match predicate of `by_writer_key` and `by_node`: the lookup key matches and the record is unexpired. -/
def liveMatch {Member : Type} (keyed : Member → Bool) (expiresAt : Member → Int) (now : Int) (member : Member) :
    Bool :=
  keyed member && decide (now < expiresAt member)

/-- `PoolMembership::by_writer_key` and `PoolMembership::by_node`. -/
def lookup {Member : Type} (maxStale now : Int) (keyed : Member → Bool) (expiresAt : Member → Int)
    (held : Option (Snapshot Member)) : Status Member :=
  match fresh maxStale now held with
  | none => .unknown
  | some snapshot =>
    match snapshot.members.find? (liveMatch keyed expiresAt now) with
    | some member => .live member
    | none => .absent

theorem a_missing_or_stale_snapshot_is_unknown {Member : Type} (maxStale now : Int) (keyed : Member → Bool)
    (expiresAt : Member → Int) (held : Option (Snapshot Member)) :
    lookup maxStale now keyed expiresAt held = .unknown ↔ fresh maxStale now held = none := by
  constructor
  · intro unknown
    cases freshness : fresh maxStale now held with
    | none => rfl
    | some snapshot =>
      cases found : snapshot.members.find? (liveMatch keyed expiresAt now) <;>
        simp [lookup, freshness, found] at unknown
  · intro stale
    simp [lookup, stale]

theorem an_invalidated_monitor_answers_unknown {Member : Type} (maxStale now : Int) (keyed : Member → Bool)
    (expiresAt : Member → Int) : lookup maxStale now keyed expiresAt none = .unknown := rfl

theorem absent_comes_only_from_a_fresh_snapshot_without_a_live_match {Member : Type} (maxStale now : Int)
    (keyed : Member → Bool) (expiresAt : Member → Int) (held : Option (Snapshot Member))
    (absent : lookup maxStale now keyed expiresAt held = .absent) :
    ∃ snapshot, fresh maxStale now held = some snapshot ∧
      ∀ member ∈ snapshot.members, keyed member = true → expiresAt member ≤ now := by
  unfold lookup at absent
  cases freshness : fresh maxStale now held with
  | none => simp [freshness] at absent
  | some snapshot =>
    refine ⟨snapshot, rfl, ?_⟩
    cases found : snapshot.members.find? (liveMatch keyed expiresAt now) with
    | some member => simp [freshness, found] at absent
    | none =>
      intro member present matching
      have unmatched := List.find?_eq_none.mp found member present
      simp only [liveMatch, matching, Bool.true_and, decide_eq_true_eq] at unmatched
      exact Int.not_lt.mp unmatched

theorem live_is_an_unexpired_match_in_a_fresh_snapshot {Member : Type} (maxStale now : Int)
    (keyed : Member → Bool) (expiresAt : Member → Int) (held : Option (Snapshot Member)) (member : Member)
    (live : lookup maxStale now keyed expiresAt held = .live member) :
    ∃ snapshot, fresh maxStale now held = some snapshot ∧ member ∈ snapshot.members ∧
      keyed member = true ∧ now < expiresAt member := by
  unfold lookup at live
  cases freshness : fresh maxStale now held with
  | none => simp [freshness] at live
  | some snapshot =>
    cases found : snapshot.members.find? (liveMatch keyed expiresAt now) with
    | none => simp [freshness, found] at live
    | some chosen =>
      simp only [freshness, found, Status.live.injEq] at live
      subst live
      have satisfied := List.find?_some found
      simp only [liveMatch, Bool.and_eq_true, decide_eq_true_eq] at satisfied
      exact ⟨snapshot, rfl, List.mem_of_find?_eq_some found, satisfied.1, satisfied.2⟩

theorem an_installed_snapshot_never_regresses {Member : Type} (incoming current : Snapshot Member) :
    ∃ held, install incoming (some current) = some held ∧
      current.version ≤ held.version ∧ incoming.version ≤ held.version := by
  by_cases newer : current.version ≤ incoming.version
  · exact ⟨incoming, by simp [install, newer], newer, Nat.le_refl _⟩
  · exact ⟨current, by simp [install, newer], Nat.le_refl _, Nat.le_of_lt (Nat.lt_of_not_le newer)⟩

/-! Negative controls: each guard-ablated step breaks the law named beside it. -/

namespace Controls

/-- `renew_once` without its displaced guard (`displaced_is_terminal`). -/
private def renewWithoutTerminal (ttl now : Int) (prior : Presence Nat) (outcome : Outcome Nat) : Presence Nat :=
  answered ttl now prior outcome

theorem a_displaced_agent_without_its_guard_writes_again :
    renewWithoutTerminal 10 0 .displaced (.applied 1) = .active 1 10 ∧
      renew 10 0 (.displaced : Presence Nat) (.applied 1) = .displaced := by decide

/-- A conflict handled as a transport failure (`a_conflict_displaces`). -/
private def answeredIgnoringConflict (ttl now : Int) (prior : Presence Nat) : Outcome Nat → Presence Nat
  | .applied tag => .active tag (now + ttl)
  | .conflict => afterFailure now prior
  | .failed => afterFailure now prior

theorem a_foreign_tag_handled_as_a_failure_keeps_advertising :
    answeredIgnoringConflict 10 0 (.active 1 5) .conflict = .active 1 5 ∧
      renew 10 0 (.active 1 5 : Presence Nat) .conflict = .displaced := by decide

/-- A transport failure that displaces (`a_failed_renewal_never_displaces`). -/
private def answeredDisplacingOnFailure (ttl now : Int) (prior : Presence Nat) : Outcome Nat → Presence Nat
  | .applied tag => .active tag (now + ttl)
  | .conflict => .displaced
  | .failed => if prior = .starting then .starting else .displaced

theorem a_failure_that_displaces_drains_a_live_agent :
    answeredDisplacingOnFailure 10 0 (.active 1 5) .failed = .displaced ∧
      renew 10 0 (.active 1 5 : Presence Nat) .failed ≠ .displaced := by decide

/-- The park-all drain without its timeout (`a_displaced_agent_exits_within_its_park_deadline`). -/
private def drainWithoutTimeout (drainTakes : Int) : Presence Nat → Option Int
  | .displaced => some drainTakes
  | _ => none

private def membershipConfig : Config := ⟨15000, 5000, by decide⟩

theorem a_drain_without_its_timeout_outlasts_the_deadline :
    drainWithoutTimeout 9000 .displaced = some 9000 ∧ ¬ (9000 : Int) ≤ membershipConfig.parkDeadline ∧
      exitDrain membershipConfig 9000 (Presence.displaced : Presence Nat) = some 5000 := by decide

/-- A missing or stale snapshot collapsed into `Absent` (`a_missing_or_stale_snapshot_is_unknown`). -/
private def lookupCollapsingStale (maxStale now : Int) (keyed : Nat → Bool) (expiresAt : Nat → Int)
    (held : Option (Snapshot Nat)) : Status Nat :=
  match fresh maxStale now held with
  | none => .absent
  | some snapshot =>
    match snapshot.members.find? (liveMatch keyed expiresAt now) with
    | some member => .live member
    | none => .absent

private def stale : Option (Snapshot Nat) := some ⟨1, 0, [3]⟩

theorem a_stale_snapshot_collapsed_into_absent_hides_a_live_member :
    lookupCollapsingStale 5000 100000 (· == 3) (fun _ => 200000) stale = .absent ∧
      lookup 5000 100000 (· == 3) (fun _ => 200000) stale = .unknown := by decide

/-- A snapshot read without its staleness bound (`a_missing_or_stale_snapshot_is_unknown`). -/
private def freshIgnoringStaleness : Option (Snapshot Nat) → Option (Snapshot Nat) := id

theorem a_snapshot_without_its_staleness_bound_answers_from_stale_data :
    freshIgnoringStaleness stale = stale ∧ fresh 5000 100000 stale = none := by decide

/-- A match that ignores the record's expiry (`live_is_an_unexpired_match_in_a_fresh_snapshot`). -/
private def lookupIgnoringExpiry (maxStale now : Int) (keyed : Nat → Bool) (held : Option (Snapshot Nat)) :
    Status Nat :=
  match fresh maxStale now held with
  | none => .unknown
  | some snapshot =>
    match snapshot.members.find? keyed with
    | some member => .live member
    | none => .absent

private def current : Option (Snapshot Nat) := some ⟨1, 0, [3]⟩

theorem an_expired_record_without_its_expiry_check_is_live :
    lookupIgnoringExpiry 5000 100 (· == 3) current = .live 3 ∧
      lookup 5000 100 (· == 3) (fun _ => 50) current = .absent := by decide

end Controls

end RTDB.Cell.Membership
