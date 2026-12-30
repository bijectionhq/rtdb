import Std

set_option linter.unusedSimpArgs false

/-!
Pass C4: conditional membership advertisements and a published `PoolView`'s three-valued liveness.

Production correspondence (`shells/membership.json`):
- `rust/crates/cell-membership/src/membership/agent.rs`: `MembershipConfig::new`, `MembershipAgent::renew_once` (its write and
  readback classification, `classify`, and the pure steps `plan_renew` and `renew_step`, `renew`) and the displaced
  exit of `MembershipAgent::run` (`exitDrain`). Since bd77185162 a conflicting write displaces only when the readback
  finds a present record; an absent one is rejoined by an
  Absent-CAS, and where that cannot complete the agent lapses with no last tag, so its next write is an Absent-CAS.
  Since be1c9003b7 a readback that finds this process's own record (same node and instance, e.g. a renewal whose CAS
  applied but whose reply was lost) adopts that record's tag and rewrites over it (`ConflictOwnPresent`); only a present
  foreign record displaces.
- `rust/crates/cell-registers/src/records/control_members.rs`: `MemberStanding::update_control` admits an absent-tag registration
  over an expired control lease and requires the exact tag for a live lease or a tagged renewal.
- `rust/crates/cell-membership/src/membership.rs`: `Membership::replace` and `PoolView::{is_fresh, by_writer_key, by_node}`
  (`install`, `fresh`, `lookup`); `PoolMembership` was deleted as a duplicate monitor of the same view.
Since 6745f4187b the pure steps live in `membership/renew_step.rs` (`plan_renew`, `renew_step`) and
`membership/snapshot_step.rs` (`should_install_snapshot`, `is_snapshot_fresh`, `lookup_by_writer_key`, `lookup_by_node`),
called from `agent.rs` and `membership.rs`.

Register tags are opaque; times are wall-clock milliseconds read as integers.
-/

namespace RTDB.Cell.Membership

def memberReadSettles (present certifiedMiss : Bool) : Prop :=
  present = true ∨ certifiedMiss = true

theorem a_missing_member_needs_a_certificate (certifiedMiss : Bool) :
    memberReadSettles false certifiedMiss ↔ certifiedMiss = true := by
  simp [memberReadSettles]

def completeListing (terminal missingNames : Bool) : Prop :=
  terminal = true ∧ missingNames = false

def settledAbsence (exhaustive : Bool) (unreadableNames unreadMembers : Nat) : Prop :=
  exhaustive = true ∧ unreadableNames = 0 ∧ unreadMembers = 0

theorem absence_requires_a_complete_scan (terminal priorMissing pageMissing : Bool)
    (unreadableNames unreadMembers : Nat) :
    settledAbsence (terminal && !(priorMissing || pageMissing)) unreadableNames unreadMembers ↔
      completeListing terminal priorMissing ∧ pageMissing = false ∧
        unreadableNames = 0 ∧ unreadMembers = 0 := by
  cases terminal <;> cases priorMissing <;> cases pageMissing <;> simp [settledAbsence, completeListing]

def retireDelta (version : Option Nat) (floor : Nat) : Prop :=
  ∃ entry, version = some entry ∧ entry ≤ floor

def retireCheckpoint (version : Option Nat) (floor : Nat) : Prop :=
  ∃ view, version = some view ∧ view < floor

theorem retirement_at_floor (floor : Nat) :
    retireDelta (some floor) floor ∧ ¬ retireCheckpoint (some floor) floor := by
  simp [retireDelta, retireCheckpoint]

theorem unknown_version_is_retained (floor : Nat) :
    ¬ retireDelta none floor ∧ ¬ retireCheckpoint none floor := by
  simp [retireDelta, retireCheckpoint]

/-- `PresenceState`. -/
inductive Presence (Tag : Type) where
  | starting
  | active (tag : Tag) (expiresAt : Int)
  | lapsed (since : Int) (lastTag : Option Tag)
  | displaced
  deriving DecidableEq

/-- `RenewWriteOutcome`: the classified result of one renewal's conditional write of `member/<pool>/<node>`. -/
inductive Outcome (Tag : Type) where
  | applied (tag : Tag)
  /-- `ConflictOwnPresent`: this process's own record, adopted with its tag and expiry. -/
  | conflictOwn (tag : Tag) (expiresAt : Int)
  /-- `ConflictForeignPresent`. -/
  | conflictForeign
  /-- `ConflictAbsent`. -/
  | conflictAbsent
  /-- `TransportError`. -/
  | failed
  deriving DecidableEq

/-- `owns_record`: a record read under the process's own key is `Readback.own` exactly when this holds, and `foreign`
otherwise. A record an operator settled as ended is not the process's own any more. -/
def holdsRecord (sameNode sameInstance ended : Bool) : Bool := sameNode && sameInstance && !ended

/-- The node named by a settled pool exit or a recorded operator statement. -/
def logAuthority {Node : Type} (settled : Option Node) (asked : Node) : Prop :=
  settled = some asked

theorem a_settled_exit_names_one_node {Node : Type} {settled : Option Node} {left right : Node}
    (first : logAuthority settled left) (second : logAuthority settled right) : left = right := by
  unfold logAuthority at first second
  exact Option.some.inj (first.symm.trans second)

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

/-- The `since` of a lapse on an absent record: a lapsed agent keeps its own, any other takes its prior expiry
(`plan_renew`'s), else now. -/
def rejoinSince {Tag : Type} (now : Int) : Presence Tag → Int
  | .lapsed since _ => since
  | .active _ expiresAt => expiresAt
  | _ => now

/-- The `since` of a lapse on an adopted own record that has already expired: a lapsed agent keeps its own, any other
takes the adopted record's expiry. -/
def ownSince {Tag : Type} (expiresAt : Int) : Presence Tag → Int
  | .lapsed since _ => since
  | _ => expiresAt

/-- `renew_step` for an agent that is not displaced. -/
def answered {Tag : Type} (ttl now : Int) (prior : Presence Tag) : Outcome Tag → Presence Tag
  | .applied tag => .active tag (now + ttl)
  | .conflictOwn tag expiresAt =>
    if expiresAt ≤ now then .lapsed (ownSince expiresAt prior) (some tag) else .active tag expiresAt
  | .conflictForeign => .displaced
  | .conflictAbsent => .lapsed (rejoinSince now prior) none
  | .failed => afterFailure now prior

/-- `MembershipAgent::renew_once`: `plan_renew` returns before any write for a displaced agent, else `renew_step`. -/
def renew {Tag : Type} (ttl now : Int) : Presence Tag → Outcome Tag → Presence Tag
  | .displaced, _ => .displaced
  | .starting, outcome => answered ttl now .starting outcome
  | .active tag expiresAt, outcome => answered ttl now (.active tag expiresAt) outcome
  | .lapsed since lastTag, outcome => answered ttl now (.lapsed since lastTag) outcome

/-- A data-member conditional write applies only over its observed tag or over an absent key. -/
def casApplies {Tag : Type} [DecidableEq Tag] (current expected : Option Tag) : Bool :=
  decide (current = expected)

/-- The control roster also admits an absent-tag registration over an expired lease. -/
def controlRegistrationApplies {Tag : Type} [DecidableEq Tag] (now : Int)
    (current : Option (Tag × Int)) (expected : Option Tag) : Bool :=
  match current, expected with
  | some (_, expiresAt), none => decide (expiresAt ≤ now)
  | actual, tag => casApplies (actual.map Prod.fst) tag

theorem control_registration_replaces_an_expired_lease {Tag : Type} [DecidableEq Tag]
    (tag : Tag) (now expiresAt : Int) (expired : expiresAt ≤ now) :
    controlRegistrationApplies now (some (tag, expiresAt)) none = true := by
  simp [controlRegistrationApplies, expired]

theorem control_registration_refuses_a_live_lease {Tag : Type} [DecidableEq Tag]
    (tag : Tag) (now expiresAt : Int) (live : now < expiresAt) :
    controlRegistrationApplies now (some (tag, expiresAt)) none = false := by
  simp [controlRegistrationApplies, Int.not_le_of_gt live]

theorem control_renewal_uses_the_expected_tag {Tag : Type} [DecidableEq Tag]
    (held expected : Tag) (now expiresAt : Int) :
    controlRegistrationApplies now (some (held, expiresAt)) (some expected) = decide (held = expected) := by
  simp [controlRegistrationApplies, casApplies]

/-- A conditional write's reply: `CasOutcome::{Applied, Conflict}`, or a store error. -/
inductive Cas (Tag : Type) where
  | applied (tag : Tag)
  | conflict
  | error
  deriving DecidableEq

/-- A read of the member key after a conflict: `Ok(Some(_))` naming this node and process instance without a statement
that it ended (`own`, with its tag and expiry), `Ok(Some(_))` naming anyone else or an ended instance (`foreign`), `Ok(None)`, or an error. -/
inductive Readback (Tag : Type) where
  | own (tag : Tag) (expiresAt : Int)
  | foreign
  | absent
  | error
  deriving DecidableEq

/-- `renew_once`'s classification of its write: the write over the observed tag (`write`); after a conflict, a read of
the key (`readback`); then a second conditional write (`second`): over the own record's tag when the readback found it
(the adoption), or the Absent-CAS rejoin when it found the key absent; if that conflicts, a second read (`reread`).
Only one of the two second writes happens, so they share `second` and `reread`. -/
def classify {Tag : Type} (write : Cas Tag) (readback : Readback Tag) (second : Cas Tag) (reread : Readback Tag) :
    Outcome Tag :=
  match write with
  | .applied tag => .applied tag
  | .error => .failed
  | .conflict =>
    match readback with
    | .own tag expiresAt =>
      match second with
      | .applied adopted => .applied adopted
      | .error => .conflictOwn tag expiresAt
      | .conflict =>
        match reread with
        | .own latest latestExpiry => .conflictOwn latest latestExpiry
        | .foreign => .conflictForeign
        | .absent => .conflictAbsent
        | .error => .conflictOwn tag expiresAt
    | .foreign => .conflictForeign
    | .error => .failed
    | .absent =>
      match second with
      | .applied tag => .applied tag
      | .error => .conflictAbsent
      | .conflict =>
        match reread with
        | .own latest latestExpiry => .conflictOwn latest latestExpiry
        | .foreign => .conflictForeign
        | _ => .conflictAbsent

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

theorem a_present_foreign_record_displaces {Tag : Type} (ttl now : Int) (prior : Presence Tag) :
    renew ttl now prior .conflictForeign = .displaced := by
  cases prior <;> rfl

theorem only_a_present_foreign_record_displaces {Tag : Type} (ttl now : Int) (prior : Presence Tag)
    (outcome : Outcome Tag) (displaced : renew ttl now prior outcome = .displaced) :
    prior = .displaced ∨ outcome = .conflictForeign := by
  cases prior with
  | displaced => exact Or.inl rfl
  | starting =>
    cases outcome with
    | conflictForeign => exact Or.inr rfl
    | applied _ => simp [renew, answered] at displaced
    | conflictOwn _ e =>
      by_cases expired : e ≤ now
      · simp [renew, answered, expired] at displaced
      · simp [renew, answered, expired] at displaced
    | conflictAbsent => simp [renew, answered] at displaced
    | failed => simp [renew, answered, afterFailure] at displaced
  | active _ expiresAt =>
    cases outcome with
    | conflictForeign => exact Or.inr rfl
    | applied _ => simp [renew, answered] at displaced
    | conflictOwn _ e =>
      by_cases expired : e ≤ now
      · simp [renew, answered, expired] at displaced
      · simp [renew, answered, expired] at displaced
    | conflictAbsent => simp [renew, answered] at displaced
    | failed =>
      by_cases expired : expiresAt ≤ now
      · simp [renew, answered, afterFailure, expired] at displaced
      · simp [renew, answered, afterFailure, expired] at displaced
  | lapsed _ _ =>
    cases outcome with
    | conflictForeign => exact Or.inr rfl
    | applied _ => simp [renew, answered] at displaced
    | conflictOwn _ e =>
      by_cases expired : e ≤ now
      · simp [renew, answered, expired] at displaced
      · simp [renew, answered, expired] at displaced
    | conflictAbsent => simp [renew, answered] at displaced
    | failed => simp [renew, answered, afterFailure] at displaced

theorem a_failed_renewal_never_displaces {Tag : Type} (ttl now : Int) (prior : Presence Tag)
    (live : prior ≠ .displaced) : renew ttl now prior .failed ≠ .displaced := by
  intro displaced
  rcases only_a_present_foreign_record_displaces ttl now prior .failed displaced with gone | conflict
  · exact live gone
  · cases conflict

/-- An absent record never displaces: the agent lapses with no last tag, so its next write expects the key's absence
(an Absent-CAS rejoin). -/
theorem an_absent_record_lapses_to_an_absent_cas_rejoin {Tag : Type} (ttl now : Int) (prior : Presence Tag)
    (live : prior ≠ .displaced) :
    ∃ since, renew ttl now prior .conflictAbsent = .lapsed since none ∧
      (renew ttl now prior .conflictAbsent).observed = none := by
  cases prior with
  | displaced => exact absurd rfl live
  | starting => exact ⟨now, rfl, rfl⟩
  | active _ expiresAt => exact ⟨expiresAt, rfl, rfl⟩
  | lapsed since _ => exact ⟨since, rfl, rfl⟩

/-- The outcome is a present foreign record only when a read after a conflict found a foreign record: a write error,
a readback error, an absent record and this process's own record never displace. -/
theorem a_foreign_outcome_is_a_present_record_read_after_a_conflict {Tag : Type} (write : Cas Tag)
    (readback : Readback Tag) (second : Cas Tag) (reread : Readback Tag)
    (foreign : classify write readback second reread = .conflictForeign) :
    write = .conflict ∧ (readback = .foreign ∨ (second = .conflict ∧ reread = .foreign)) := by
  cases write with
  | applied _ => simp [classify] at foreign
  | error => simp [classify] at foreign
  | conflict =>
    refine ⟨rfl, ?_⟩
    cases readback with
    | foreign => exact Or.inl rfl
    | error => simp [classify] at foreign
    | own _ _ =>
      cases second with
      | applied _ => simp [classify] at foreign
      | error => simp [classify] at foreign
      | conflict =>
        cases reread with
        | foreign => exact Or.inr ⟨rfl, rfl⟩
        | own _ _ => simp [classify] at foreign
        | absent => simp [classify] at foreign
        | error => simp [classify] at foreign
    | absent =>
      cases second with
      | applied _ => simp [classify] at foreign
      | error => simp [classify] at foreign
      | conflict =>
        cases reread with
        | foreign => exact Or.inr ⟨rfl, rfl⟩
        | own _ _ => simp [classify] at foreign
        | absent => simp [classify] at foreign
        | error => simp [classify] at foreign

/-- A conflict whose readback finds this process's own record is adopted: it displaces only if a foreign record
replaced the own one before the reread. -/
theorem an_own_record_read_after_a_conflict_displaces_only_after_a_foreign_reread {Tag : Type} (tag : Tag)
    (expiresAt : Int) (second : Cas Tag) (reread : Readback Tag)
    (foreign : classify .conflict (.own tag expiresAt) second reread = .conflictForeign) :
    second = .conflict ∧ reread = .foreign := by
  rcases a_foreign_outcome_is_a_present_record_read_after_a_conflict _ _ _ _ foreign with ⟨_, own | later⟩
  · cases own
  · exact later

/-- An adopted own record is observed with its tag, and an unexpired one leaves the agent `Active` (Live). -/
theorem an_adopted_own_record_is_observed_and_never_displaces {Tag : Type} (ttl now expiresAt : Int) (tag : Tag)
    (prior : Presence Tag) (live : prior ≠ .displaced) :
    (renew ttl now prior (.conflictOwn tag expiresAt)).observed = some tag ∧
      renew ttl now prior (.conflictOwn tag expiresAt) ≠ .displaced := by
  cases prior with
  | displaced => exact absurd rfl live
  | starting =>
    by_cases expired : expiresAt ≤ now
    · simp [renew, answered, expired, Presence.observed]
    · simp [renew, answered, expired, Presence.observed]
  | active _ _ =>
    by_cases expired : expiresAt ≤ now
    · simp [renew, answered, expired, Presence.observed]
    · simp [renew, answered, expired, Presence.observed]
  | lapsed _ _ =>
    by_cases expired : expiresAt ≤ now
    · simp [renew, answered, expired, Presence.observed]
    · simp [renew, answered, expired, Presence.observed]

theorem an_unexpired_own_record_is_adopted_live {Tag : Type} (ttl now expiresAt : Int) (tag : Tag)
    (prior : Presence Tag) (live : prior ≠ .displaced) (unexpired : now < expiresAt) :
    renew ttl now prior (.conflictOwn tag expiresAt) = .active tag expiresAt := by
  have notExpired : ¬ expiresAt ≤ now := Int.not_le.mpr unexpired
  cases prior with
  | displaced => exact absurd rfl live
  | starting => simp [renew, answered, notExpired]
  | active _ _ => simp [renew, answered, notExpired]
  | lapsed _ _ => simp [renew, answered, notExpired]

/-- A lost CAS reply never displaces: a renewal whose write applied but whose reply was lost is a failed renewal, and
the next renewal's conflict reads back this process's own record and adopts it, so the agent is displaced only if a
foreign record replaced its own before the reread. -/
theorem a_lost_cas_reply_never_displaces {Tag : Type} (ttl now later expiresAt : Int) (tag : Tag)
    (prior : Presence Tag) (live : prior ≠ .displaced) (second : Cas Tag) (reread : Readback Tag)
    (stillOwn : reread ≠ .foreign) :
    renew ttl later (renew ttl now prior .failed) (classify .conflict (.own tag expiresAt) second reread) ≠
      .displaced := by
  intro displaced
  rcases only_a_present_foreign_record_displaces ttl later _ _ displaced with gone | foreign
  · exact a_failed_renewal_never_displaces ttl now prior live gone
  · exact stillOwn (an_own_record_read_after_a_conflict_displaces_only_after_a_foreign_reread _ _ _ _ foreign).2

theorem a_transport_error_never_displaces {Tag : Type} (readback : Readback Tag) (second : Cas Tag)
    (reread : Readback Tag) :
    classify (.error : Cas Tag) readback second reread = .failed ∧
      classify (.conflict : Cas Tag) .error second reread = .failed :=
  ⟨rfl, rfl⟩

/-- An absent record is rejoined by the Absent-CAS when it applies, and lapses otherwise. -/
theorem an_absent_record_is_rejoined_by_absent_cas {Tag : Type} (tag : Tag) (reread : Readback Tag) :
    classify (.conflict : Cas Tag) .absent (.applied tag) reread = .applied tag ∧
      classify (.conflict : Cas Tag) .absent .error reread = .conflictAbsent ∧
      classify (.conflict : Cas Tag) .absent .conflict .absent = .conflictAbsent :=
  ⟨rfl, rfl, rfl⟩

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

/- `MembershipAgent::withdraw_on_cancel` refines the live agent's BeginWithdraw / FinishWithdraw
in IdentityAndMembershipConcurrency and also covers cancellation during entry.
The monotonic timeout covers the whole future, including the mutex wait.
Times here are nanoseconds, and the bound is on the requested wait, excluding executor delay.
Ending the caller does not imply that the register removed the advertisement. -/
inductive CancelEvent where
  | beginWithdraw (budget : Nat)
  | returned (elapsed : Nat)
  | timedOut
  | exited
  deriving DecidableEq

def cancelBudget (ttl : Nat) : Nat := min ttl 2000000000

/-- A missing completion includes a lost reply.
At the deadline either observation gives the same wait and terminal exit. -/
def cancelTrace (ttl : Nat) (completion : Option Nat) : List CancelEvent :=
  let budget := cancelBudget ttl
  let outcome := match completion with
    | none => CancelEvent.timedOut
    | some elapsed => if elapsed ≤ budget then CancelEvent.returned elapsed else .timedOut
  [.beginWithdraw budget, outcome, .exited]

theorem cancellation_awaits_one_bounded_withdrawal_then_exits (ttl : Nat) (completion : Option Nat) :
    ∃ budget outcome, cancelTrace ttl completion = [.beginWithdraw budget, outcome, .exited] ∧
      budget ≤ ttl ∧ budget ≤ 2000000000 ∧
      (outcome = .timedOut ∨ ∃ elapsed, completion = some elapsed ∧
        outcome = .returned elapsed ∧ elapsed ≤ budget) := by
  unfold cancelTrace
  refine ⟨cancelBudget ttl, _, rfl, Nat.min_le_left _ _, Nat.min_le_right _ _, ?_⟩
  cases completion with
  | none => exact Or.inl rfl
  | some elapsed =>
    by_cases h : elapsed ≤ cancelBudget ttl
    · exact Or.inr ⟨elapsed, rfl, ite_eq_left h, h⟩
    · exact Or.inl (ite_eq_right h)

theorem a_missing_withdrawal_reply_spends_only_the_cancel_budget (ttl : Nat) :
    cancelTrace ttl none = [.beginWithdraw (min ttl 2000000000), .timedOut, .exited] := rfl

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

theorem an_absent_record_drains_nothing {Tag : Type} (membershipConfig : Config) (drainTakes ttl now : Int)
    (prior : Presence Tag) (live : prior ≠ .displaced) :
    exitDrain membershipConfig drainTakes (renew ttl now prior .conflictAbsent) = none := by
  obtain ⟨since, lapsed, _⟩ := an_absent_record_lapses_to_an_absent_cas_rejoin ttl now prior live
  rw [lapsed]
  rfl

/-! A published `PoolView` and `Membership::replace`. -/

structure Snapshot (Member : Type) where
  version : Nat
  refreshBy : Int
  complete : Bool
  members : List Member
  deriving DecidableEq

/-- `MemberStatus`. -/
inductive Status (Member : Type) where
  | live (member : Member)
  | absent
  | unknown
  deriving DecidableEq

/-- `Membership::replace`: a view replaces the held one only at an equal or higher version. -/
def install {Member : Type} (incoming : Snapshot Member) : Option (Snapshot Member) → Option (Snapshot Member)
  | none => some incoming
  | some current => if current.version ≤ incoming.version then some incoming else some current

/-- `PoolView::is_fresh`: a view answers strictly before its summary's refresh deadline. -/
def fresh {Member : Type} (now : Int) : Option (Snapshot Member) → Option (Snapshot Member)
  | none => none
  | some snapshot => if now < snapshot.refreshBy then some snapshot else none

/-- The live-match predicate of `by_writer_key` and `by_node`: the lookup key matches and the record is unexpired. -/
def liveMatch {Member : Type} (keyed : Member → Bool) (expiresAt : Member → Int) (now : Int) (member : Member) :
    Bool :=
  keyed member && decide (now < expiresAt member)

/-- On an exact node match the time a lease protects its logs is the time a fresh
registration cannot replace the corresponding seat. -/
theorem live_iff_new_registration_refused {Tag : Type} [DecidableEq Tag]
    (tag : Tag) (now expiresAt : Int) :
    liveMatch (fun _ : Int => true) id now expiresAt = true ↔
      controlRegistrationApplies now (some (tag, expiresAt)) none = false := by
  by_cases live : now < expiresAt
  · rw [control_registration_refuses_a_live_lease tag now expiresAt live]
    simp [liveMatch, live]
  · have expired : expiresAt ≤ now := by omega
    rw [control_registration_replaces_an_expired_lease tag now expiresAt expired]
    simp [liveMatch, live]

/-- `PoolView::by_writer_key` and `PoolView::by_node`. -/
def lookup {Member : Type} (now : Int) (keyed : Member → Bool) (expiresAt : Member → Int)
    (held : Option (Snapshot Member)) : Status Member :=
  match fresh now held with
  | none => .unknown
  | some snapshot =>
    match snapshot.members.find? (liveMatch keyed expiresAt now) with
    | some member => .live member
    | none => if snapshot.complete then .absent else .unknown

theorem a_missing_or_stale_snapshot_is_unknown {Member : Type} (now : Int) (keyed : Member → Bool)
    (expiresAt : Member → Int) (held : Option (Snapshot Member))
    (stale : fresh now held = none) :
    lookup now keyed expiresAt held = .unknown := by
  simp [lookup, stale]

theorem an_incomplete_snapshot_miss_is_unknown {Member : Type} (now : Int)
    (keyed : Member → Bool) (expiresAt : Member → Int) (held : Option (Snapshot Member))
    (snapshot : Snapshot Member) (freshness : fresh now held = some snapshot)
    (incomplete : snapshot.complete = false)
    (miss : snapshot.members.find? (liveMatch keyed expiresAt now) = none) :
    lookup now keyed expiresAt held = .unknown := by
  simp [lookup, freshness, incomplete, miss]

theorem an_invalidated_monitor_answers_unknown {Member : Type} (now : Int) (keyed : Member → Bool)
    (expiresAt : Member → Int) : lookup now keyed expiresAt none = .unknown := rfl

theorem absent_comes_only_from_a_fresh_complete_snapshot_without_a_live_match {Member : Type} (now : Int)
    (keyed : Member → Bool) (expiresAt : Member → Int) (held : Option (Snapshot Member))
    (absent : lookup now keyed expiresAt held = .absent) :
    ∃ snapshot, fresh now held = some snapshot ∧ snapshot.complete = true ∧
      ∀ member ∈ snapshot.members, keyed member = true → expiresAt member ≤ now := by
  unfold lookup at absent
  cases freshness : fresh now held with
  | none => simp [freshness] at absent
  | some snapshot =>
    cases found : snapshot.members.find? (liveMatch keyed expiresAt now) with
    | some member => simp [freshness, found] at absent
    | none =>
      cases coverage : snapshot.complete with
      | false => simp_all
      | true =>
        refine ⟨snapshot, rfl, by first | rfl | exact coverage, ?_⟩
        intro member present matching
        have unmatched := List.find?_eq_none.mp found member present
        simp only [liveMatch, matching, Bool.true_and, decide_eq_true_eq] at unmatched
        exact Int.not_lt.mp unmatched

theorem live_is_an_unexpired_match_in_a_fresh_snapshot {Member : Type} (now : Int)
    (keyed : Member → Bool) (expiresAt : Member → Int) (held : Option (Snapshot Member)) (member : Member)
    (live : lookup now keyed expiresAt held = .live member) :
    ∃ snapshot, fresh now held = some snapshot ∧ member ∈ snapshot.members ∧
      keyed member = true ∧ now < expiresAt member := by
  unfold lookup at live
  cases freshness : fresh now held with
  | none => simp [freshness] at live
  | some snapshot =>
    cases found : snapshot.members.find? (liveMatch keyed expiresAt now) with
    | none => cases coverage : snapshot.complete <;> simp_all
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

/-- A present foreign record handled as a transport failure (`a_present_foreign_record_displaces`). -/
private def answeredIgnoringConflict (ttl now : Int) (prior : Presence Nat) : Outcome Nat → Presence Nat
  | .applied tag => .active tag (now + ttl)
  | .conflictOwn tag expiresAt => answered ttl now prior (.conflictOwn tag expiresAt)
  | .conflictForeign => afterFailure now prior
  | .conflictAbsent => .lapsed (rejoinSince now prior) none
  | .failed => afterFailure now prior

theorem a_foreign_tag_handled_as_a_failure_keeps_advertising :
    answeredIgnoringConflict 10 0 (.active 1 5) .conflictForeign = .active 1 5 ∧
      renew 10 0 (.active 1 5 : Presence Nat) .conflictForeign = .displaced := by decide

/-- A transport failure that displaces (`a_failed_renewal_never_displaces`). -/
private def answeredDisplacingOnFailure (ttl now : Int) (prior : Presence Nat) : Outcome Nat → Presence Nat
  | .applied tag => .active tag (now + ttl)
  | .conflictOwn tag expiresAt => answered ttl now prior (.conflictOwn tag expiresAt)
  | .conflictForeign => .displaced
  | .conflictAbsent => .lapsed (rejoinSince now prior) none
  | .failed => if prior = .starting then .starting else .displaced

theorem a_failure_that_displaces_drains_a_live_agent :
    answeredDisplacingOnFailure 10 0 (.active 1 5) .failed = .displaced ∧
      renew 10 0 (.active 1 5 : Presence Nat) .failed ≠ .displaced := by decide

/-- The rule before bd77185162: every conflict displaces, so an agent whose expired record was deleted parks
everything and exits (`an_absent_record_lapses_to_an_absent_cas_rejoin`, `an_absent_record_drains_nothing`). -/
private def answeredDisplacingOnAbsent (ttl now : Int) (prior : Presence Nat) : Outcome Nat → Presence Nat
  | .applied tag => .active tag (now + ttl)
  | .conflictOwn tag expiresAt => answered ttl now prior (.conflictOwn tag expiresAt)
  | .conflictForeign => .displaced
  | .conflictAbsent => .displaced
  | .failed => afterFailure now prior

theorem an_absent_record_that_displaces_drains_a_rejoinable_agent :
    answeredDisplacingOnAbsent 10 20 (.active 1 5) .conflictAbsent = .displaced ∧
      renew 10 20 (.active 1 5 : Presence Nat) .conflictAbsent = .lapsed 5 none := by decide

/-- A lapse on an absent record that keeps its last tag: every later write expects a tag the key no longer holds,
conflicts, and the agent never rejoins (`an_absent_record_lapses_to_an_absent_cas_rejoin`). -/
private def answeredKeepingLastTag (ttl now : Int) (prior : Presence Nat) : Outcome Nat → Presence Nat
  | .applied tag => .active tag (now + ttl)
  | .conflictOwn tag expiresAt => answered ttl now prior (.conflictOwn tag expiresAt)
  | .conflictForeign => .displaced
  | .conflictAbsent => .lapsed (rejoinSince now prior) prior.observed
  | .failed => afterFailure now prior

theorem a_lapse_that_keeps_its_tag_never_writes_absent :
    (answeredKeepingLastTag 10 20 (.active 1 5) .conflictAbsent).observed = some 1 ∧
      (renew 10 20 (.active 1 5 : Presence Nat) .conflictAbsent).observed = none := by decide

/-- A readback error classified as a present foreign record
(`a_foreign_outcome_is_a_present_record_read_after_a_conflict`). -/
private def classifyDisplacingOnReadError (write : Cas Nat) (readback : Readback Nat) (second : Cas Nat)
    (reread : Readback Nat) : Outcome Nat :=
  match write, readback with
  | .conflict, .error => .conflictForeign
  | _, _ => classify write readback second reread

theorem a_readback_error_that_displaces_breaks_the_classification :
    classifyDisplacingOnReadError .conflict .error .error .error = .conflictForeign ∧
      classify (.conflict : Cas Nat) .error .error .error = .failed := by decide

/-- A conflict classified without its readback, every conflict foreign (the rule before bd77185162). -/
private def classifyWithoutReadback (write : Cas Nat) : Outcome Nat :=
  match write with
  | .applied tag => .applied tag
  | .conflict => .conflictForeign
  | .error => .failed

theorem a_conflict_without_its_readback_displaces_on_an_absent_record :
    classifyWithoutReadback .conflict = .conflictForeign ∧
      classify (.conflict : Cas Nat) .absent (.applied 2) .absent = .applied 2 := by decide

/-- The rule before be1c9003b7: any present record read after a conflict is foreign, so a renewal whose CAS applied but
whose reply was lost meets its own newer record and displaces itself (`a_lost_cas_reply_never_displaces`). -/
private def classifyOwnAsForeign (write : Cas Nat) (readback : Readback Nat) (second : Cas Nat)
    (reread : Readback Nat) : Outcome Nat :=
  match write, readback with
  | .conflict, .own _ _ => .conflictForeign
  | _, _ => classify write readback second reread

theorem a_lost_reply_read_as_foreign_displaces_its_own_agent :
    renew 10 20 (renew 10 0 (.active 1 30 : Presence Nat) .failed)
        (classifyOwnAsForeign .conflict (.own 2 25) (.applied 3) .absent) = .displaced ∧
      renew 10 20 (renew 10 0 (.active 1 30 : Presence Nat) .failed)
        (classify .conflict (.own 2 25) (.applied 3) .absent) = .active 3 30 := by decide

/-- The park-all drain without its timeout (`a_displaced_agent_exits_within_its_park_deadline`). -/
private def drainWithoutTimeout (drainTakes : Int) : Presence Nat → Option Int
  | .displaced => some drainTakes
  | _ => none

private def membershipConfig : Config := ⟨15000, 5000, by decide⟩

theorem using_only_one_limit_can_admit_a_late_withdrawal :
    cancelTrace 15000000000 (some 3000000000) = [.beginWithdraw 2000000000, .timedOut, .exited] ∧
    cancelTrace 500000000 (some 600000000) = [.beginWithdraw 500000000, .timedOut, .exited] := by
  decide

theorem a_drain_without_its_timeout_outlasts_the_deadline :
    drainWithoutTimeout 9000 .displaced = some 9000 ∧ ¬ (9000 : Int) ≤ membershipConfig.parkDeadline ∧
      exitDrain membershipConfig 9000 (Presence.displaced : Presence Nat) = some 5000 := by decide

/-- A missing or stale snapshot collapsed into `Absent` (`a_missing_or_stale_snapshot_is_unknown`). -/
private def lookupCollapsingStale (now : Int) (keyed : Nat → Bool) (expiresAt : Nat → Int)
    (held : Option (Snapshot Nat)) : Status Nat :=
  match fresh now held with
  | none => .absent
  | some snapshot =>
    match snapshot.members.find? (liveMatch keyed expiresAt now) with
    | some member => .live member
    | none => if snapshot.complete then .absent else .unknown

private def stale : Option (Snapshot Nat) := some ⟨1, 5000, true, [3]⟩

theorem a_publication_expires_at_its_refresh_deadline :
    fresh 4999 stale = stale ∧ fresh 5000 stale = none ∧ fresh 5001 stale = none := by decide

theorem a_stale_snapshot_collapsed_into_absent_hides_a_live_member :
    lookupCollapsingStale 100000 (· == 3) (fun _ => 200000) stale = .absent ∧
      lookup 100000 (· == 3) (fun _ => 200000) stale = .unknown := by decide

/-- The miss branch without its census coverage requirement. -/
private def lookupIgnoringCoverage (now : Int) (keyed : Nat → Bool) (expiresAt : Nat → Int)
    (held : Option (Snapshot Nat)) : Status Nat :=
  match fresh now held with
  | none => .unknown
  | some snapshot =>
    match snapshot.members.find? (liveMatch keyed expiresAt now) with
    | some member => .live member
    | none => .absent

theorem an_incomplete_snapshot_cannot_establish_absence :
    let incomplete : Option (Snapshot Nat) := some ⟨1, 5000, false, [3]⟩
    lookupIgnoringCoverage 1000 (· == 4) (fun _ => 2000) incomplete = .absent ∧
      lookup 1000 (· == 4) (fun _ => 2000) incomplete = .unknown ∧
      lookup 1000 (· == 3) (fun _ => 2000) incomplete = .live 3 := by decide

/-- A snapshot read without its staleness bound (`a_missing_or_stale_snapshot_is_unknown`). -/
private def freshIgnoringStaleness : Option (Snapshot Nat) → Option (Snapshot Nat) := id

theorem a_snapshot_without_its_staleness_bound_answers_from_stale_data :
    freshIgnoringStaleness stale = stale ∧ fresh 100000 stale = none := by decide

/-- A match that ignores the record's expiry (`live_is_an_unexpired_match_in_a_fresh_snapshot`). -/
private def lookupIgnoringExpiry (now : Int) (keyed : Nat → Bool) (held : Option (Snapshot Nat)) :
    Status Nat :=
  match fresh now held with
  | none => .unknown
  | some snapshot =>
    match snapshot.members.find? keyed with
    | some member => .live member
    | none => if snapshot.complete then .absent else .unknown

private def current : Option (Snapshot Nat) := some ⟨1, 5000, true, [3]⟩

theorem an_expired_record_without_its_expiry_check_is_live :
    lookupIgnoringExpiry 100 (· == 3) current = .live 3 ∧
      lookup 100 (· == 3) (fun _ => 50) current = .absent := by decide

end Controls

end RTDB.Cell.Membership
