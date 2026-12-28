import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

/-! The contracts in `session/src/capture/capture_step.rs`, `session/src/txn/basis.rs`, `session/src/session_write/placed_write/found_step.rs` and
`session/src/key_births/settle_step.rs` plus `session/src/session_write/write_retry/write_retry_w41_step.rs` describe read, write and retry decisions of `RTDB.Query.ExplicitSession`. -/

namespace RTDB.Link.transaction_basis

open RTDB.Query

def standsOf : ExplicitSession.Stands → Stands
  | .idle => .Idle
  | .undeclared => .Undeclared
  | .declared => .Declared
  | .pinned => .Pinned
  | .unopened keyed => .Unopened keyed
  | .staged confirmed => .Staged confirmed
  | .failed => .Failed

def readAtOf : ExplicitSession.ReadAt → ReadAt
  | .refused => .Refused
  | .kept => .Kept
  | .fixed => .Fixed
  | .once => .Once
  | .staged => .Staged

def confirmOf : ExplicitSession.Confirm → Confirm
  | .openFresh => .Open
  | .reopen => .Reopen
  | .goesOn => .Stands

def stageOf : ExplicitSession.Stage → Stage
  | .begins => .Begins
  | .continues => .Continues
  | .readOnly => .ReadOnly

def declaresOf : ExplicitSession.Declares → Declares
  | .zone => .Zone
  | .readOnly => .ReadOnly
  | .readWrite keyed => .ReadWrite keyed

def shapeOf : ExplicitSession.Shape → Shape
  | .outside => .Outside
  | .fixed => .Fixed
  | .lateKey => .LateKey
  | .dropsKey => .DropsKey
  | .takes => .Takes

def cameOf : ExplicitSession.BatchAnswer → Came
  | .resolved empty => .Resolved empty
  | .failure stopped => .Failed stopped

def foundOf : ExplicitSession.Resolution → Found
  | .writes => .Writes
  | .empty => .Nothing
  | .failed => .Failed
  | .stopped => .Stopped

def judgmentOf : ExplicitSession.Judgment → JudgedAt
  | .kept => .Kept
  | .fresh => .Fresh

def failureOf : ExplicitSession.Failure → FailedBy
  | .reported => .Statement
  | .lostSnapshot => .Snapshot

def requestOf : ExplicitSession.Request → Asks
  | .finish => .End
  | .commit => .Commit
  | .inspect => .Inspection
  | .work => .Work

def replyOf : ExplicitSession.Reply → Heard
  | .accepted => .Accepted
  | .overtaken => .Overtaken
  | .aborted => .Failed

def zoneOf : ExplicitSession.ZoneTarget → Zone
  | .session => .Session
  | .transaction => .Transaction
  | .fixed => .Fixed

def rowsOf : ExplicitSession.ReadSource → Rows
  | .namedCut => .Token
  | .atTime => .AsOf
  | .newest => .Newest

def startOf : ExplicitSession.AttemptOrigin → Start
  | .staged => .Staged
  | .fresh draws => .New draws

def modeOf : ExplicitSession.ReadMode → WriteReadMode
  | .optimistic => .Optimistic
  | .linearizable => .Linearizable

def originalOf : ExplicitSession.OriginalBirth → Original
  | .live => .Live
  | .ended => .Ended
  | .lost => .Lost

def historyOf : ExplicitSession.ReceiptHistory → History
  | .soFar => .SoFar
  | .whole => .Whole
  | .survived => .Survived

def lookupOf : Option ExplicitSession.ReceiptHistory → Lookup
  | none => .Unread
  | some history => .Missed (historyOf history)

def keyOf : ExplicitSession.ReboundKey → Key
  | .released => .Released
  | .pending => .Open
  | .historyLost => .HistoryLost
  | .unknown => .Unknown

theorem link_reads_at (stands : ExplicitSession.Stands) (autoCommit : Bool) :
    reads_at (standsOf stands) autoCommit = readAtOf (ExplicitSession.readsAt stands autoCommit) := by
  cases stands <;> cases autoCommit <;> simp [reads_at, standsOf, readAtOf, ExplicitSession.readsAt]

theorem link_confirms (stands : ExplicitSession.Stands) :
    confirms (standsOf stands) = confirmOf (ExplicitSession.confirms stands) := by
  rcases stands with _ | _ | _ | _ | _ | ⟨_ | _⟩ | _ <;>
    simp [confirms, standsOf, confirmOf, ExplicitSession.confirms]

theorem link_stages (stands : ExplicitSession.Stands) :
    stages (standsOf stands) = stageOf (ExplicitSession.stages stands) := by
  cases stands <;> simp [stages, standsOf, stageOf, ExplicitSession.stages]

theorem link_shapes (stands : ExplicitSession.Stands) (autoCommit : Bool) (to : ExplicitSession.Declares) :
    shapes (standsOf stands) autoCommit (declaresOf to) =
      shapeOf (ExplicitSession.shapes stands autoCommit to) := by
  rcases stands with _ | _ | _ | _ | ⟨_ | _⟩ | _ | _ <;> cases autoCommit <;> rcases to with _ | _ | ⟨_ | _⟩ <;>
    simp [shapes, standsOf, declaresOf, shapeOf, ExplicitSession.shapes, ExplicitSession.fixes, ExplicitSession.revises]

theorem link_confirmed_first (returning draws : Bool) :
    confirmed_first returning draws ↔ ExplicitSession.opensConfirmed returning draws = true := by
  cases returning <;> cases draws <;> simp [confirmed_first, ExplicitSession.opensConfirmed]

theorem link_shown_after_returning (shown succeeded : Bool) :
    shown_after_returning shown succeeded ↔ ExplicitSession.shownAfterReturning shown succeeded = true := by
  cases shown <;> cases succeeded <;> simp [shown_after_returning, ExplicitSession.shownAfterReturning]

theorem link_settled_spec (confirmed shown : Bool) :
    settled_spec confirmed shown ↔ ExplicitSession.basisSettled confirmed shown = true := by
  cases confirmed <;> cases shown <;> simp [settled_spec, ExplicitSession.basisSettled]

private def changeOf : Option Bool → Change
  | none => .Begin
  | some ownsWork => .Stop ownsWork

theorem link_stop_after (previous : Bool) (attempt : Option Bool) :
    stop_after previous (changeOf attempt) ↔ ExplicitSession.watchStopped previous attempt = true := by
  cases attempt with
  | none => simp [stop_after, changeOf, ExplicitSession.watchStopped]
  | some ownsWork =>
    cases previous <;> cases ownsWork <;> simp [stop_after, changeOf, ExplicitSession.watchStopped]

theorem link_kept_refusal (heldStop : Option Bool) :
    kept_refusal heldStop ↔ ExplicitSession.keptRefusal heldStop := by
  cases heldStop <;> simp [kept_refusal, ExplicitSession.keptRefusal]

theorem link_staged_stop (cancelled detached requestCancelled : Bool) :
    staged_stop cancelled detached requestCancelled ↔
      ExplicitSession.stagedStop cancelled detached requestCancelled = true := by
  cases cancelled <;> cases detached <;> cases requestCancelled <;> simp [staged_stop, ExplicitSession.stagedStop]

theorem link_resolution_of (answer : ExplicitSession.BatchAnswer) :
    resolution_of (cameOf answer) = foundOf (ExplicitSession.resolutionOf answer) := by
  rcases answer with ⟨_ | _⟩ | ⟨_ | _⟩ <;> rfl

theorem link_judged (settled : Bool) (result : ExplicitSession.Resolution) :
    judged settled (foundOf result) = judgmentOf (ExplicitSession.judgedAt settled result) := by
  cases settled <;> cases result <;>
    (unfold judged foundOf judgmentOf ExplicitSession.judgedAt
     dsimp only
     split <;> simp_all)

theorem link_resolves_again_spec (shown : Bool) :
    resolves_again_spec shown ↔ ExplicitSession.mayResolveAgain shown = true := by
  cases shown <;> simp [resolves_again_spec, ExplicitSession.mayResolveAgain]

def probeOf : ExplicitSession.StatusProbe → Probe
  | .skip => .Skip
  | .first => .First
  | .repeatLookup => .Repeat

theorem link_status_probe (resumable : Bool) (round : Nat) :
    status_probe resumable round = probeOf (ExplicitSession.statusProbe resumable round) := by
  cases resumable <;> cases round <;> simp [status_probe, probeOf, ExplicitSession.statusProbe]

def receiptActionOf : ExplicitSession.ReceiptAction → AfterReceipt
  | .answer => .Answers
  | .refuse => .Refuses
  | .retry => .ResolvesAgain

theorem link_follows (conflicted unread : Bool) :
    follows conflicted unread = receiptActionOf (ExplicitSession.afterReceipt conflicted unread) := by
  cases conflicted <;> cases unread <;> simp [follows, receiptActionOf, ExplicitSession.afterReceipt]

theorem link_heard (failure : Option ExplicitSession.Failure) (request : ExplicitSession.Request) :
    heard (failure.map failureOf) (requestOf request) = replyOf (ExplicitSession.replyTo failure request) := by
  cases failure with
  | none =>
    rw [Option.map_none]
    cases request <;>
      (unfold heard requestOf replyOf ExplicitSession.replyTo
       dsimp only
       (repeat' split) <;> simp_all)
  | some f =>
    rw [Option.map_some]
    cases f <;> cases request <;>
      (unfold heard failureOf requestOf replyOf ExplicitSession.replyTo
       dsimp only
       (repeat' split) <;> simp_all)

theorem link_zone_moved (stands : ExplicitSession.Stands) :
    zone_moved (standsOf stands) = zoneOf (ExplicitSession.zoneTarget stands) := by
  cases stands <;> simp [zone_moved, standsOf, zoneOf, ExplicitSession.zoneTarget]

theorem link_rows_of (token time clock : Bool) :
    rows_of token time clock = rowsOf (ExplicitSession.readSource token time clock) := by
  cases token <;> cases time <;> cases clock <;> simp [rows_of, rowsOf, ExplicitSession.readSource]

theorem link_mode_of (origin : ExplicitSession.AttemptOrigin) :
    mode_of (startOf origin) = modeOf (ExplicitSession.freshMode origin) := by
  rcases origin with _ | ⟨_ | _⟩ <;>
    simp [mode_of, startOf, modeOf, ExplicitSession.freshMode, ExplicitSession.opensConfirmed]

theorem link_receipt_birth (recorded named : Vector UInt8 16) :
    receipt_birth recorded named ↔ ExplicitSession.receiptBirth recorded named := by
  simp [receipt_birth, ExplicitSession.receiptBirth]

theorem link_home_only (anchored : Bool) :
    home_only anchored ↔ ExplicitSession.homeOnly anchored := by
  cases anchored <;> simp [home_only, ExplicitSession.homeOnly]

theorem link_history_at (original : ExplicitSession.OriginalBirth) (position firstClaim : Nat) :
    history_at (originalOf original) position firstClaim =
      (ExplicitSession.historyAt original position firstClaim).map historyOf := by
  by_cases covers : firstClaim ≤ position
  · cases original <;>
      simp [history_at, ExplicitSession.historyAt, originalOf, historyOf, covers, Nat.not_lt.mpr covers]
  · cases original <;>
      simp [history_at, ExplicitSession.historyAt, originalOf, historyOf, covers, Nat.not_le.mp covers]

theorem link_key_after_miss (history : Option ExplicitSession.ReceiptHistory) :
    key_after_miss (lookupOf history) = keyOf (ExplicitSession.keyAfterMiss history) := by
  rcases history with _ | ⟨_ | _ | _⟩ <;> rfl

#print axioms link_reads_at
#print axioms link_confirms
#print axioms link_stages
#print axioms link_shapes
#print axioms link_confirmed_first
#print axioms link_shown_after_returning
#print axioms link_settled_spec
#print axioms link_stop_after
#print axioms link_kept_refusal
#print axioms link_staged_stop
#print axioms link_resolution_of
#print axioms link_judged
#print axioms link_resolves_again_spec
#print axioms link_status_probe
#print axioms link_follows
#print axioms link_heard
#print axioms link_zone_moved
#print axioms link_rows_of
#print axioms link_mode_of
#print axioms link_receipt_birth
#print axioms link_home_only
#print axioms link_history_at
#print axioms link_key_after_miss

end RTDB.Link.transaction_basis
