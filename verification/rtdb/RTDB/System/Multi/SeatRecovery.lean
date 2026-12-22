import RTDB.Writer.Schedule
import RTDB.Writer.Sequencer

/-!
# Seat submission and recovery correspondence

The writer's acknowledged end moves in exactly two places, and both are bound here to the native source.

Submission and poll, `rust/crates/log/src/seat.rs`:
- `Seat::send_on` claims `AppendExpectation::for_records(segment, at, records, _)` on the capability's segment after
  its pre-send refusals (`Malformed` on an empty batch, `Fenced` on a moved stand, a seen fence or a withdrawal, an
  unknown outcome while `Stand::unknown_seen`); every refusal claims nothing.
- the `VerifiedPending` future verifies the reply against the exact sending segment and claim
  (`appended.verify(&sent_segment, &bound, verifier)`), then rechecks the cell write fence;
  a rejected, wrong-end, unbound, unauthorized or unknown outcome marks the stand unknown
  (`Stand::mark_unknown_claim`, `Stand::mark_unknown`), so `Stand::is_current_authority` is false.
- `writer/src/pipeline/writer/append.rs` then sets `writer.acknowledged = through` from the verified end.

Recovery and restart, `rust/crates/writer/src/pipeline/writer/recovery.rs::recover_prefix`:
- before `catch_up(head)`: `head < protected` withdraws, `protected = installed.map_or(acknowledged, max)`
  (`Schedule.recoveryAdmits`);
- after `catch_up(head)`: `state.epoch > writer_epoch.epoch || acknowledged + 1 < state.floor` withdraws, so a
  replayed prefix written under a newer authority, or trimmed past the acknowledged end, never serves;
- `resume_position(stream, head, through)` resumes the sequencer at `max(through, version(head))`
  (`RTDB.StreamBasis.resume`) and sets `writer.acknowledged = head`.

Both guards are the Verus-checked `recovery/cursor.rs` `admits` and `serves`, linked to `headAdmits` and
`prefixAdmits` here (link area `writer_recovery`, Verus `segment_boundary` `laws::succession`). The arguments of
the token calls are bound in `shells/funded-clock-range.json` with mutation controls in `shell_tests/writer.py`.
`Schedule.recoveryAdmits` alone accepts the trimmed and the wrong-origin histories below (`head_only_admits_gap`,
`head_only_admits_wrong_origin`); `admits` refuses both.

Premises, not conclusions: the stored frame a reply names is the keeper's durable record (Logkeeper's WAL barrier,
`Stored`), and the cell write fence answer is the authority's (`authorized`).
-/

set_option autoImplicit false

namespace RTDB.System.Multi.SeatRecovery

/-! ## Submission and poll -/

/-- `AppendExpectation`: the sending segment and the claimed positions `[first, first + len)`. -/
structure Claim where
  segment : Nat
  first : Nat
  len : Nat
  deriving DecidableEq, Repr

/-- `AppendExpectation::last`. -/
def Claim.last (c : Claim) : Nat := c.first + c.len - 1

/-- The stored frame a reply authenticates (`VerifiedAppend::packet().expectation()`): its segment and positions. -/
structure Stored where
  segment : Nat
  first : Nat
  last : Nat
  deriving DecidableEq, Repr

/-- A `Stand`'s segment and its two latches. -/
structure Stand where
  segment : Nat
  fence : Bool
  unknown : Bool
  deriving DecidableEq, Repr

/-- `Stand::is_current_authority`. -/
def Stand.current (s : Stand) : Bool := !s.fence && !s.unknown

/-- `Stand::mark_unknown_claim` and `Stand::mark_unknown`. -/
def Stand.markUnknown (s : Stand) : Stand := { s with unknown := true }

/-- `Seat::send_on` up to the keeper call: the claim it sends, or `none` for a refusal that claims nothing. -/
def send (s : Stand) (writer : Nat) (withdrawn : Bool) (first len : Nat) : Option Claim :=
  if len = 0 then none
  else if s.segment ≠ writer then none
  else if (s.fence || withdrawn || s.unknown) = true then none
  else some ⟨writer, first, len⟩

/-- The keeper's answer to a sent claim: a stored frame, a definite refusal, or no answer (unknown, cancelled). -/
inductive Reply where
  | stored (frame : Stored)
  | definite
  | unknown
  deriving DecidableEq, Repr

/-- `VerifiedAppend::verify` against the sending segment and the bound claim. -/
def verifies (c : Claim) (f : Stored) : Bool :=
  decide (f.segment = c.segment ∧ f.first = c.first ∧ f.last = c.last)

/-- The resolved `VerifiedPending`: the acknowledged end it yields and the stand after it.
`authorized` is the cell write fence's recheck after verification. -/
def poll (s : Stand) (c : Claim) (authorized : Bool) : Reply → Option Nat × Stand
  | .stored f =>
    if verifies c f = true then
      if authorized = true then (some f.last, s) else (none, s.markUnknown)
    else (none, s.markUnknown)
  | .definite => (none, s)
  | .unknown => (none, s.markUnknown)

/-- A poll acknowledges only the exact stored frame of its own claim, under authority, at the claim's last position. -/
theorem poll_acknowledges {s : Stand} {c : Claim} {authorized : Bool} {r : Reply} {last : Nat}
    (acked : (poll s c authorized r).1 = some last) :
    r = .stored ⟨c.segment, c.first, c.last⟩ ∧ authorized = true ∧ last = c.last := by
  cases r with
  | definite => simp [poll] at acked
  | unknown => simp [poll] at acked
  | stored f =>
    obtain ⟨segment, first, fLast⟩ := f
    by_cases v : segment = c.segment ∧ first = c.first ∧ fLast = c.last
    · have yes : verifies c ⟨segment, first, fLast⟩ = true := by simpa [verifies] using v
      obtain ⟨h1, h2, h3⟩ := v
      cases authorized with
      | false => simp [poll, yes] at acked
      | true =>
        simp [poll, yes] at acked
        subst h1 h2 h3
        exact ⟨rfl, rfl, acked.symm⟩
    · have no : verifies c ⟨segment, first, fLast⟩ = false := by simpa [verifies] using v
      simp [poll, no] at acked

/-- Every answered poll that acknowledges nothing, other than a definite refusal, ends the stand's authority. -/
theorem unverified_latches {s : Stand} {c : Claim} {authorized : Bool} {r : Reply}
    (missing : (poll s c authorized r).1 = none) (answered : r ≠ .definite) :
    (poll s c authorized r).2.current = false := by
  cases r with
  | definite => exact absurd rfl answered
  | unknown => simp [poll, Stand.current, Stand.markUnknown]
  | stored f =>
    cases v : verifies c f <;> cases authorized <;> simp_all [poll, Stand.current, Stand.markUnknown]

/-- A stand without authority claims nothing more until recovery replaces it. -/
theorem latched_sends_nothing {s : Stand} (latched : s.current = false) (writer : Nat) (withdrawn : Bool)
    (first len : Nat) : send s writer withdrawn first len = none := by
  unfold send
  cases hf : s.fence <;> cases hu : s.unknown <;> simp_all [Stand.current]

/-! ### The concrete submission and its separators -/

def live : Stand := ⟨7, false, false⟩

/-- Positions 11 and 12 on segment 7. -/
def claim : Claim := ⟨7, 11, 2⟩

theorem submitted : send live 7 false 11 2 = some claim ∧
    poll live claim true (.stored ⟨7, 11, 12⟩) = (some 12, live) := by decide

/-- A frame stored on another segment (a reply of the predecessor or a successor) never acknowledges. -/
theorem wrong_segment : poll live claim true (.stored ⟨8, 11, 12⟩) = (none, ⟨7, false, true⟩) := by decide

/-- A frame ending at another position (a torn or merged packet) never acknowledges. -/
theorem wrong_end : poll live claim true (.stored ⟨7, 11, 11⟩) = (none, ⟨7, false, true⟩) ∧
    poll live claim true (.stored ⟨7, 12, 12⟩) = (none, ⟨7, false, true⟩) := by decide

/-- The exact stored frame under revoked authority never acknowledges. -/
theorem revoked : poll live claim false (.stored ⟨7, 11, 12⟩) = (none, ⟨7, false, true⟩) := by decide

/-- A definite refusal claims nothing and keeps authority; an unknown outcome blocks every later send. -/
theorem definite_and_unknown :
    poll live claim true .definite = (none, live) ∧
    poll live claim true .unknown = (none, ⟨7, false, true⟩) ∧
    send ⟨7, false, true⟩ 7 false 13 1 = none ∧ send live 8 false 13 1 = none ∧
    send live 7 true 13 1 = none ∧ send live 7 false 13 0 = none := by decide

/-! ## Recovery admission and restart -/

/-- The values `recover_prefix` compares: the writer's acknowledged end, the end a settled roll or resumption
installed, the fresh head read under the writer epoch, the writer epoch, and the replayed prefix's epoch and floor. -/
structure Recovery where
  acknowledged : Nat
  installed : Option Nat
  head : Nat
  writerEpoch : Nat
  prefixEpoch : Nat
  floor : Nat
  deriving DecidableEq, Repr

/-- The guard before `catch_up(head)`. -/
def Recovery.headAdmits (r : Recovery) : Bool := Schedule.recoveryAdmits r.acknowledged r.installed r.head

/-- The guard after `catch_up(head)`: `!(state.epoch > writer_epoch.epoch || acknowledged + 1 < state.floor)`. -/
def Recovery.prefixAdmits (r : Recovery) : Bool :=
  decide (r.prefixEpoch ≤ r.writerEpoch) && decide (r.floor ≤ r.acknowledged + 1)

/-- `recover_prefix` reaches `writer.acknowledged = head` exactly when both guards pass. -/
def Recovery.admits (r : Recovery) : Bool := r.headAdmits && r.prefixAdmits

theorem admits_iff (r : Recovery) :
    r.admits = true ↔
      (r.acknowledged ≤ r.head ∧ ∀ last, r.installed = some last → last ≤ r.head) ∧
      r.prefixEpoch ≤ r.writerEpoch ∧ r.floor ≤ r.acknowledged + 1 := by
  unfold Recovery.admits Recovery.prefixAdmits Recovery.headAdmits
  rw [Bool.and_eq_true, Schedule.recovery_bounds, Bool.and_eq_true, decide_eq_true_iff, decide_eq_true_iff]

theorem prefix_iff (r : Recovery) :
    r.prefixAdmits = true ↔ r.prefixEpoch ≤ r.writerEpoch ∧ r.floor ≤ r.acknowledged + 1 := by
  unfold Recovery.prefixAdmits
  rw [Bool.and_eq_true, decide_eq_true_iff, decide_eq_true_iff]

/-- Trim removed positions 12 and 13 above the acknowledged end 11, though head and installed end agree at 13. -/
def gap : Recovery := ⟨11, some 13, 13, 2, 2, 14⟩

/-- The same ends and floor, but the replayed prefix was written under epoch 3, above the recovering writer's 2. -/
def wrongOrigin : Recovery := ⟨11, some 13, 13, 2, 3, 12⟩

/-- The same ends under the writer's own epoch, with the floor at the first unacknowledged position. -/
def contiguous : Recovery := ⟨11, some 13, 13, 2, 2, 12⟩

theorem head_only_admits_gap : gap.headAdmits = true ∧ gap.admits = false := by decide

theorem head_only_admits_wrong_origin :
    wrongOrigin.headAdmits = true ∧ wrongOrigin.admits = false := by decide

theorem contiguous_admits : contiguous.admits = true := by decide

/-- An admitted recovery: the restarted writer serves at `acknowledged := head` under its own authority; every
position it replays above its old acknowledged end is still retained; and the sequencer that `resume_position`
resumes at `max(through, version(head))` is aligned with the next log position. -/
theorem restart {r : Recovery} (ok : r.admits = true) {coordinates : StreamBasis}
    {through : Nat} {home : RTDB.Writer.Sequencer.Home}
    (resumed : coordinates.resume r.head through = some (home.last, home.nextLsn)) :
    r.acknowledged ≤ r.head ∧ (∀ last, r.installed = some last → last ≤ r.head) ∧
    r.prefixEpoch ≤ r.writerEpoch ∧
    (∀ p, r.acknowledged < p → p ≤ r.head → r.floor ≤ p) ∧
    home.last + 1 = home.nextLsn + coordinates.offset := by
  obtain ⟨⟨ackHead, installedHead⟩, epoch, floor⟩ := (admits_iff r).1 ok
  refine ⟨ackHead, installedHead, epoch, fun p above _ => by omega, ?_⟩
  exact (coordinates.resume_iff.mp resumed).2.2.symm

open Writer.Sequencer in
/-- Exact recovery, resume and first batch for any positive count. The selected
    frontier, slot demand and recoverable positions suffice. No successful
    reservation, successful clock assignment or spare successor is assumed. -/
theorem batch_grant_iff {r : Recovery} {basis : StreamBasis} {through n : Nat}
    {previous : Option Int} {floor : Int} {grants : List Grant} :
    (r.admits = true ∧
      (basis.resume r.head through).bind (fun pair =>
        (grant pair.1 basis ⟨pair.2, previous⟩ .owner
          (List.replicate (n + 1) (.observed floor false))).toOption)
        = some grants) ↔
    ((r.acknowledged ≤ r.head ∧ ∀ last, r.installed = some last → last ≤ r.head) ∧
     r.prefixEpoch ≤ r.writerEpoch ∧ r.floor ≤ r.acknowledged + 1) ∧
    max through (r.head + basis.offset) + (n + 1) < wordLimit ∧
    grants = witnessed floor (max through (r.head + basis.offset) + 1) previous (n + 1) := by
  rw [admits_iff]
  apply and_congr_right
  intro _
  cases resumed : basis.resume r.head through with
  | none =>
    have bound := basis.resume_none_iff.mp resumed
    simp [show ¬ max through (r.head + basis.offset) + (n + 1) < wordLimit by unfold wordLimit; omega]
  | some pair =>
    obtain ⟨last, next⟩ := pair
    obtain ⟨stamp, _, aligned⟩ := basis.resume_iff.mp resumed
    change (grant last basis ⟨next, previous⟩ .owner
      (List.replicate (n + 1) (.observed floor false))).toOption = some grants ↔ _
    rw [witnessed_batch (basis.resume_exact resumed).2.2 (by omega), ← stamp]
    by_cases room : last + (n + 1) < wordLimit
    · simp [room, show last + 1 + (n + 1) ≤ wordLimit by omega, Except.toOption, eq_comm]
    · simp [room, show ¬last + 1 + (n + 1) ≤ wordLimit by omega, Except.toOption]

open Writer.Sequencer in
/-- Resume, reserve the witnessed grants and advance every append cursor.
    The admission and application decisions remain separate. -/
def Recovery.takeBatch (r : Recovery) (basis : StreamBasis) (through : Nat)
    (previous : Option Int) (floor : Int) (count : Nat) : Option (List Grant × Home) :=
  (basis.resume r.head through).bind (fun pair => do
    let gs ← (grant pair.1 basis ⟨pair.2, previous⟩ .owner
      (List.replicate count (.observed floor false))).toOption
    let home ← gs.foldlM (took basis) ⟨pair.1, pair.2⟩
    some (gs, home))

open Writer.Sequencer in
/-- Raw bounds for a recovered writer to grant a positive batch and
    advance both counters if every member appends. This does not assume
    that the application actually admits those decisions. -/
theorem batch_take_iff {r : Recovery} {basis : StreamBasis} {through n : Nat}
    {previous : Option Int} {floor : Int} {grants : List Grant} {taken : Home} :
    (r.admits = true ∧
      r.takeBatch basis through previous floor (n + 1) = some (grants, taken)) ↔
    let start := max through (r.head + basis.offset) + 1
    let last := start + n
    ((r.acknowledged ≤ r.head ∧ ∀ endAt, r.installed = some endAt → endAt ≤ r.head) ∧
     r.prefixEpoch ≤ r.writerEpoch ∧ r.floor ≤ r.acknowledged + 1) ∧
    last < wordLimit ∧ last + 1 - basis.offset < wordLimit ∧
    grants = witnessed floor start previous (n + 1) ∧
    taken = ⟨last, last + 1 - basis.offset⟩ := by
  dsimp only [Recovery.takeBatch]
  rw [admits_iff]
  apply and_congr_right
  intro _
  cases resumed : basis.resume r.head through with
  | none =>
    have bound := basis.resume_none_iff.mp resumed
    simp [show ¬ max through (r.head + basis.offset) + 1 + n < wordLimit by unfold wordLimit; omega]
  | some pair =>
    obtain ⟨last, next⟩ := pair
    obtain ⟨stamp, _, aligned⟩ := basis.resume_iff.mp resumed
    let gs := grant last basis ⟨next, previous⟩ .owner (List.replicate (n + 1) (.observed floor false))
    have step :
        (do
          let xs ← gs.toOption
          let home ← xs.foldlM (took basis) ⟨last, next⟩
          some (xs, home)) = some (grants, taken) ↔
        gs = .ok grants ∧ grants.foldlM (took basis) ⟨last, next⟩ = some taken := by
      cases gs with
      | error => simp [Except.toOption]
      | ok xs =>
        cases h : xs.foldlM (took basis) (Home.mk last next) <;>
          simp [Except.toOption, h] <;> grind
    change (do
      let xs ← gs.toOption
      let home ← xs.foldlM (took basis) ⟨last, next⟩
      some (xs, home)) = some (grants, taken) ↔ _
    rw [step]
    unfold gs
    rw [grant_and_take_iff]
    simp only [aligned, ← stamp, show last + 1 + (n + 1) ≤ wordLimit ↔ last + 1 + n < wordLimit by omega,
      show next + (n + 1) = last + 1 + n + 1 - basis.offset by omega]
    simp

open Writer.Sequencer Core.History.Time Core in
/-- The extra checks on a parallel wave imply both machine-word bounds of
    `batch_take_iff`. All successful single-decision grants and their signed
    transaction keys are recovered in order from the original observations. -/
theorem parallel_take_iff {r : Recovery} {basis : StreamBasis} {through n : Nat}
    {previous : Option Int} {floor : Int} {grants : List Grant} {taken : Home}
    {out : List (Nat × Int)} :
    ((r.admits = true ∧
      r.takeBatch basis through previous floor (n + 1) = some (grants, taken)) ∧
      grants.mapM Grant.transactionKey = some out) ↔
    let first := max through (r.head + basis.offset) + 1
    let t := stepPast previous floor
    ((r.acknowledged ≤ r.head ∧ ∀ endAt, r.installed = some endAt → endAt ≤ r.head) ∧
     r.prefixEpoch ≤ r.writerEpoch ∧ r.floor ≤ r.acknowledged + 1) ∧
    first + n < 2 ^ 63 ∧ tMin ≤ t ∧ t + n < tMax ∧
    grants = witnessed floor first previous (n + 1) ∧
    out = parallelKeys first t (n + 1) ∧ taken = ⟨first + n, first + n + 1 - basis.offset⟩ := by
  dsimp only
  rw [batch_take_iff]
  constructor
  · rintro ⟨⟨admit, _, _, rfl, rfl⟩, converted⟩
    rw [witnessed_keys_iff] at converted
    simp only [Nat.succ_ne_zero, false_or] at converted
    exact ⟨admit, by omega, converted.1.2.1, by grind, rfl, converted.2, rfl⟩
  · rintro ⟨admit, id, low, high, rfl, rfl, rfl⟩
    refine ⟨⟨admit, ?_, ?_, rfl, rfl⟩, witnessed_keys_iff.mpr ⟨Or.inr ⟨by omega, low, by grind⟩, rfl⟩⟩ <;>
      unfold wordLimit <;> omega

open Core.History.Time Core in
/-- Largest parallel reservation from this recovered cursor. Admission,
    the signed id and the open clock bound are independent checks. -/
def Recovery.parallelCapacity (r : Recovery) (basis : StreamBasis)
    (through : Nat) (previous : Option Int) (floor : Int) : Nat :=
  let first := max through (r.head + basis.offset) + 1
  let t := stepPast previous floor
  if r.admits ∧ tMin ≤ t then min (2 ^ 63 - first) (tMax - t).toNat else 0

open Writer.Sequencer Core.History.Time Core in
theorem parallel_capacity_iff {r : Recovery} {basis : StreamBasis} {through n : Nat}
    {previous : Option Int} {floor : Int} :
    (∃ grants taken out, ((r.admits = true ∧
      r.takeBatch basis through previous floor (n + 1) = some (grants, taken)) ∧
      grants.mapM Grant.transactionKey = some out)) ↔
    n + 1 ≤ r.parallelCapacity basis through previous floor := by
  simp only [parallel_take_iff, Recovery.parallelCapacity]
  rw [← admits_iff]
  split <;> simp <;> grind

open Writer.Sequencer Core.History.Time in
/-- Characterize the first ordinary grant after checking recovery and
    resuming. The assigned time may itself be a refusal. -/
theorem first_grant_iff {r : Recovery} {basis : StreamBasis} {through : Nat}
    {previous : Option Int} {floor : Int} {grants : List Grant} :
    (r.admits = true ∧
      (basis.resume r.head through).bind (fun pair =>
        (grant pair.1 basis ⟨pair.2, previous⟩ .owner [.observed floor false]).toOption)
        = some grants) ↔
    ((r.acknowledged ≤ r.head ∧ ∀ last, r.installed = some last → last ≤ r.head) ∧
     r.prefixEpoch ≤ r.writerEpoch ∧ r.floor ≤ r.acknowledged + 1) ∧
    max through (r.head + basis.offset) < 18446744073709551615 ∧
    grants = [⟨max through (r.head + basis.offset) + 1, none, assign none previous (.observed floor)⟩] := by
  simpa only [List.replicate_succ, List.replicate_zero, witnessed, wordLimit,
    show ∀ v : Nat, v + 1 < 2 ^ 64 ↔ v < 18446744073709551615 from fun _ => by omega]
    using (batch_grant_iff (r := r) (basis := basis) (through := through) (n := 0)
      (previous := previous) (floor := floor) (grants := grants))

/-! ## Correspondence -/

/-- What this module gives 01 (`ControlReplay.resume`'s `floor ≤ cut ≤ head`), 35 (a nonempty tail after trim)
and 48: the poll's acknowledgement is the exact stored frame, a failed poll ends authority, and the native recovery
guard refuses gaps and wrong origins that the head bound alone admits. -/
structure Result : Prop where
  acknowledges : ∀ {s : Stand} {c : Claim} {authorized : Bool} {r : Reply} {last : Nat},
    (poll s c authorized r).1 = some last →
      r = .stored ⟨c.segment, c.first, c.last⟩ ∧ authorized = true ∧ last = c.last
  latches : ∀ {s : Stand} {c : Claim} {authorized : Bool} {r : Reply},
    (poll s c authorized r).1 = none → r ≠ .definite → (poll s c authorized r).2.current = false
  blocked : ∀ {s : Stand}, s.current = false → ∀ writer withdrawn first len,
    send s writer withdrawn first len = none
  admitted : ∀ r : Recovery, r.admits = true ↔
      (r.acknowledged ≤ r.head ∧ ∀ last, r.installed = some last → last ≤ r.head) ∧
      r.prefixEpoch ≤ r.writerEpoch ∧ r.floor ≤ r.acknowledged + 1
  separated : gap.headAdmits = true ∧ gap.admits = false ∧
    wrongOrigin.headAdmits = true ∧ wrongOrigin.admits = false ∧ contiguous.admits = true

theorem correspondence : Result where
  acknowledges := poll_acknowledges
  latches := unverified_latches
  blocked := latched_sends_nothing
  admitted := admits_iff
  separated := ⟨head_only_admits_gap.1, head_only_admits_gap.2, head_only_admits_wrong_origin.1,
    head_only_admits_wrong_origin.2, contiguous_admits⟩

end RTDB.System.Multi.SeatRecovery
