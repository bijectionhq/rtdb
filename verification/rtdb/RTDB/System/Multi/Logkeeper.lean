import RTDB.Core.Resolve
import RTDB.Log.Logkeeper
import RTDB.Log.FrameAddress
import RTDB.Log.FrameCommitment
import RTDB.Reclaim.Kernel
import RTDB.System.Assumptions
import RTDB.Writer.Session
import RTDB.Writer.Suspension
import Logkeeper.HotPublication

set_option autoImplicit false

namespace RTDB.System.Multi

open _root_.Logkeeper.Ideal

def logkeeperChainStep (crypto : CryptoPrimitives) {Record : Type}
    (encode : crypto.Digest × Record → crypto.TaggedInput) (previous : crypto.Digest) (record : Record) :
    crypto.Digest := crypto.hash (encode (previous, record))

/-- The shared hash premise determines both fields of an injectively encoded Logkeeper chain step. -/
theorem logkeeper_chain_injective {params : Params} {env : Environment}
    (shared : Assumptions params env) {Record : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) :
    ChainInjective (logkeeperChainStep env.crypto encode) := by
  intro previous next record other same
  exact Prod.mk.inj (encoding (shared.aCrypto.hashInjective same))

/-- Instantiate the log port with shared keeper identities and hashing, given reachability and ordered reads for the same state. -/
def logkeeperPort {params : Params} {env : Environment} [DecidableEq env.Keeper]
    (shared : Assumptions params env) {Writer Record Key : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record Key}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    {last : Nat} (observations : Log.Logkeeper.Reads state last) : Log.Port Record :=
  Log.Logkeeper.port (logkeeper_chain_injective shared encoding) execution observations

/-- Numbering a verified page from its first physical slot recovers the exact authenticated history on that interval. -/
theorem logkeeper_replay_page_matches_history {params : Params} {env : Environment} [DecidableEq env.Keeper]
    (shared : Assumptions params env) {Writer Record Key : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record Key}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    (response : Log.Logkeeper.VerifiedPage (logkeeperChainStep env.crypto encode) initial state)
    (position : Nat) (record : Record) :
    (record, position) ∈ response.records.zipIdx (response.after + 1) ↔
      response.after < position ∧ position ≤ response.after + response.records.length ∧
        history state position = record := by
  have exactAt (index : Nat) (inside : index < response.records.length) :=
    (Log.Logkeeper.page_record_committed (logkeeper_chain_injective shared encoding) execution response index inside).1
  constructor
  · intro member
    obtain ⟨index, inZip, entry⟩ := List.getElem_of_mem member
    have inPage : index < response.records.length := by simpa using inZip
    rw [List.getElem_zipIdx] at entry
    obtain ⟨sameRecord, samePosition⟩ := Prod.mk.inj entry
    have actualPosition : position = response.after + index + 1 := by omega
    refine ⟨by omega, by omega, ?_⟩
    rw [actualPosition]
    exact (exactAt index inPage).trans sameRecord
  · rintro ⟨afterStart, throughEnd, sameHistory⟩
    let index := position - response.after - 1
    have inPage : index < response.records.length := by
      dsimp [index]
      omega
    have actualPosition : response.after + index + 1 = position := by
      dsimp [index]
      omega
    have bytes := exactAt index inPage
    rw [actualPosition] at bytes
    refine List.mem_iff_getElem.mpr ⟨index, by simpa using inPage, ?_⟩
    rw [List.getElem_zipIdx]
    exact Prod.ext (bytes.symm.trans sameHistory) (by omega)

theorem capped_fork_page_numbers_child_records_at_the_keeper_positions :
    let cap := 10
    let records := ([7, 9] : List Nat).zipIdx (cap + 1)
    (7, 11) ∈ records ∧ (9, 12) ∈ records ∧ (7, 21) ∉ records := by
  decide

namespace ObservedSeat

open _root_.Logkeeper.HotPublication
open RTDB.Writer.Suspension

/-- The same successful readback and seat projection before and after a loss
of ordinary authority. The request names the epoch returned by the seat.
The separate suspension-register path starts vacant and clears at the fence
it verified, with no later traffic. The parked fence and observed version at
clear are external inputs, never inferred from the opening read.
This concerns bound writer calls, not the erasure exception or service readiness. -/
theorem grant_cut {K W D R X : Type} [DecidableEq K] {H : D → R → D} {d0 : D}
    {t : Sys K W R X} {S T E epoch : Nat} {writer : W}
    (opened : Opened H d0 t S T E epoch writer)
    (suspendKey resumeKey fence observedVersion : Nat) (visible : epoch ≤ observedVersion) :
    ∃ (prior : _root_.Logkeeper.HeadAnnex.Observation Nat)
      (sent : _root_.Logkeeper.HeadAnnex.Record Nat)
      (core : _root_.Logkeeper.WriterLifecycle.Core (Nat × W)),
      _root_.Logkeeper.HeadAnnex.comparePut prior
        (_root_.Logkeeper.HeadAnnex.sealCandidate prior T (prior.record.nonce + 1) true) = some sent ∧
      _root_.Logkeeper.WriterLifecycle.start (some (T, writer)) (judge sent sent) = some core ∧
      lease sent.version core sent = some ((T, writer), epoch) ∧
      let request : RTDB.Writer.Suspension.Request := ⟨epoch, suspendKey⟩
      let receipt : RTDB.Writer.Suspension.Receipt := ⟨request, fence⟩
      let resume : Resume := ⟨receipt, resumeKey, fence⟩
      let narrowing := Record.suspending request 0
      let parked := Record.suspended receipt fence none 0
      let cleared := Record.resuming resume observedVersion
      routeScope .writerAuthority .vacant (some epoch) = .allowed ∧
      RTDB.Writer.Suspension.Step .vacant narrowing ∧
      routeScope .writerAuthority narrowing (some epoch) = .suspended ∧
      RTDB.Writer.Suspension.Step narrowing parked ∧
      routeScope .headsEvidence parked (some epoch) = .allowed ∧
      RTDB.Writer.Suspension.Step parked cleared ∧
      routeScope .writerAuthority cleared (some epoch) = .gone := by
  obtain ⟨prior, sent, core, _, next, put, started, seated⟩ := opened.seated
  have positive : 0 < epoch := by omega
  refine ⟨prior, sent, core, put, started, seated, ?_⟩
  dsimp only
  let request : RTDB.Writer.Suspension.Request := ⟨epoch, suspendKey⟩
  let receipt : RTDB.Writer.Suspension.Receipt := ⟨request, fence⟩
  let resume : Resume := ⟨receipt, resumeKey, fence⟩
  refine ⟨?_, .beginFirst request positive, ?_, .decide receipt 0, rfl,
    .clear resume 0 observedVersion (Nat.zero_le _) visible, a_writer_seen_at_clear_is_gone _ _ _ visible⟩
  · simp [routeScope, scopeDecision, Record.retiredThrough, Record.blocksCommits, Nat.ne_of_gt positive]
  · simp [routeScope, scopeDecision, Record.retiredThrough, Record.blocksCommits, Nat.ne_of_gt positive]

end ObservedSeat

/-- Losing a seat invalidates its old callbacks even if the same node later
wins it back. The new opener can itself have rolled before this observation. -/
theorem reopening_fences_acknowledged_writer {W D R X : Type}
    {H : D → R → D} {d0 : D} (injective : ChainInjective H)
    {before later : Sys Nat W R X} (reached : Reachable H d0 before)
    (run : Steps H d0 before later) (current : _root_.Logkeeper.Ideal.Export.WriterFaithfulTenure later)
    {op : _root_.Logkeeper.Composition.AppendOp D}
    {syncTime : _root_.Logkeeper.Composition.AppendOp D → Nat → Option Nat}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : _root_.Logkeeper.Composition.OperationAckBinding H d0 before
      (Log.Logkeeper.tenureAtPrefix injective reached run current) op syncTime stepTime fact)
    {segment first : Nat} (fresh : before.installed first = none)
    (opened : current.opener (current.epochOf segment) = some first) :
    ack.tenure < current.epochOf segment ∧
    (∀ cover applied, Writer.Session.mayServe (some (current.epochOf segment))
      ack.tenure cover applied = false) ∧
    (∀ basis applied, Writer.Session.mayAppend (some (current.epochOf segment))
      ack.tenure basis applied = false) ∧
    (∀ (session : Writer.Session.State) cover through sameIdentity,
      session.phase = .writable (current.epochOf segment) cover →
      Writer.Session.step session (.readBack ack.tenure through sameIdentity) = (session, [])) := by
  have epoch := (current.opener_installed _ _ opened).2
  have starts : current.opener (current.epochOf first) = some first := by
    rw [epoch]
    exact opened
  have older := (Log.Logkeeper.acknowledged_epoch_before_reopening injective reached run
    current ack fresh starts).2
  rw [epoch] at older
  have different := Nat.ne_of_gt older
  refine ⟨older, ?_, ?_, ?_⟩
  · intro cover applied
    simp [Writer.Session.mayServe, different]
  · intro basis applied
    simp [Writer.Session.mayAppend, different]
  · intro session cover through sameIdentity writable
    simp [Writer.Session.step, writable, different]

/-- The same applied position and matching content can acknowledge over
an in-place roll, but an identical callback after reopening is stale. -/
theorem readback_distinguishes_roll_from_return :
    let rolled : Writer.Session.State := ⟨.writable 7 11, 7, 11⟩
    let reopened : Writer.Session.State := ⟨.writable 9 11, 9, 11⟩
    let reply := Writer.Session.Event.readBack 7 11 true
    Writer.Session.step rolled reply = (rolled, [.ack 11]) ∧
      Writer.Session.step reopened reply = (reopened, []) ∧
      Writer.Session.mayAppend (some 7) 7 11 11 = true ∧
      Writer.Session.mayAppend (some 9) 7 11 11 = false := by
  decide

open RTDB.Core.Resolve.Receipt (State Ticket record answer first_execution_records_receipt retry_one_effect
  retry_conflict_preserves_receipt)

/-- Receipt transition for one decoded journal entry. Request body and
stored frame digest are different identities. An exact reply returns the
latter. Only a live, intact, first occurrence has this transition. -/
theorem replay_exact_retry (prior : State Core.Digest) (ticket : Ticket)
    (body digest : Core.Digest) (position : Nat) (accepted retry : Core.Time)
    (writes : List (Core.TableRef × Core.Iid))
    (fresh : prior ticket.key = none) (ordered : accepted ≤ retry)
    (live : retry < ticket.expiresAt) :
    let replayed := record prior ticket accepted body position digest writes
    answer replayed ticket retry body = .original position digest ∧
    (∀ p next affected, record replayed ticket retry body p next affected = replayed) ∧
    (∀ other, other ≠ body → answer replayed ticket retry other = .conflict) := by
  let replayed := record prior ticket accepted body position digest writes
  have saved := first_execution_records_receipt prior ticket accepted body position digest writes
    fresh (Int.lt_of_le_of_lt ordered live)
  have once := retry_one_effect replayed ticket retry body saved live
  exact ⟨once.1, once.2, fun other ne =>
    (retry_conflict_preserves_receipt replayed ticket retry other saved live ne).1⟩

section Journal
open _root_.Logkeeper.Composition
open Core.Resolve
variable {W M C B D X V A : Type}
  {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}
  {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
  {sealPayload : Nat → M → B} {authentic : W → Nat → BatchSeal D → Prop}
  {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
  {batch : BatchSeal D} {sr : SealRec Nat} {g : Genesis Nat W}

/-- Only supported alignments can index a journal. The basis comes from
    the selected physical cut and its database frontier, never a reservation. -/
structure StreamBasis where
  offset : Nat
  bounded : offset ≤ 9223372036854775807
  deriving DecidableEq

namespace StreamBasis

def alignedAt (through frontier : Nat) : Option StreamBasis :=
  if h : through ≤ frontier ∧ frontier ≤ 18446744073709551615 ∧
      frontier - through ≤ 9223372036854775807 then
    some ⟨frontier - through, h.2.2⟩
  else none

def coordinates (basis : StreamBasis) : FrameCoordinates := Log.FrameAddress.aligned basis.offset

theorem coordinates_injective : Function.Injective coordinates := by
  intro left right eq
  have offsets := congrArg FrameCoordinates.offset eq
  cases left
  cases right
  simp [coordinates, Log.FrameAddress.aligned] at offsets
  cases offsets
  rfl

def version (basis : StreamBasis) (p : Nat) : Option Nat :=
  if p + basis.offset ≤ 18446744073709551615 then some (p + basis.offset) else none

/-- The fast natural-number addition is the signed address map restricted to
    the supported Home basis, including at the physical and version limits. -/
theorem coordinate_version (basis : StreamBasis) (p : Nat) :
    Log.FrameAddress.version basis.coordinates p = basis.version p := by
  apply Option.ext
  intro v
  rw [Log.FrameAddress.version_iff]
  have bound := basis.bounded
  simp only [coordinates, Log.FrameAddress.aligned, Log.FrameAddress.fits, UInt64.size, version]
  split <;> simp <;> omega

theorem aligned_iff (basis : StreamBasis) (p v : Nat) :
    alignedAt p v = some basis ↔ basis.version p = some v := by
  cases basis with
  | mk d bounded =>
    change alignedAt p v = some ⟨d, bounded⟩ ↔
      (if p + d ≤ 18446744073709551615 then some (p + d) else none) = some v
    unfold alignedAt
    split <;> split <;> simp <;> omega

/-- The upload captures the physical tip before the asynchronous write.
    A census projection version is never an input to tail coverage. -/
def position (basis : StreamBasis) (v : Nat) : Option Nat :=
  Log.FrameAddress.position basis.coordinates v

theorem position_iff (basis : StreamBasis) (p v : Nat) :
    basis.position v = some p ↔ basis.version p = some v := by
  rw [position, ← Log.FrameAddress.inverse, coordinate_version]

def pendingTail (p : Nat) (published : Option Nat) : Bool :=
  match published with
  | none => true
  | some through => decide (through < p)

theorem tail_coverage {basis : StreamBasis} {p v through frontier : Nat}
    (claimed : basis.position v = some p) (published : basis.version through = some frontier) :
    pendingTail p (some through) = decide (frontier < v) := by
  have mapped := (basis.position_iff p v).mp claimed
  unfold version at mapped published
  split at mapped
  · split at published
    · have value := Option.some.inj mapped
      have root := Option.some.inj published
      unfold pendingTail
      by_cases h : through < p
      · simp [h, show frontier < v by omega]
      · simp [h, show ¬ frontier < v by omega]
    · contradiction
  · contradiction

open RTDB.Reclaim.Kernel in
/-- With complete coverage and no unsettled retirement, the losing
    upload can go at the physical cut. A reachable winner stays. -/
theorem offset_upload_collection :
    let basis : StreamBasis := ⟨40, by decide⟩
    let remove := fun (p : Nat) (root : Option Nat) (reader : Option Db) (other : Bool) =>
      decideRemoval (Missing := Unit) .known false (.ok reader) (pendingTail p root) other
    basis.position 45 = some 5 ∧ basis.position 39 = none ∧
    remove 5 none none false = .ok (.keep .liveClaim) ∧
    remove 5 (some 4) none false = .ok (.keep .liveClaim) ∧
    remove 5 (some 5) none false = .ok .delete ∧
    remove 5 (some 6) none false = .ok .delete ∧
    remove 45 (some 6) none false = .ok (.keep .liveClaim) ∧
    remove 5 (some 6) (some 9) false = .ok (.keep (.reachableBy 9)) ∧
    remove 5 (some 6) none true = .ok (.keep .liveClaim) := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Writer recovery. A reservation changes the next grant, never the history cut. -/
def resume (basis : StreamBasis) (head through : Nat) : Option (Nat × Nat) := do
  let current ← basis.version head
  let decided := max through current
  let next := max (head + 1) (decided - basis.offset + 1)
  if decided < 18446744073709551615 then some (decided, next) else none

theorem resume_exact (basis : StreamBasis) {head through decided next : Nat}
    (ok : basis.resume head through = some (decided, next)) :
    head < next ∧ decided = max through (head + basis.offset) ∧
    basis.version next = some (decided + 1) := by
  unfold resume version at ok
  split at ok
  · change (if max through (head + basis.offset) < 18446744073709551615 then
        some (max through (head + basis.offset),
          max (head + 1) (max through (head + basis.offset) - basis.offset + 1))
        else none) = some (decided, next) at ok
    split at ok
    · obtain ⟨rfl, rfl⟩ := Prod.mk.inj (Option.some.inj ok)
      unfold version
      rw [ite_eq_left (by omega)]
      exact ⟨by omega, rfl, congrArg some (by omega)⟩
    · contradiction
  · contradiction

end StreamBasis

/-- A physical slot and its logical decision are checked separately. -/
def appliedTx (basis : StreamBasis) (decode : Nat → B → Option (Core.Framed V × Retained.Tx A))
    (p : Nat) (bytes : B) : Option (Core.Framed V × Retained.Tx A) :=
  (decode p bytes).bind fun pair =>
    if pair.1.pos = p ∧ basis.version p = some pair.2.pos then some pair else none

/-- The caller's recollection, if retained, is checked by the signed
    packet. Both sides can fail to open. No original quorum is used. -/
theorem repaired_slot (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    {pos : Nat} (lo : expected.atPos ≤ pos) (hi : pos ≤ expected.lastPos)
    (basis : StreamBasis) (decode : Nat → B → Option (Core.Framed V × Retained.Tx A)) :
    ∃ h : pos - expected.atPos < inputs.length,
      appliedTx basis decode pos (history (states j) pos) =
        appliedTx basis decode pos (sealPayload pos (inputs[pos - expected.atPos]'h).message) := by
  obtain ⟨_, h, bytes, _⟩ := (line.interval le).authenticated_position inj
    (line.prefixAt i).rooted.syncTrace.reachable collisionFree packet lo hi
  exact ⟨h, congrArg (appliedTx basis decode pos) bytes⟩

/-- Observed and repaired traffic enter the identical decoder. -/
theorem observed_slot (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync stepTime expected inputs batch links acks fact)
    (kept : (states j).lost expected.segment = none)
    {pos : Nat} (lo : expected.atPos ≤ pos) (hi : pos ≤ expected.lastPos)
    (basis : StreamBasis) (decode : Nat → B → Option (Core.Framed V × Retained.Tx A)) :
    ∃ h : pos - expected.atPos < inputs.length,
      appliedTx basis decode pos (history (states j) pos) =
        appliedTx basis decode pos (sealPayload pos (inputs[pos - expected.atPos]'h).message) := by
  obtain ⟨_, _, h, bytes⟩ := line.observedPosition inj le collisionFree ev kept lo hi
  exact ⟨h, congrArg (appliedTx basis decode pos) bytes⟩

/-- Replaying one original decoded transaction through the actual owner
    step. Supplying a slot without opening it cannot return a receipt. -/
theorem applied_retry (basis : StreamBasis) (decode : Nat → B → Option (Core.Framed V × Retained.Tx A))
    (p : Nat) (bytes : B) (frame : Core.Framed V) (tx : Retained.Tx A)
    (opened : appliedTx basis decode p bytes = some (frame, tx))
    (prior : Retained.State A) (duration : Nat)
    (fresh : Retained.admissible prior tx.request.slot)
    (live : Retained.lapsed prior.floor tx.request.slot tx.time duration = false) :
    frame.pos = p ∧ basis.version p = some tx.pos ∧
      Retained.observe (Retained.step prior (.tx tx)) (.retry tx.request)
      duration true true = .original tx.pos tx.decision := by
  unfold appliedTx at opened
  cases h : decode p bytes with
  | none => simp [h] at opened
  | some pair =>
    rw [h] at opened
    change (if pair.1.pos = p ∧ basis.version p = some pair.2.pos then some pair else none) = some (frame, tx) at opened
    split at opened
    · rename_i valid
      have eq := Option.some.inj opened
      subst pair
      exact ⟨valid.1, valid.2, Retained.«exact» prior tx duration fresh live⟩
    · contradiction

/-- Check each original at its own ordered predecessor, before step could
    silently ignore a duplicate. This is separate from route authorization. -/
def orderedOk (s : Retained.State A) : Retained.Event A → Prop
  | .tx tx => Retained.admissible s tx.request.slot
  | .erase _ | .restore .. | .floor _ => True

instance (s : Retained.State A) : ∀ e, Decidable (orderedOk s e)
  | .tx tx => inferInstanceAs (Decidable (Retained.admissible s tx.request.slot))
  | .erase _ | .restore .. | .floor _ => instDecidableTrue

/-- The guarded run of `orderedOk` (`Logkeeper.Fold.guarded`). -/
def orderedEvents (s : Retained.State A) (es : List (Retained.Event A)) : Prop :=
  Logkeeper.Fold.guarded orderedOk Retained.step s es

private theorem ordered_cons (s : Retained.State A) (e : Retained.Event A) (es : List (Retained.Event A)) :
    orderedEvents s (e :: es) ↔ orderedOk s e ∧ orderedEvents (Retained.step s e) es := Iff.rfl

/-- `Logkeeper.Fold.guarded_append`; Bijection cites it by this name. -/
theorem ordered_append (s : Retained.State A) (xs ys : List (Retained.Event A)) :
    orderedEvents s (xs ++ ys) ↔ orderedEvents s xs ∧ orderedEvents (xs.foldl Retained.step s) ys :=
  Logkeeper.Fold.guarded_append orderedOk Retained.step s xs ys

theorem ordered_distinct (s : Retained.State A) (x y : Retained.Tx A)
    (middle tail : List (Retained.Event A))
    (legal : orderedEvents s (.tx x :: (middle ++ .tx y :: tail))) :
    y.request.slot ≠ x.request.slot := by
  intro same
  rw [orderedEvents] at legal
  have fresh : Retained.admissible s x.request.slot := legal.1
  have later := ((ordered_append _ _ _).mp legal.2).2
  rw [orderedEvents] at later
  have free : Retained.admissible (middle.foldl Retained.step (Retained.step s (.tx x)))
      y.request.slot := later.1
  rw [same] at free
  exact Retained.not_fresh_again s x middle fresh free

/-- Admission belongs to the original owner. Neither decoding the page
    nor folding its receipt slots is a proof of ordered admission. -/
theorem serialized_ordered {orders : Retained.Orders A} {s : Retained.State A}
    {es : List (Retained.Event A)} (run : Retained.Serialized orders s es) :
    orderedEvents s es := by
  induction es generalizing s with
  | nil => trivial
  | cons e es ih =>
    rw [ordered_cons]
    constructor
    · cases e with
      | tx tx =>
        obtain ⟨_, _, _, fresh⟩ := Retained.original_turn run
        exact fresh.1
      | _ => trivial
    · exact @ih _ (And.right run)

private theorem grant_after_last {s : Retained.State A} {t : Retained.Turn A}
    {x y : Retained.Tx A} (last : s.lastTx = some (x.pos, x.time))
    (made : Retained.judge s t = .append y) : x.pos < y.pos := by
  have ready := (Retained.judge_append _ _ _ made).1
  obtain ⟨r, reads, _, _, _, after⟩ := Retained.ordered_read _ _ _ made
  simp only [Retained.Turn.ready, reads, last, Bool.and_eq_true, decide_eq_true_eq, and_assoc] at ready
  obtain ⟨_, _, _, _, _, _, previous, _⟩ := ready
  exact Nat.lt_of_le_of_lt previous after

private theorem serialized_after_last {orders : Retained.Orders A} {s : Retained.State A}
    {x y : Retained.Tx A} {middle tail : List (Retained.Event A)}
    (last : s.lastTx = some (x.pos, x.time))
    (run : Retained.Serialized orders s (middle ++ .tx y :: tail)) : x.pos < y.pos := by
  induction middle generalizing x s with
  | nil =>
    rw [List.nil_append] at run
    obtain ⟨_, _, made, _⟩ := Retained.original_turn run
    exact grant_after_last (x := x) last made
  | cons event rest ih =>
    rw [List.cons_append] at run
    cases event with
    | tx z =>
      obtain ⟨_, _, made, fresh⟩ := Retained.original_turn run
      have advanced : (Retained.step s (.tx z)).lastTx = some (z.pos, z.time) := by
        simp [Retained.step, fresh.1]
      exact Nat.lt_trans (grant_after_last (x := x) last made) (ih (x := z) (s := Retained.step s (.tx z)) advanced (And.right run))
    | erase u => exact ih (x := x) (s := Retained.step s (.erase u)) last (And.right run)
    | restore cap bound => exact ih (x := x) (s := Retained.step s (.restore cap bound)) last (And.right run)
    | floor atTime => exact ih (x := x) (s := Retained.step s (.floor atTime)) last (And.right run)

/-- The actual ordered reads force strict progress even for sparse version grants,
    unrelated keys, or a delayed contender after redaction and floor movement. -/
theorem serialized_increasing_versions {orders : Retained.Orders A} {s : Retained.State A}
    {x y : Retained.Tx A} {middle tail : List (Retained.Event A)}
    (run : Retained.Serialized orders s (.tx x :: (middle ++ .tx y :: tail))) :
    x.pos < y.pos := by
  obtain ⟨_, _, _, fresh⟩ := Retained.original_turn run
  have installed : (Retained.step s (.tx x)).lastTx = some (x.pos, x.time) := by
    simp [Retained.step, fresh.1]
  exact serialized_after_last (s := Retained.step s (.tx x)) (x := x) (y := y) (middle := middle) (tail := tail) installed (And.right run)

theorem serialized_distinct_versions {orders : Retained.Orders A} {s : Retained.State A}
    {x y : Retained.Tx A} {middle tail : List (Retained.Event A)}
    (run : Retained.Serialized orders s (.tx x :: (middle ++ .tx y :: tail))) :
    y.pos ≠ x.pos :=
  Nat.ne_of_gt (serialized_increasing_versions run)

private theorem occupied_no_decisions {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (k : Retained.Slot) (used : (s.rows k).isSome = true) :
    Retained.decisionsAt k es = [] := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih =>
    rw [ordered_cons] at run
    have later := @ih _ run.2 (Retained.occupied_step _ _ _ used)
    cases e with
    | tx tx =>
      have free : Retained.admissible s tx.request.slot := run.1
      have ne : tx.request.slot ≠ k := by
        intro same
        rw [same] at free
        have vacant := free.2
        cases row : s.rows k <;> simp [row] at used vacant
      unfold Retained.decisionsAt at later ⊢
      simp [ne, later]
    | _ => exact later

theorem ordered_decisions {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (k : Retained.Slot) :
    (Retained.decisionsAt k es).length ≤ 1 := by
  induction es generalizing s with
  | nil => exact Nat.zero_le _
  | cons e es ih =>
    rw [ordered_cons] at run
    have later := @ih _ run.2
    cases e with
    | tx tx =>
      by_cases same : tx.request.slot = k
      · have fresh : Retained.admissible s tx.request.slot := run.1
        subst k
        have noneLater := occupied_no_decisions run.2 tx.request.slot (by simp [Retained.step, fresh])
        unfold Retained.decisionsAt at noneLater ⊢
        simp [noneLater]
      · unfold Retained.decisionsAt at later ⊢
        simpa [List.filterMap_cons, same] using later
    | _ => exact later

theorem ordered_application {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (k : Retained.Slot) :
    (Retained.applications k es).length ≤ 1 :=
  Nat.le_trans (List.length_filter_le _ _) (ordered_decisions run k)

/-- Even an empty arm or a recorded refusal has exactly one producer. -/
theorem ordered_decision {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) {tx : Retained.Tx A} (member : Retained.Event.tx tx ∈ es) :
    Retained.decisionsAt tx.request.slot es = [tx] := by
  have bound := ordered_decisions run tx.request.slot
  have found : tx ∈ Retained.decisionsAt tx.request.slot es := by
    unfold Retained.decisionsAt
    exact List.mem_filterMap.mpr ⟨_, member, by simp⟩
  cases ds : Retained.decisionsAt tx.request.slot es with
  | nil => simp [ds] at found
  | cons first rest =>
    cases rest with
    | nil =>
      simp [ds] at found
      subst first
      rfl
    | cons next more =>
      rw [ds, List.length_cons, List.length_cons] at bound
      omega

/-- Project the actual application trace, including every occurrence,
    at a member of this very history. The result is the complete ordered
    mutation list for that arm, or empty for a recorded refusal. -/
theorem ordered_mutations {E : Type} {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (writes : A → List E)
    {tx : Retained.Tx A} (member : Retained.Event.tx tx ∈ es) :
    (Retained.replayMutations writes es).filter
      (fun pair => decide (pair.1.request.slot = tx.request.slot)) =
        Retained.mutations writes tx := by
  rw [Retained.mutations_at]
  rw [ordered_decision run member]
  simp

/-- The selected application is precisely the output of the turn at its
    mapped grant. This uses no second read of the original dependencies. -/
theorem serialized_mutations {E : Type} {orders : Retained.Orders A}
    {s : Retained.State A} {xs ys : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : Retained.Serialized orders s (xs ++ .tx tx :: ys)) (writes : A → List E) :
    ∃ t, orders tx.pos = some t ∧
      Retained.judge (xs.foldl Retained.step s) t = .append tx ∧
      Retained.freshAt (xs.foldl Retained.step s) tx.request.slot tx.admittedAt t.window ∧
      (Retained.replayMutations writes (xs ++ .tx tx :: ys)).filter
        (fun pair => decide (pair.1.request.slot = tx.request.slot)) =
          Retained.mutations writes tx := by
  obtain ⟨t, original, issued, fresh⟩ :=
    Retained.original_turn (((Retained.serialized_append _ _ _ _).mp run).2)
  exact ⟨t, original, issued, fresh, ordered_mutations (serialized_ordered run) writes
    (List.mem_append.mpr (.inr (List.mem_cons.mpr (.inl rfl))))⟩

theorem keyed_decision {orders : Retained.Orders A} {s : Retained.State A}
    {xs ys : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : Retained.Serialized orders s (xs ++ .tx tx :: ys)) :
    Retained.decisionsAt tx.request.slot (xs ++ .tx tx :: ys) = [tx] :=
  ordered_decision (serialized_ordered run) (List.mem_append.mpr (.inr (List.mem_cons.mpr (.inl rfl))))

/-- Only cuts covering this transaction remove its body. -/
def coversReceipt (tx : Retained.Tx A) : Retained.Event A → Bool
  | .erase u => tx.units.contains u
  | .restore cap last => decide (cap < tx.pos ∧ tx.pos ≤ last)
  | .tx _ | .floor _ => false

private theorem receipt_suffix (tx : Retained.Tx A) (ys : List (Retained.Event A))
    (s : Retained.State A) (hidden : Bool)
    (held : s.rows tx.request.slot = some ⟨tx.pos, tx.time, if hidden then none else some tx⟩) :
    (ys.foldl Retained.step s).rows tx.request.slot =
      some ⟨tx.pos, tx.time, if hidden || ys.any (coversReceipt tx) then none else some tx⟩ := by
  induction ys generalizing s hidden with
  | nil => simpa using held
  | cons e ys ih =>
    rw [List.foldl_cons, List.any_cons, ← Bool.or_assoc]
    apply ih
    cases e with
    | tx other =>
      by_cases same : tx.request.slot = other.request.slot
      · have used : ¬ Retained.admissible s other.request.slot := by
          simp [Retained.admissible, ← same, held]
        simp [Retained.step, used, coversReceipt, held]
      · simp [Retained.different_slot s other _ same, coversReceipt, held]
    | floor _ => simpa [Retained.step, coversReceipt] using held
    | erase u =>
      cases hidden <;> cases tx.units.contains u <;>
        simp [Retained.step, Retained.redact, held, coversReceipt, Option.filter]
    | restore cap last =>
      cases hidden with
      | true => simp [Retained.step, Retained.redact, held, coversReceipt, Option.filter]
      | false =>
        by_cases h : cap < tx.pos ∧ tx.pos ≤ last <;>
          simp [Retained.step, Retained.redact, held, coversReceipt, h, Option.filter]

theorem keyed_row {orders : Retained.Orders A} {s : Retained.State A}
    {xs ys : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : Retained.Serialized orders s (xs ++ .tx tx :: ys)) :
    ((xs ++ .tx tx :: ys).foldl Retained.step s).rows tx.request.slot =
      some ⟨tx.pos, tx.time, if ys.any (coversReceipt tx) then none else some tx⟩ := by
  obtain ⟨_, _, _, fresh⟩ :=
    Retained.original_turn (((Retained.serialized_append _ _ _ _).mp run).2)
  rw [List.foldl_append, List.foldl_cons]
  simpa only [Bool.false_or] using
    (receipt_suffix tx ys (Retained.step (xs.foldl Retained.step s) (.tx tx)) false
      (by simp [Retained.step, fresh.1]))

/-- Absence excludes decisions only in the inspected ordered prefix.
    It cannot exclude a concurrent grant beyond that cut. -/
theorem keyed_miss {orders : Retained.Orders A} {s : Retained.State A}
    {es : List (Retained.Event A)} (run : Retained.Serialized orders s es)
    (r : Retained.Request) (duration : Nat)
    (miss : Retained.observe (es.foldl Retained.step s) (.retry r) duration true true = .miss) :
    Retained.decisionsAt r.slot es = [] := by
  have vacant := (Retained.miss_vacant _ _ _ miss).2
  clear miss
  have ordered := serialized_ordered run
  clear run
  induction es generalizing s with
  | nil => rfl
  | cons e es ih =>
    rw [ordered_cons] at ordered
    rw [List.foldl_cons] at vacant
    have later : Retained.decisionsAt r.slot es = [] := by
      apply ih (s := Retained.step s e) <;> first | exact vacant | exact ordered.2
    cases e with
    | tx tx =>
      have fresh : Retained.admissible s tx.request.slot := ordered.1
      by_cases same : tx.request.slot = r.slot
      · have used := Retained.occupied_suffix (Retained.step s (.tx tx)) r.slot es
          (by simp [Retained.step, fresh, ← same])
        cases row : (es.foldl Retained.step (Retained.step s (.tx tx))).rows r.slot <;>
          simp [row] at used vacant
      · unfold Retained.decisionsAt at later ⊢
        simp [same, later]
    | _ => exact later

/-- At a readable caught-up replacement, derive the comparison from the
    original turn and the entire suffix, without postulating a retained row.
    The original decision includes the selected branch even for zero writes. -/
theorem keyed_lookup {orders : Retained.Orders A} {s : Retained.State A}
    {xs ys : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : Retained.Serialized orders s (xs ++ .tx tx :: ys))
    (r : Retained.Request) (slot : r.slot = tx.request.slot) (duration : Nat) :
    let final := (xs ++ .tx tx :: ys).foldl Retained.step s
    Retained.observe final (.retry r) duration true true =
      if Retained.reached final.floor tx.request.slot.horizon then .expired
      else if Retained.lapsed final.floor tx.request.slot tx.time duration then .expired
      else if ys.any (coversReceipt tx) then .unverifiable tx.pos
      else if r = tx.request then .original tx.pos tx.decision else .conflict := by
  intro final
  have row : final.rows tx.request.slot =
      some ⟨tx.pos, tx.time, if ys.any (coversReceipt tx) then none else some tx⟩ := keyed_row run
  cases h : ys.any (coversReceipt tx) <;>
    simp [Retained.observe, Retained.Query.slot, slot, row, h, Retained.compareBody]

/-- The first add suffices because registration rejects empty plans and
    zero deltas. The decoder projects the procedure digest and first scaled
    delta from the canonical Submit. Registry and codec fidelity are external. -/
theorem procedure_identity {orders : Retained.Orders A} {s : Retained.State A}
    {xs ys : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : Retained.Serialized orders s (xs ++ .tx tx :: ys))
    (r : Retained.Request) (slot : r.slot = tx.request.slot) (duration : Nat)
    (decode : List UInt8 → Option (Core.Digest × Int64))
    (registry : Core.Digest → Option Int64)
    {id other : Core.Digest} {delta base x y a b : Int64}
    (left : decode r.canonical = some (id, x))
    (right : decode tx.request.canonical = some (other, y))
    (installed : registry id = some delta) (bound : registry other = some base)
    (nonzero : delta.toInt ≠ 0)
    (first : bindDelta delta a = some x) (second : bindDelta base b = some y)
    {pos : Core.Pos} {answer : Retained.Decision A}
    (reply : Retained.observe ((xs ++ .tx tx :: ys).foldl Retained.step s)
      (.retry r) duration true true = .original pos answer) :
    pos = tx.pos ∧ answer = tx.decision ∧ id = other ∧ a = b := by
  rw [keyed_lookup run r slot duration] at reply
  split at reply
  · contradiction
  split at reply
  · contradiction
  split at reply
  · contradiction
  split at reply
  case isFalse => contradiction
  obtain ⟨rfl, rfl⟩ := Retained.Observation.original.inj reply
  subst r
  obtain ⟨rfl, rfl⟩ := Prod.mk.inj (Option.some.inj (left.symm.trans right))
  have equal := Option.some.inj (installed.symm.trans bound)
  subst base
  have product := (bound_delta_is_exact _ _ _ first).2.symm.trans
    (bound_delta_is_exact _ _ _ second).2
  have zero : delta.toInt * (a.toInt - b.toInt) = 0 := by
    rw [Int.mul_sub, product, Int.sub_self]
  have diff := (Int.mul_eq_zero.mp zero).resolve_left nonzero
  exact ⟨rfl, rfl, rfl, Int64.toInt_inj.mp (by omega)⟩

/-- Install the selected grant once in the full machine, between the
    actual preceding and succeeding effects. The second conjunct excludes
    any other contribution from this slot anywhere in that same run. -/
theorem serialized_install {S E : Type} {orders : Retained.Orders A}
    {s : Retained.State A} {xs ys : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : Retained.Serialized orders s (xs ++ .tx tx :: ys))
    (m : Core.Machine S (Retained.Tx A × E)) (writes : A → List E) :
    (Retained.ownerMachine s m writes).run (xs ++ .tx tx :: ys) =
      ((xs ++ .tx tx :: ys).foldl Retained.step s,
       (Retained.replayMutations writes ys).foldl m.apply
        ((Retained.mutations writes tx).foldl m.apply (m.run (Retained.replayMutations writes xs)))) ∧
    (Retained.replayMutations writes (xs ++ .tx tx :: ys)).filter
        (fun pair => decide (pair.1.request.slot = tx.request.slot)) = Retained.mutations writes tx := by
  obtain ⟨_, _, _, _, selected⟩ := serialized_mutations run writes
  refine ⟨?_, selected⟩
  rw [Retained.owner_run]
  simp [Core.Machine.run, Retained.replayMutations, List.flatMap_append]

def openSlot (basis : StreamBasis) (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (slot : B × Nat) : Option (Core.Framed V) :=
  (openFrame slot.2 slot.1).bind fun pair =>
    if pair.2.pos = slot.2 ∧ pair.1 = basis.coordinates ∧ (basis.version slot.2).isSome then
      some pair.2
    else none

theorem openSlot_exact {basis : StreamBasis} {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {slot : B × Nat} {frame : Core.Framed V} (ok : openSlot basis openFrame slot = some frame) :
    frame.pos = slot.2 ∧ openFrame slot.2 slot.1 = some (basis.coordinates, frame) ∧
      (basis.version slot.2).isSome = true := by
  unfold openSlot at ok
  cases h : openFrame slot.2 slot.1 with
  | none => simp [h] at ok
  | some pair =>
    rw [h] at ok
    change (if pair.2.pos = slot.2 ∧ pair.1 = basis.coordinates ∧ (basis.version slot.2).isSome then
      some pair.2 else none) = some frame at ok
    split at ok
    · rename_i valid
      have same := Option.some.inj ok
      subst frame
      exact ⟨valid.1, congrArg some (Prod.ext valid.2.1 rfl), valid.2.2⟩
    · contradiction

def pageFrames (basis : StreamBasis) (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (after : Nat) (records : List B) : Option (List (Core.Framed V)) :=
  (records.zipIdx (after + 1)).mapM (openSlot basis openFrame)

/-- The output of record_frame::split, after authenticated entry and
    witness decoding. Zstd is a partial external codec. -/
inductive RecordPayload where
  | plain (body : List UInt8)
  | compressed (length : Nat) (body : List UInt8)
  | invalid

def unpackRecord (inflate : Nat → List UInt8 → Option (List UInt8)) :
    RecordPayload → Option (List UInt8)
  | .plain body => some body
  | .compressed n body =>
    if 0 < n ∧ n ≤ 67108864 then
      (inflate n body).filter fun bytes => decide (bytes.length = n)
    else none
  | .invalid => none

/-- The digest belongs to the authenticated opening, even if the body
    is compressed. Do not hash the expanded application bytes in its place. -/
def decodeRecord (inflate : Nat → List UInt8 → Option (List UInt8))
    (parse : List UInt8 → Option (Core.Entry V)) (p : Nat)
    (opened : (FrameCoordinates × Core.Header) × Core.Digest × RecordPayload) :
    Option (FrameCoordinates × Core.Framed V) := do
  let body ← unpackRecord inflate opened.2.2
  let entry ← parse body
  return (opened.1.1, ⟨p, opened.1.2, ⟨entry, opened.2.1⟩⟩)

theorem decoded_page_encodings (inflate : Nat → List UInt8 → Option (List UInt8))
    (parse : List UInt8 → Option (Core.Entry V)) (after : Nat) (header : Core.Header)
    (basis : StreamBasis) (mapped : (basis.version (after + 1)).isSome = true)
    (rawDigest packedDigest : Core.Digest) (plain packed : List UInt8)
    (bounded : 0 < plain.length ∧ plain.length ≤ 67108864)
    (expanded : inflate plain.length packed = some plain)
    {entry : Core.Entry V} (parsed : parse plain = some entry) :
    pageFrames basis (decodeRecord inflate parse) after [((basis.coordinates, header), rawDigest, .plain plain)] =
      some [⟨after + 1, header, ⟨entry, rawDigest⟩⟩] ∧
    pageFrames basis (decodeRecord inflate parse) after
      [((basis.coordinates, header), packedDigest, .compressed plain.length packed)] =
      some [⟨after + 1, header, ⟨entry, packedDigest⟩⟩] := by
  have opened : unpackRecord inflate (.compressed plain.length packed) = some plain := by
    simp [unpackRecord, bounded.1, bounded.2, expanded, Option.filter]
  have raw : decodeRecord inflate parse (after + 1) ((basis.coordinates, header), rawDigest, .plain plain) =
      some (basis.coordinates, ⟨after + 1, header, ⟨entry, rawDigest⟩⟩) := by
    simp [decodeRecord, unpackRecord, parsed]
  have compressed : decodeRecord inflate parse (after + 1)
      ((basis.coordinates, header), packedDigest, .compressed plain.length packed) =
      some (basis.coordinates, ⟨after + 1, header, ⟨entry, packedDigest⟩⟩) := by
    simp [decodeRecord, opened, parsed]
  simp [pageFrames, List.zipIdx_cons, List.mapM_cons, openSlot, raw, compressed, mapped]

theorem invalid_record_never_opens :
    unpackRecord (fun _ _ => some [1]) (.compressed 2 [3]) = none ∧
    unpackRecord (fun _ _ => some []) (.compressed 0 []) = none ∧
    unpackRecord (fun _ _ => some [1]) .invalid = none := by
  decide

section Opening
open Log.FrameCommitment (Bytes Hashes KeyView Metadata Opening Payload SealedFrame checkRead openUnder)
variable {Cipher Key : Type}

/-- Specialize checkRead to the commitment supplied by the signed
    position proof. This function consumes an opening, it does not
    verify a certificate or grant disclosure by itself. -/
def openJournalRecord (hashes : Hashes)
    (decrypt : Key → Cipher → Option Payload) (view : KeyView Key)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V))
    (segment p : Nat) (frame : SealedFrame Cipher) (commit : Bytes) :
    Option (FrameCoordinates × Core.Framed V) := do
  let signed := fun (s atPos : Nat) (c : Bytes) =>
    decide (s = segment ∧ atPos = p ∧ c = commit)
  match checkRead hashes signed (agrees segment p) segment p frame
      (openUnder decrypt view frame.ciphertext) with
  | .absent | .writerFault => none
  | .plaintext plain =>
    if size : frame.opening.digest.length = 32 then
      let digest : Core.Digest := ⟨frame.opening.digest.toArray, by simpa using size⟩
      let fields ← header frame.opening
      let m := frame.opening.«meta»
      let coords : FrameCoordinates := ⟨m.stream, m.offset, m.ordinal⟩
      decodeRecord inflate parse p ((coords, fields), digest, splitRecord plain)
    else none

theorem punctured_journal (hashes : Hashes)
    (decrypt : Key → Cipher → Option Payload)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V))
    (segment p : Nat) (frame : SealedFrame Cipher) (commit : Bytes) :
    openJournalRecord hashes decrypt .punctured agrees header splitRecord inflate parse
      segment p frame commit = none := by
  by_cases ok : hashes.commitment frame.opening = frame.commit ∧ frame.commit = commit
  · simp [openJournalRecord, checkRead, openUnder, ok.1, ok.2]
  · simp [openJournalRecord, checkRead, ok]

theorem substituted_commitment (hashes : Hashes)
    (decrypt : Key → Cipher → Option Payload) (view : KeyView Key)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V))
    (segment p : Nat) (frame : SealedFrame Cipher) (commit : Bytes)
    (different : frame.commit ≠ commit) :
    openJournalRecord hashes decrypt view agrees header splitRecord inflate parse
      segment p frame commit = none := by
  simp [openJournalRecord, checkRead, different]

/-- Independent sender-free replay. The bytes are the actual page
    element, the commitment is the certified vector element and digest
    verification and payload opening run before the owner sees a frame. -/
theorem certified_journal_page
    {chain : D → SealedFrame Cipher → D}
    {timeline : Nat → Sys Nat W (SealedFrame Cipher) X}
    (line : Log.Logkeeper.Timeline chain d0 key timeline)
    (inj : ChainInjective chain) {i j : Nat} (le : i ≤ j)
    {S : Nat} {commits : List Bytes}
    {hash : _root_.Logkeeper.Plain.HashInput Bytes D → D}
    (hs : (timeline i).sealed S = some sr) (hg : (timeline i).gen S = some g)
    (covered : batch.last ≤ sr.E) (accepted : batch.Accepted chain d0 g.base ((timeline i).log S))
    (signed : authentic g.writer S batch)
    (collisionFree : ∀ a b, hash a = hash b → a = b)
    (size : commits.length = batch.last - batch.previousLast)
    (limit : batch.last - batch.previousLast ≤ 4096)
    (root : _root_.Logkeeper.Plain.merkle hash
      ((_root_.Logkeeper.Plain.atPositions (batch.previousLast + 1) commits).map
        (fun e => hash (.leaf e.1 e.2))) = batch.plainRoot)
    (page : Log.Logkeeper.VerifiedPage chain d0 (timeline j)) (k : Nat) (inside : k < page.records.length)
    (lo : batch.previousLast + 1 ≤ page.after + k + 1)
    (hi : page.after + k + 1 ≤ batch.last)
    (hashes : Hashes) (decrypt : Key → Cipher → Option Payload) (view : KeyView Key)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V)) :
    let p := page.after + k + 1
    let n := p - (batch.previousLast + 1)
    let read := openJournalRecord hashes decrypt view agrees header splitRecord inflate parse
    ∃ (h : n < commits.length) (path : _root_.Logkeeper.Plain.Path.Witness D),
      _root_.Logkeeper.Plain.Path.Verifies hash authentic ⟨g.writer, S, g.base⟩
        batch p (commits[n]'h) path ∧
      read S p page.records[k] (commits[n]'h) =
        read S p ((timeline i).log S p) (commits[n]'h) :=
  line.openPagePosition inj le hs hg covered accepted signed collisionFree size limit root
    page k inside lo hi (openJournalRecord hashes decrypt view agrees header splitRecord inflate parse)

end Opening

private def atVersion (v : Nat) : Retained.Event A → Bool
  | .tx tx => decide (tx.pos = v)
  | _ => true

/-- Only the owner projection gets a database version. The opener
    always sees the physical position, including on a control frame. -/
def streamEvents (basis : StreamBasis)
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    (f : Core.Framed V) : Option (List (Retained.Event A)) := do
  let v ← basis.version f.pos
  let es ← events v f
  if es.all (atVersion v) then some es else none

theorem streamEvents_mapped {basis : StreamBasis}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {f : Core.Framed V} {es : List (Retained.Event A)} {tx : Retained.Tx A}
    (read : streamEvents basis events f = some es) (member : Retained.Event.tx tx ∈ es) :
    basis.version f.pos = some tx.pos := by
  cases h : basis.version f.pos with
  | none => simp [streamEvents, h] at read
  | some v =>
    unfold streamEvents at read
    rw [h] at read
    change (events v f).bind (fun group =>
      if group.all (atVersion v) then some group else none) = some es at read
    cases result : events v f with
    | none => simp [result] at read
    | some group =>
      rw [result] at read
      change (if group.all (atVersion v) then some group else none) = some es at read
      split at read
      · rename_i good
        have same := Option.some.inj read
        subst es
        have atPos : decide (tx.pos = v) = true := List.all_eq_true.mp good _ member
        exact congrArg some (of_decide_eq_true atPos).symm
      · contradiction

/-- Use the very same owner projection for the caller and the page.
    This specialization handles a single transaction without other events. -/
def transactionDecoder (basis : StreamBasis) (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    (p : Nat) (bytes : B) : Option (Core.Framed V × Retained.Tx A) := do
  let f ← openSlot basis openFrame (bytes, p)
  match ← streamEvents basis events f with
  | [.tx tx] => some (f, tx)
  | _ => none

/-- Preserve order and multiplicity through a partial decoder. -/
theorem mapped_order {α β : Type} (f : α → Option β)
    {xs : List α} {ys : List β} (read : xs.mapM f = some ys) :
    xs.map f = ys.map some := by
  induction xs generalizing ys with
  | nil => simp at read; subst ys; rfl
  | cons a xs ih =>
    cases h : f a with
    | none => simp [List.mapM_cons, h] at read
    | some b =>
      cases rest : xs.mapM f with
      | none => simp [List.mapM_cons, h, rest] at read
      | some bs =>
        simp [List.mapM_cons, h, rest] at read
        subst ys
        simp only [List.map_cons, h, ih rest]

theorem mapped_member {α β : Type} (f : α → Option β)
    {xs : List α} {ys : List β} {x : α} {y : β}
    (read : xs.mapM f = some ys) (member : x ∈ xs) (opened : f x = some y) :
    y ∈ ys := by
  have found : some y ∈ xs.map f := List.mem_map.mpr ⟨x, member, opened⟩
  rw [mapped_order f read] at found
  simpa using found

private theorem mapped_source {α β : Type} (f : α → Option β)
    {xs : List α} {ys : List β} {y : β}
    (read : xs.mapM f = some ys) (member : y ∈ ys) :
    ∃ x ∈ xs, f x = some y := by
  have found : some y ∈ ys.map some := List.mem_map.mpr ⟨y, member, rfl⟩
  rw [← mapped_order f read] at found
  exact List.mem_map.mp found

/-- Decode the original segment in physical order. The sender slice starts
after the selected occurrence, even when two stored digests coincide.
No successful poll, current authority or receipt follows from this read. -/
theorem decodedPacket {a : Sys Nat W B X} (origin : Log.Logkeeper.Prefix H d0 key a)
    {links packets : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic a
      origin.tenure origin.sync clock expected inputs batch links acks fact)
    (prior : _root_.Logkeeper.Ideal.Export.PacketRun H d0 (a.log expected.segment)
      (ev.gen.base - 1) batch.previousLast packets) (index : Fin inputs.length)
    (basis : StreamBasis) (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    {frames : List (Core.Framed V)}
    (read : pageFrames basis openFrame batch.previousLast
      ((List.range (batch.last - batch.previousLast)).map fun n =>
        a.log expected.segment (batch.previousLast + n + 1)) = some frames) :
    let p := expected.atPos + index.val
    let following := (frames.drop (index.val + 1)).map fun frame => frame.stored.digest
    _root_.Logkeeper.Ideal.Export.PacketRun.Holds (batch :: packets) p batch ∧
    p + following.length = fact.pos ∧
    (∃ f, frames[index.val]? = some f ∧ f.pos = p ∧
      openFrame p (a.log expected.segment p) = some (basis.coordinates, f) ∧
      p = batch.previousLast + index.val + 1) ∧
    ∀ k (bound : k < following.length), ∃ frame,
      openFrame (p + 1 + k) (a.log expected.segment (p + 1 + k)) =
        some (basis.coordinates, frame) ∧ frame.pos = p + 1 + k ∧
      frame.stored.digest = following[k] := by
  intro p following
  obtain ⟨_, held, endpoint, _, _⟩ := origin.writerPacket ev prior index
  let slots := ((List.range (batch.last - batch.previousLast)).map fun n =>
    a.log expected.segment (batch.previousLast + n + 1)).zipIdx (batch.previousLast + 1)
  have ordered : slots.map (openSlot basis openFrame) = frames.map some :=
    mapped_order (openSlot basis openFrame) read
  have size : batch.last - batch.previousLast = frames.length := by
    simpa [slots] using congrArg List.length ordered
  have base := _root_.Logkeeper.Ideal.Export.gen_base_pos ev.trace.reachable ev.hasGen
  have first := ev.atInRange
  have start := ev.sealPrevLast
  have last := ev.sealLast
  have width := ev.lastEq
  have count : frames.length = inputs.length := by omega
  have member : ∀ j (inside : j < frames.length),
      let q := batch.previousLast + j + 1
      frames[j].pos = q ∧ openFrame q (a.log expected.segment q) =
        some (basis.coordinates, frames[j]) := by
    intro j inside q
    have inSlots : j < slots.length := by simpa [slots, size] using inside
    have pair : slots[j] = (a.log expected.segment q, q) := by
      dsimp only [slots]
      rw [List.getElem_zipIdx, List.getElem_map, List.getElem_range]
      dsimp [q]
      exact Prod.ext rfl (by omega)
    have atSlot : openSlot basis openFrame slots[j] = some frames[j] := by
      have equality := congrArg (fun rows : List (Option (Core.Framed V)) => rows[j]?) ordered
      simpa only [List.getElem?_map, List.getElem?_eq_getElem inSlots,
        List.getElem?_eq_getElem inside, Option.map_some, Option.some.injEq] using equality
    rw [pair] at atSlot
    obtain ⟨pos, opened, _⟩ := openSlot_exact atSlot
    exact ⟨pos, opened⟩
  have location : p = batch.previousLast + index.val + 1 := by unfold p; omega
  refine ⟨held, ?_, ?_, ?_⟩
  · simpa only [following, List.length_map, List.length_drop, count] using endpoint
  · have inside : index.val < frames.length := by rw [count]; exact index.isLt
    refine ⟨frames[index.val], List.getElem?_eq_getElem inside, ?_, ?_, location⟩
    · exact (member _ inside).1.trans location.symm
    · rw [location]
      exact (member _ inside).2
  intro k bound
  have inside : index.val + 1 + k < frames.length := by
    simp only [following, List.length_map, List.length_drop] at bound
    omega
  have atSlot : frames[index.val + 1 + k].pos = batch.previousLast + (index.val + 1 + k) + 1 ∧
      openFrame (batch.previousLast + (index.val + 1 + k) + 1)
        (a.log expected.segment (batch.previousLast + (index.val + 1 + k) + 1)) =
          some (basis.coordinates, frames[index.val + 1 + k]) := member _ inside
  rw [show batch.previousLast + (index.val + 1 + k) + 1 = p + 1 + k by omega] at atSlot
  exact ⟨frames[index.val + 1 + k], atSlot.2, atSlot.1,
    by simp only [following, List.getElem_map, List.getElem_drop]⟩

/-- The selected packet contributes the very transaction consumed by
    installed_checkpoint, even if the physical page starts mid-packet. -/
theorem repaired_page_event (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    (page : Log.Logkeeper.VerifiedPage H d0 (states j)) (k : Nat) (inside : k < page.records.length)
    {p : Nat} (atPos : page.after + k + 1 = p)
    (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos)
    (basis : StreamBasis) (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
    (read : pageFrames basis openFrame page.after page.records = some frames)
    (decoded : frames.mapM (streamEvents basis events) = some groups)
    {frame : Core.Framed V} {tx : Retained.Tx A}
    (sent : transactionDecoder basis openFrame events p
      (sealPayload p (inputs[p - expected.atPos]'(Log.Logkeeper.Timeline.packetExtent (states := states) (i := i) packet lo hi).2.2.2).message) = some (frame, tx)) :
    frame ∈ frames ∧ Retained.Event.tx tx ∈ groups.flatten ∧
      frame.pos = p ∧ basis.version p = some tx.pos := by
  obtain ⟨_, _, bytes, _⟩ := (line.interval le).authenticated_position inj
    (line.prefixAt i).rooted.syncTrace.reachable collisionFree packet lo hi
  have actual := (Log.Logkeeper.page_record_committed inj (line.prefixAt j).rooted.syncTrace.reachable
    page k inside).1
  rw [atPos] at actual
  rw [← bytes, actual] at sent
  have member : (page.records[k], p) ∈ page.records.zipIdx (page.after + 1) := by
    refine List.mem_iff_getElem.mpr ⟨k, by simpa using inside, ?_⟩
    rw [List.getElem_zipIdx]
    exact Prod.ext rfl (by omega)
  cases opened : openSlot basis openFrame (page.records[k], p) with
  | none => simp [transactionDecoder, opened] at sent
  | some f =>
    have inFrames := mapped_member (openSlot basis openFrame) read member opened
    cases lowered : streamEvents basis events f with
    | none => simp [transactionDecoder, opened, lowered] at sent
    | some es =>
      have inGroups := mapped_member (streamEvents basis events) decoded inFrames lowered
      cases es with
      | nil => simp [transactionDecoder, opened, lowered] at sent
      | cons e rest =>
        cases rest with
        | cons => simp [transactionDecoder, opened, lowered] at sent
        | nil =>
          cases e <;> simp [transactionDecoder, opened, lowered] at sent
          obtain ⟨rfl, rfl⟩ := sent
          have pos := (openSlot_exact opened).1
          refine ⟨inFrames, List.mem_flatten.mpr ⟨_, inGroups, by simp⟩, pos, ?_⟩
          have mapped := streamEvents_mapped lowered (List.mem_cons_self ..)
          rw [pos] at mapped
          exact mapped

variable {state : Sys Nat W B X}

def replayStreamPage (basis : StreamBasis) (root : Retained.State A) (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state) : Option (Retained.State A) :=
  (pageFrames basis openFrame page.after page.records).bind
    (Retained.installed root (streamEvents basis events))

/-- The suffix and actual applied cut come from one response. Neither an
    independently chosen list nor a larger checkpoint frontier is used. -/
def appliedPage (basis : StreamBasis) (root : Retained.State A) (through : Nat)
    (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state) : Option (Nat × Retained.State A) :=
  if through = page.after then
    (replayStreamPage basis root openFrame events page).map fun s => (page.after + page.records.length, s)
  else none

theorem page_checkpoint (basis : StreamBasis) (xs : List (Retained.Event A))
    (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state)
    {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
    (read : pageFrames basis openFrame page.after page.records = some frames)
    (decoded : frames.mapM (streamEvents basis events) = some groups) :
    appliedPage basis (Retained.project xs) page.after openFrame events page =
      some (page.after + page.records.length, Retained.project (xs ++ groups.flatten)) := by
  simp [appliedPage, replayStreamPage, read, Retained.installed_checkpoint xs _ frames groups decoded]

theorem unavailable_page (basis : StreamBasis) (root : Retained.State A)
    (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state)
    (missing : pageFrames basis openFrame page.after page.records = none) :
    appliedPage basis root page.after openFrame events page = none := by
  simp [appliedPage, replayStreamPage, missing]

/-- A checkpoint can summarize this derivation when the old pages are
    no longer fetchable. The derivation is historical, not read authority.
    Each index is an actual response on the same timeline. -/
inductive JournalPrefix (line : Log.Logkeeper.Timeline H d0 key states) (basis : StreamBasis)
    (openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V))
    (events : Nat → Core.Framed V → Option (List (Retained.Event A)))
    (orders : Retained.Orders A) :
    Nat → Nat → List (Retained.Event A) → Prop where
  | empty : JournalPrefix line basis openFrame events orders 0 0 []
  | extend {i j : Nat} {xs : List (Retained.Event A)}
      (page : Log.Logkeeper.VerifiedPage H d0 (states j))
      (prior : JournalPrefix line basis openFrame events orders i page.after xs)
      (later : i ≤ j)
      {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
      (read : pageFrames basis openFrame page.after page.records = some frames)
      (decoded : frames.mapM (streamEvents basis events) = some groups)
      (legal : Retained.Serialized orders (Retained.project xs) groups.flatten) :
      JournalPrefix line basis openFrame events orders j (page.after + page.records.length) (xs ++ groups.flatten)

theorem JournalPrefix.serialized {line : Log.Logkeeper.Timeline H d0 key states}
    {basis : StreamBasis} {orders : Retained.Orders A}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {i cut : Nat} {xs : List (Retained.Event A)}
    (run : JournalPrefix line basis openFrame events orders i cut xs) :
    Retained.Serialized orders (Retained.project []) xs := by
  induction run with
  | empty => exact True.intro
  | extend page prior later read decoded legal ih =>
    exact (Retained.serialized_append orders _ _ _).mpr ⟨ih, legal⟩

theorem JournalPrefix.ordered {line : Log.Logkeeper.Timeline H d0 key states}
    {basis : StreamBasis} {orders : Retained.Orders A}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {i cut : Nat} {xs : List (Retained.Event A)}
    (run : JournalPrefix line basis openFrame events orders i cut xs) :
    orderedEvents (Retained.project []) xs := by
  exact serialized_ordered run.serialized

/-- Even after compaction, each historical transaction has a source in
    the verified history at the time of its page. No current access follows. -/
theorem JournalPrefix.mapped {line : Log.Logkeeper.Timeline H d0 key states}
    {basis : StreamBasis} {orders : Retained.Orders A}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {i cut : Nat} {xs : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : JournalPrefix line basis openFrame events orders i cut xs)
    (inj : ChainInjective H) (member : Retained.Event.tx tx ∈ xs) :
    ∃ (j p : Nat) (f : Core.Framed V) (es : List (Retained.Event A)),
      j ≤ i ∧ 0 < p ∧ p ≤ cut ∧ f.pos = p ∧ basis.version p = some tx.pos ∧
      openFrame p (history (states j) p) = some (basis.coordinates, f) ∧
      streamEvents basis events f = some es ∧ Retained.Event.tx tx ∈ es := by
  induction run with
  | empty => simp at member
  | @extend i j xs page prior later frames groups read decoded legal ih =>
    rcases List.mem_append.mp member with old | fresh
    · obtain ⟨t, p, f, es, time, lo, hi, rest⟩ := ih old
      exact ⟨t, p, f, es, Nat.le_trans time later, lo, Nat.le_trans hi (Nat.le_add_right _ _), rest⟩
    · obtain ⟨es, inGroups, inEvents⟩ := List.mem_flatten.mp fresh
      obtain ⟨f, inFrames, lowered⟩ := mapped_source (streamEvents basis events) decoded inGroups
      obtain ⟨slot, inside, opened⟩ := mapped_source (openSlot basis openFrame) read inFrames
      obtain ⟨k, within, entry⟩ := List.getElem_of_mem inside
      have bound : k < page.records.length := by simpa using within
      rw [List.getElem_zipIdx] at entry
      subst slot
      obtain ⟨pos, actual, _⟩ := openSlot_exact opened
      have certified := (Log.Logkeeper.page_record_committed inj (line.prefixAt j).rooted.syncTrace.reachable
        page k bound).1
      have atPos : @Eq Nat f.pos (page.after + k + 1) := by
        have exactly : @Eq Nat f.pos (page.after + 1 + k) := pos
        omega
      refine ⟨j, f.pos, f, es, Nat.le_refl _, by omega, by omega, rfl,
        streamEvents_mapped lowered inEvents, ?_, lowered, inEvents⟩
      rw [atPos, certified]
      dsimp only at actual pos
      rw [← atPos, pos]
      exact actual

/-- The next mapped reservation follows every decision in the historical
    journal and the separate pipeline frontier, even with no new page. -/
theorem JournalPrefix.resumed {line : Log.Logkeeper.Timeline H d0 key states}
    {basis : StreamBasis} {orders : Retained.Orders A}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {i cut through decided next : Nat} {xs : List (Retained.Event A)}
    (run : JournalPrefix line basis openFrame events orders i cut xs)
    (inj : ChainInjective H) (resume : basis.resume cut through = some (decided, next)) :
    cut < next ∧ through ≤ decided ∧ basis.version next = some (decided + 1) ∧
      ∀ tx, Retained.Event.tx tx ∈ xs → tx.pos ≤ decided := by
  obtain ⟨afterCut, bound, mapped⟩ := basis.resume_exact resume
  refine ⟨afterCut, by omega, mapped, ?_⟩
  intro tx member
  obtain ⟨_, p, _, _, _, _, hi, _, version, _⟩ := run.mapped inj member
  unfold StreamBasis.version at version
  split at version
  · have eq : @Eq Nat (p + basis.offset) tx.pos := Option.some.inj version
    show @LE.le Nat _ tx.pos decided
    omega
  · contradiction

/-- A nonempty page determines the basis uniquely, even if its first
    record is a control with no receipt. -/
theorem page_basis_unique {left right : StreamBasis}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {after : Nat} {first : B} {rest : List B} {xs ys : List (Core.Framed V)}
    (a : pageFrames left openFrame after (first :: rest) = some xs)
    (b : pageFrames right openFrame after (first :: rest) = some ys) :
    left = right := by
  cases h : openSlot left openFrame (first, after + 1) with
  | none => simp [pageFrames, List.zipIdx_cons, List.mapM_cons, h] at a
  | some f =>
    cases k : openSlot right openFrame (first, after + 1) with
    | none => simp [pageFrames, List.zipIdx_cons, List.mapM_cons, k] at b
    | some g =>
      have same := (openSlot_exact h).2.1.symm.trans (openSlot_exact k).2.1
      exact StreamBasis.coordinates_injective (Prod.mk.inj (Option.some.inj same)).1

/-- Reopen at a derived checkpoint, extend at its exact successor and
    recover the same receipt state as uninterrupted replay. -/
theorem rooted_page {line : Log.Logkeeper.Timeline H d0 key states}
    {i j : Nat} {xs : List (Retained.Event A)}
    {basis : StreamBasis} {orders : Retained.Orders A}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    (page : Log.Logkeeper.VerifiedPage H d0 (states j))
    (prior : JournalPrefix line basis openFrame events orders i page.after xs) (later : i ≤ j)
    {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
    (read : pageFrames basis openFrame page.after page.records = some frames)
    (decoded : frames.mapM (streamEvents basis events) = some groups)
    (legal : Retained.Serialized orders (Retained.project xs) groups.flatten) :
    JournalPrefix line basis openFrame events orders j (page.after + page.records.length) (xs ++ groups.flatten) ∧
    appliedPage basis (Retained.project xs) page.after openFrame events page =
      some (page.after + page.records.length, Retained.project (xs ++ groups.flatten)) :=
  ⟨.extend page prior later read decoded legal, page_checkpoint basis xs openFrame events page read decoded⟩

/-- The selected prefix itself supplies the admission premise for the
    final transaction. Changing the event list requires changing a page,
    an opening, or the owner decoder. -/
theorem JournalPrefix.last_retry {line : Log.Logkeeper.Timeline H d0 key states}
    {basis : StreamBasis} {orders : Retained.Orders A}
    {openFrame : Nat → B → Option (FrameCoordinates × Core.Framed V)}
    {events : Nat → Core.Framed V → Option (List (Retained.Event A))}
    {i cut : Nat} {xs : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : JournalPrefix line basis openFrame events orders i cut (xs ++ [.tx tx]))
    (duration : Nat)
    (live : Retained.lapsed (Retained.project xs).floor tx.request.slot tx.time duration = false) :
    Retained.observe (Retained.project (xs ++ [.tx tx])) (.retry tx.request)
      duration true true = .original tx.pos tx.decision := by
  have finalStep := ((ordered_append _ _ _).mp run.ordered).2
  rw [orderedEvents] at finalStep
  have fresh : Retained.admissible (Retained.project xs) tx.request.slot := finalStep.1
  rw [Retained.checkpoint]
  exact Retained.«exact» _ tx duration fresh live

private def historyRequest (ticket : UInt8) : Retained.Request :=
  ⟨⟨some 1, none, none, false, [ticket], none⟩, [42, ticket], none, none, none, [], none, none⟩

private def historyTx (ticket : UInt8) (p : Nat) : Retained.Event Nat :=
  .tx ⟨historyRequest ticket, p, 30, .applied p, [], 30⟩

/-- These histories represent the aligned stream after successful opening.
    The second branch has an independently ordered decision at seven.
    A root can retain a recorded refusal without an applied payload. -/
theorem repaired_five_and_discarded_five :
    let first := [historyTx 1 1, historyTx 2 2, historyTx 3 3]
    let repaired := first ++ [historyTx 4 4, historyTx 5 5, historyTx 6 6]
    let later := first ++ [historyTx 5 7]
    let lookup := fun (es : List (Retained.Event Nat)) k => Retained.observe (Retained.project es) (.retry (historyRequest k)) 100 true true
    lookup first 2 = .original 2 (.applied 2) ∧
    lookup first 5 = .miss ∧ lookup repaired 5 = .original 5 (.applied 5) ∧
    lookup later 5 = .original 7 (.applied 7) ∧
    lookup (first ++ [.tx ⟨historyRequest 5, 5, 30, .sourcesRetired, [], 30⟩]) 5 =
      .original 5 .sourcesRetired := by
  decide

/-- The non-vacuity witness uses Logkeeper's symbolic record alphabet.
    A byte value is the ticket, independently of the page index. -/
private def sampleRecord (p value : Nat) : Core.Framed Nat :=
  ⟨p, ⟨Vector.replicate 32 0, none⟩,
    ⟨.batch ⟨30, [.put ⟨"public", "docs"⟩ (Vector.replicate 16 (UInt8.ofNat value)) ⟨0, 1⟩ value],
      some ⟨"A", toString value⟩, none⟩, Vector.replicate 32 17⟩⟩

private def replacement : StreamBasis := ⟨40, by decide⟩

private def sampleFrame (p value : Nat) := some (replacement.coordinates, sampleRecord p value)

/-- Equal input bytes still decode at different slots. A missing interior
opening refuses the entire packet, leaving no shortened sender vector. -/
example :
    pageFrames replacement sampleFrame 3 [7, 7, 9] =
      some [sampleRecord 4 7, sampleRecord 5 7, sampleRecord 6 9] ∧
    pageFrames replacement (fun p v => if p = 5 then none else sampleFrame p v)
      3 [7, 7, 9] = none := by
  decide

private def sampleEvents (v : Nat) (f : Core.Framed Nat) : Option (List (Retained.Event Nat)) :=
  match f.stored.entry with
  | .batch ⟨_, [.put _ _ _ value], some key, _⟩ =>
    if key = ⟨"A", toString value⟩ then some [historyTx (UInt8.ofNat value) v] else none
  | _ => none

private def sampleRead (s : Sys Nat Nat Nat Nat) («seal» : SealRec Nat) (p : Nat) :=
  if p ≤ seal.E then
    (transactionDecoder replacement sampleFrame sampleEvents p (history s p)).map Prod.snd
  else none

theorem witnessed_installations :
    let hash := fun (d : List Nat) (x : Nat) => x :: d
    ∃ (s short full : Sys Nat Nat Nat Nat) (a b : SealRec Nat),
      Reachable hash [] s ∧ Acked s 1 3 ∧ s.aacc 1 1 = 6 ∧
      Steps hash [] s short ∧ short.sealed 1 = some a ∧ a.E = 3 ∧
      Steps hash [] s full ∧ full.sealed 1 = some b ∧ b.E = 6 ∧
      sampleRead short a 2 = some ⟨historyRequest 2, 42, 30, .applied 42, [], 30⟩ ∧
      sampleRead full b 2 = sampleRead short a 2 ∧ sampleRead short a 5 = none ∧
      sampleRead full b 5 = some ⟨historyRequest 5, 45, 30, .applied 45, [], 30⟩ ∧
      ¬ Committed full 1 5 ∧ ¬ Acked full 1 6 := by
  obtain ⟨s, short, full, a, b, reached, ack, ahead, left, hs, cutA, twoA, _, right,
    hf, cutB, twoB, five, _, minority, silent⟩ :=
    _root_.Logkeeper.Ideal.Export.history_a_two_installations
  refine ⟨s, short, full, a, b, reached, ack, ahead, left, hs, cutA, right, hf, cutB,
    ?_, ?_, ?_, ?_, minority, silent⟩
  · unfold sampleRead
    rw [cutA, twoA] <;> rfl
  · unfold sampleRead
    rw [cutA, cutB, twoA, twoB] <;> rfl
  · simp [sampleRead, cutA]
  · unfold sampleRead
    rw [cutB, five] <;> rfl

/-- Physical slot four is a control on a new tenure. The next frame is
    still slot five, even though no receipt was projected at four. -/
private def controlRecord (p : Nat) : Core.Framed Nat :=
  ⟨p, ⟨Vector.replicate 32 0, none⟩, ⟨.claim ⟨2, .writer⟩, Vector.replicate 32 17⟩⟩

private def sampleControl (p value : Nat) :=
  if value = 0 then some (replacement.coordinates, controlRecord p) else sampleFrame p value

private def sampleProjection (v : Nat) (f : Core.Framed Nat) : Option (List (Retained.Event Nat)) :=
  match f.stored.entry with
  | .claim _ => some []
  | _ => sampleEvents v f

theorem offset_and_missing_controls :
    let openAt := fun (c : FrameCoordinates) (p : Nat) (_ : Nat) => some (c, controlRecord p)
    let refused := fun c => pageFrames replacement (openAt c) 4 [0] = none
    let zero : StreamBasis := ⟨0, by decide⟩
    StreamBasis.alignedAt 0 40 = some replacement ∧
    StreamBasis.alignedAt 5 45 = some replacement ∧
    StreamBasis.alignedAt 5 4 = none ∧
    StreamBasis.alignedAt 0 9223372036854775808 = none ∧
    pageFrames zero (openAt zero.coordinates) 4 [0] = some [controlRecord 5] ∧
    pageFrames replacement sampleControl 3 [0, 5, 6] =
      some [controlRecord 4, sampleRecord 5 5, sampleRecord 6 6] ∧
    [controlRecord 4, sampleRecord 5 5, sampleRecord 6 6].mapM (streamEvents replacement sampleProjection) =
      some [[], [historyTx 5 45], [historyTx 6 46]] ∧
    streamEvents replacement (fun _ _ => some [historyTx 5 5]) (sampleRecord 5 5) = none ∧
    refused ⟨0, -1, 0⟩ ∧ refused ⟨0, 41, 0⟩ ∧ refused ⟨0, 40, 1⟩ ∧
    refused ⟨1, 40, 0⟩ ∧ refused ⟨4294967295, 40, 0⟩ ∧
    pageFrames replacement (openAt replacement.coordinates) 18446744073709551575 [0] = none ∧
    pageFrames replacement (fun _ (_ : Nat) => (none : Option (FrameCoordinates × Core.Framed Nat))) 3 [4, 5, 6] = none ∧
    replacement.resume 5 44 = some (45, 6) ∧ replacement.resume 5 47 = some (47, 8) ∧
    replacement.resume 5 18446744073709551615 = none := by
  decide

theorem mapped_restore :
    let before := [historyTx 5 45]
    let row := fun (es : List (Retained.Event Nat)) => Retained.observe (Retained.project es) (.retry (historyRequest 5)) 100 true true
    row (before ++ [.restore 4 6]) = .original 45 (.applied 45) ∧
    row (before ++ [.restore 44 46]) = .unverifiable 45 := by
  decide

end Journal

end RTDB.System.Multi
