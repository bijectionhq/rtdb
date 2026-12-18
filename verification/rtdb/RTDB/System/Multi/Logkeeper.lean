import RTDB.Core.Resolve
import RTDB.Log.Logkeeper
import RTDB.System.Assumptions
import RTDB.Writer.Session

set_option autoImplicit false

namespace RTDB.System.Multi

open _root_.Logkeeper.Ideal

def logkeeperChainStep (crypto : CryptoPrimitives) {Record : Type}
    (encode : crypto.Digest × Record → crypto.TaggedInput) (previous : crypto.Digest) (record : Record) :
    crypto.Digest := crypto.hash (encode (previous, record))

/-- The shared hash premise determines both fields of an injectively encoded Logkeeper chain step. -/
theorem logkeeper_chain_injective {params : Params} {env : Environment}
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Record : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) :
    ChainInjective (logkeeperChainStep env.crypto encode) := by
  intro previous next record other same
  exact Prod.mk.inj (encoding (shared.aCrypto.hashInjective same))

/-- Instantiate the log port with shared keeper identities and hashing, given reachability and ordered reads for the same state. -/
def logkeeperPort {params : Params} {env : Environment} [DecidableEq env.Keeper]
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Writer Record Key : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record Key}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    {last : Nat} (observations : Log.Logkeeper.Reads state last) : Log.Port Record :=
  Log.Logkeeper.port (logkeeper_chain_injective shared encoding) execution observations

/-- Numbering a verified page from its first physical slot recovers the exact authenticated history on that interval. -/
theorem logkeeper_replay_page_matches_history {params : Params} {env : Environment} [DecidableEq env.Keeper]
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Writer Record Key : Type}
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

/-- Bind an interior slot to the exact original segment and group tip.
The seal may have been produced by repair alone. Neither a checkpoint
nor the numerical end alone supplies an authenticated response. -/
theorem repaired_slot {W V D X : Type}
    {H : D → Option (Core.Framed V) → D} {d0 : D} {key : W → Nat}
    {states : Nat → Sys Nat W (Option (Core.Framed V)) X}
    (line : Log.Logkeeper.Timeline H d0 key states) (inj : ChainInjective H)
    {i j S p tip : Nat} (le : i ≤ j) {seal : SealRec Nat}
    (sealedAt : (states i).sealed S = some seal)
    {g : Genesis Nat W} (gen : (states i).gen S = some g)
    (localPos : g.base ≤ p) (inside : p ≤ tip) (covered : tip ≤ seal.E)
    {sent : Nat → Option (Core.Framed V)}
    (commitment : chainTo H d0 sent tip = chainTo H d0 ((states i).log S) tip)
    {expected : Core.Framed V} (slot : sent p = some expected) :
    history (states j) p = some expected ∧
    ∀ (page : Log.Logkeeper.VerifiedPage H d0 (states j)) (index : Nat)
      (inPage : index < page.records.length), page.after + index + 1 = p →
      page.records[index] = some expected := by
  have reached := (line.prefixAt i).rooted.syncTrace.reachable
  have positive := Nat.le_trans (_root_.Logkeeper.Ideal.Export.gen_base_pos reached gen) localPos
  have installed := line.repaired inj le sealedAt positive (Nat.le_trans inside covered)
  have same := (agree_of_chainTo inj d0 commitment) p positive inside
  have exactSlot := installed.2.1.trans (same.symm.trans slot)
  refine ⟨exactSlot, ?_⟩
  intro page index inPage atPos
  have read := (Log.Logkeeper.page_record_committed inj (line.prefixAt j).rooted.syncTrace.reachable
    page index inPage).1
  rw [atPos] at read
  exact read.symm.trans exactSlot

theorem repaired_five_and_discarded_five (body digest : Core.Digest) :
    let ticket : Ticket := ⟨⟨"A", "transfer-5"⟩, 100⟩
    let empty : State Core.Digest := fun _ => none
    let kept := record empty ticket 30 body 5 digest []
    answer kept ticket 90 body = .original 5 digest ∧
      answer empty ticket 90 body = .execute ∧ answer kept ticket 100 body = .expired ∧
      (∀ other, other ≠ body → answer kept ticket 90 other = .conflict) := by
  let ticket : Ticket := ⟨⟨"A", "transfer-5"⟩, 100⟩
  have result := replay_exact_retry (fun _ => none) ticket body digest 5 30 90 []
    rfl (by decide) (by decide)
  exact ⟨result.1, rfl, by simp [record, answer, Core.Resolve.Receipt.Record.expiresAt, ticket], result.2.2⟩

end RTDB.System.Multi
