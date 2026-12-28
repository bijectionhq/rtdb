import RTDB.Log.Contract
import Logkeeper.FiniteRenewal
import RTDB.System.Compose.ClaimRefinement
import RTDB.System.Multi.HistoryA
import RTDB.System.Multi.WriterOpening

set_option autoImplicit false

namespace RTDB.System.Multi.SuccessorInstallation

open Compose
open _root_.Logkeeper
open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export

variable {R V : Type} {k : Sys Nat Nat R Nat} {b r : R}
  {backend : Backend V} {s : State backend} {action : Action backend}
  {db : DatabaseId} {issuer : SessionId} {proposal : Nat}

/-- Recover the two slots from the deployed packet transitions. There
is no second choice of reported history for the next election. -/
theorem reported {u : Sys Nat Nat R Nat} {stamp E : Nat}
    (ready : ControlPackets.Ready u 4 4 stamp E (Successor.genesis 4 E 2) RepeatedFence.votes)
    (actual : k = RecurringPublication.reportedPair u 4 E b r)
    (reach : Reachable HistoryA.hash [] k) (ack : Acked k 4 (E+2)) :
    RecurringPublication.Reported HistoryA.hash [] k 4 E 4 4 2 b r := by
  subst k
  have final := (ready.advance b).advance r
  refine ⟨reach, ⟨stamp, final⟩, ack, ?_, ?_⟩
  · unfold history
    rw [show (RecurringPublication.reportedPair u 4 E b r).head = .hot 4 from final.hot]
    let m := ControlPackets.report u 4 E b RepeatedFence.votes
    change (if 4 = 4 ∧ (E+1) = m.wlen 4 + 1 then r else m.log 4 (E+1)) = b
    have tip : m.wlen 4 = (E+1) := (ready.advance b).tip
    rw [tip, ite_eq_right (show ¬ (4 = 4 ∧ E+1 = E+1+1) by omega)]
    exact ready.slot b
  · unfold history
    rw [show (RecurringPublication.reportedPair u 4 E b r).head = .hot 4 from final.hot]
    exact (ready.advance b).slot r

set_option maxHeartbeats 2000000 in
/-- Route the issued ballot against the partition produced by the actual
fence. The roster and owner belong to this opening, before any append. -/
theorem seat {E : Nat} (pair : RecurringPublication.Reported HistoryA.hash [] k 4 E 4 4 2 b r)
    (wf : WriterFaithfulTenure k) (current : wf.epochOf 4 = 4) (keys : wf.writerKey = id)
    (free : FiniteRenewal.Free k 5 5 5) (slots : Nat)
    (issued : emitted s action = [⟨db, issuer, .claim 5 .none proposal⟩])
    (turn : SuccessorClaim.Turn) (delivery : SuccessorClaim.Delivery)
    (observed : SuccessorClaim.Observed turn 4 5 5)
    (route : delivery db 5 5 turn.nonce = some proposal) :
    let u := HotPublication.nextState k 4 5 5 (E+2) slots 5 5
    FiniteRenewal.Fifth HistoryA.hash [] k u (E+2) slots wf ∧
    SuccessorClaim.Won u turn delivery (emitted s action) 5 5 5 db issuer .none 5 (E+2) proposal := by
  intro u
  have fifth := FiniteRenewal.openFifth HistoryA.inj pair wf current free slots
  obtain ⟨next, line, opener, _⟩ := fifth.tenure
  have key : next.writerKey 5 = 5 := by rw [line.extends.sameWriterKey, keys] <;> rfl
  have won := (SuccessorClaim.refine_issued fifth.opened HistoryA.inj
    (fifth.steps.reachable pair.reached) next opener issued turn delivery observed
    (by rw [key]; exact route)).2
  rw [key] at won
  exact ⟨fifth, won⟩

/-- Fix the seal before choosing a continuation. The two records come
from the reported predecessor of this opening, even after another fence. -/
theorem sealedPair {E slots : Nat} {u : Sys Nat Nat R Nat} {wf : WriterFaithfulTenure k}
    (pair : RecurringPublication.Reported HistoryA.hash [] k 4 E 4 4 2 b r)
    (fifth : FiniteRenewal.Fifth HistoryA.hash [] k u (E+2) slots wf) :
    ∃ sr, u.sealed 4 = some sr ∧ sr.E = E+2 ∧
      ∀ z, Steps HistoryA.hash [] u z → z.sealed 4 = some sr ∧
        (∀ p, Committed z 4 p ↔ p ≤ E+2) ∧
        history z (E+1) = b ∧ history z (E+2) = r := by
  obtain ⟨sr, found, tip⟩ := fifth.«seal»
  refine ⟨sr, found, tip, fun z path => ?_⟩
  obtain ⟨ceiling, _, same, _⟩ := fifth.retained z path
  refine ⟨steps_keeps_seal HistoryA.inj (fifth.steps.reachable pair.reached) path found,
    ceiling, ?_⟩
  exact ⟨(same (E+1) (by omega) (by omega)).trans pair.boundaryAt,
    (same (E+2) (by omega) (by omega)).trans pair.dataAt⟩

/-- At the identical installed ledger a legal creation changes the read
and removes eligibility to create again. Even the positive case needs
the object's own reservation and the absence of a deletion grant. -/
theorem createSplit {store : Store} {key : ObjectKey} {l : Ledger} (bytes : ByteArray)
    (stored : store.ledgers key.incarnation = some (WriterOpening.advance l 5))
    (born : l.image.born (.obj key)) (safe : ¬ l.image.granted (.obj key))
    (empty : store.objects key = none) :
    ∃ after, Store.Next store (.put key bytes true) after ∧ after.ledgers = store.ledgers ∧
      Store.Next store (.read key none) store ∧ Store.Next after (.read key (some bytes)) after ∧
      ∀ more, ¬ Store.Next after (.put key bytes true) more := by
  let after := { store with objects := update store.objects key (some bytes) }
  have written : after.objects key = some bytes := update_at _ _ _
  refine ⟨after, .create bytes stored born safe empty, rfl, ?_, ?_, ?_⟩
  · have read := Store.Next.read store key
    rw [empty] at read
    exact read
  · have read := Store.Next.read after key
    rw [written] at read
    exact read
  · intro more again
    cases again
    exact (Option.some_ne_none _) (written.symm.trans (by assumption))

end RTDB.System.Multi.SuccessorInstallation
