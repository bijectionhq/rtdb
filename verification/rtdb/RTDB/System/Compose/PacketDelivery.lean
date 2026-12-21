import RTDB.System.Compose.SuccessorAppend
import RTDB.System.Multi.HistoryA

set_option autoImplicit false

namespace RTDB.System.Compose.PacketDelivery

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition (SignedAcceptance)
open _root_.Logkeeper.WriterPipeline (observe)
open Multi.HistoryA (inj)
open Multi.HistoryA.Split

noncomputable section

variable {R : Type} (row : Nat → R)

/-- Indices into the newest-first fact list at the two writer reply actions.
A sample on a stuttering interval does not repeat the external event. -/
def replyIndex (t : Nat) : Option Nat :=
  if t = 9 ∨ t = 13 then some 0 else none

def Selected (t p : Nat) : Prop :=
  ∃ i, replyIndex t = some i ∧
    ((states row t).facts[i]?).map (fun f => (f.src, f.pos)) = some (.writer, p) ∧
    (states row t).head ≠ .done

theorem deliveryA : Selected row 9 2 := by
  have ev := evidence2 row
  refine ⟨0, rfl, ?_, by intro h; cases h⟩
  change some (fact2.src, fact2.pos) = some (.writer, 2)
  exact congrArg some (Prod.ext ev.factWriter ev.factEnd.symm)

theorem deliveryB : Selected row 13 3 := by
  have ev := evidence3 row
  refine ⟨0, rfl, ?_, by intro h; cases h⟩
  change some (fact3.src, fact3.pos) = some (.writer, 3)
  exact congrArg some (Prod.ext ev.factWriter ev.factEnd.symm)

/-- Compare the verified response with the encrypted input of this singleton
append through the installed log. No injectivity of the fixture's plain
Merkle projection is assumed. -/
private theorem pageSlot {t i : Nat} (page : Log.Logkeeper.VerifiedPage Multi.HistoryA.hash [] (states row t))
    (start : page.after = 0) (inside : i < page.records.length)
    (hot : (states row t).head = .hot 1)
    (stored : (states row t).log 1 (i + 1) = row (i + 1)) :
    page.records[i]? = some (row (i + 1)) := by
  have read := (Log.Logkeeper.page_record_committed inj
    ((line row).prefixAt t).rooted.syncTrace.reachable page i inside).1
  rw [start, Nat.zero_add, history, hot] at read
  rw [List.getElem?_eq_getElem inside]
  exact congrArg some (read.symm.trans stored)

theorem pageSlotA : (page2 row).records[1]? = some (row 2) :=
  pageSlot row (t := 9) (i := 1) (page2 row) rfl (Nat.lt_succ_self _) rfl
    ((evidence2 row).logMatchesEncrypted 0 (Nat.zero_lt_succ _))

theorem pageSlotB : (page3 row).records[2]? = some (row 3) :=
  pageSlot row (t := 13) (i := 2) (page3 row) rfl (Nat.lt_succ_self _) rfl
    ((evidence3 row).logMatchesEncrypted 0 (Nat.zero_lt_succ _))

/-- The later page authenticates both records. The earlier packet is still
in the fact list, but the selected reply now belongs to the second packet.
Dropping the writer receiver and losing the sender have distinct outcomes. -/
theorem laterRead (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    Reported2 row encode ∧ Reported3 row encode ∧
    (page3 row).records[1]? = some (row 2) ∧ (page3 row).records[2]? = some (row 3) ∧
    fact2 ∈ (states row 13).facts ∧ ¬ Selected row 13 2 ∧
    observe false (some .committed) = none ∧ observe true none = some .unknown := by
  have a := reported2 row encode
  obtain ⟨dropped, keptFact, _, _, _, b⟩ := lost_reply row encode
  refine ⟨a, b, ?_, pageSlotB row, keptFact, ?_, dropped, b.2.2.2.2.1⟩
  · have path := (line row).interval (show 9 ≤ 13 by decide)
    have kept := path.steps.keeps_written (S := 1) (p := 2)
      (g := Multi.HistoryA.genesis) rfl (Nat.le_refl _)
    exact pageSlot row (t := 13) (i := 1) (page3 row) rfl
      (show 1 < 3 by decide) rfl
      (kept.1.trans ((evidence2 row).logMatchesEncrypted 0 (Nat.zero_lt_succ _)))
  · rintro ⟨i, index, endpoint, _⟩
    change some 0 = some i at index
    cases index
    cases endpoint

theorem noResampling {t p : Nat} (selected : Selected row t p) : t = 9 ∨ t = 13 := by
  obtain ⟨i, index, _⟩ := selected
  by_cases event : t = 9 ∨ t = 13
  · exact event
  · rw [replyIndex, ite_eq_right event] at index
    contradiction

variable {V : Type} {backend : Backend V}

/-- A matching action has to come from the running boot. The transition
supplies both the prior write and the journal observation. The page alone
cannot create either permission. -/
theorem permitted (run : Run (machine backend)) (db : DatabaseId) (node : NodeId)
    (boot t epoch p : Nat) (replicas : DatabaseId → Database.Replica) (digest : Core.Digest)
    (action : run.action t = .replica db node (.reply (.readBack epoch p digest true)))
    (live : (run.state t).nodes node = .running boot replicas) :
    (epoch, digest) ∈ (replicas db).writes ∧
    (backend.journal (run.state t).log db).observed ⟨node, boot⟩ (.readBack epoch p digest true) := by
  have step : Next (run.state t) (run.action t) (run.state (t + 1)) := run.next t
  rw [action] at step
  generalize run.state (t + 1) = nextState at step
  cases step with
  | replica running allowed _ =>
    rw [live] at running
    cases running
    exact allowed

/-- This predicate has the shape consumed by the registered journal adapter. -/
def Acknowledged (run : Run (machine backend)) (db : DatabaseId) (t p : Nat) : Prop :=
  ∃ (node : NodeId) (command : Database.Command) (boot : Nat)
      (replicas : DatabaseId → Database.Replica),
    run.action t = .replica db node command ∧
    (run.state t).nodes node = .running boot replicas ∧
    Writer.Session.Effect.ack p ∈ command.effects (replicas db)

variable (slots : Nat → Database.Slot V) (f : Core.Framed V)
  (run : Run (machine backend)) (db : DatabaseId) (node : NodeId) (boot : Nat)
  (replicas : DatabaseId → Database.Replica)

/-- Restrict the comparison to a slot actually returned by the reader.
The command, including the identity bit, comes from the deployment run. -/
structure Receipt {t : Nat} (page : Log.Logkeeper.VerifiedPage Multi.HistoryA.hash [] (states slots t))
    (basis : Nat) : Prop where
  selected : Selected slots t (basis + 1)
  epoch : ((line slots).prefixAt t).tenure.epochOf 1 = 1
  retained : page.after ≤ basis
  returned : page.records[basis - page.after]? = some (some f)
  position : f.pos = basis + 1
  journal : (backend.journal (run.state t).log db).view.history[basis]? = some (some f)
  action : run.action t = .replica db node (SuccessorAppend.reply 1 basis f)
  live : (run.state t).nodes node = .running boot replicas
  issued : (1, f.stored.digest) ∈ (replicas db).writes
  observed : (backend.journal (run.state t).log db).observed ⟨node, boot⟩
    (.readBack 1 (basis + 1) f.stored.digest true)
  ack : Acknowledged run db t (basis + 1)

/-- At the log turn require the particular append, not just an equal digest
somewhere in the boot's writes. Fresh demand pins the submit turn and
the ballot allocator supplies an earlier claim by this same session. -/
theorem routed {t basis : Nat} {page : Log.Logkeeper.VerifiedPage Multi.HistoryA.hash [] (states slots t)}
    (receipt : Receipt slots f run db node boot replicas page basis)
    (submit proposal : Nat) (op : backend.Action)
    (before : submit + 1 < t)
    (fresh : Request.mk db ⟨node, boot⟩ (.append 1 f.pos proposal f.stored.digest) ∉
      (run.state submit).pending)
    (log : run.action (submit + 1) = .log op)
    (required : Request.mk db ⟨node, boot⟩ (.append 1 f.pos proposal f.stored.digest) ∈
      backend.requires (run.state (submit + 1)).log op (run.state (submit + 2)).log) :
    let request := SuccessorAppend.request db ⟨node, boot⟩ 1 basis proposal f
    request ∈ emitted (run.state submit) (run.action submit) ∧
    request ∈ (run.state (submit + 1)).pending ∧
    ∃ earlier < submit, earlier < t ∧ ∃ guard,
      Request.mk db ⟨node, boot⟩ (.claim 1 guard proposal) ∈
        emitted (run.state earlier) (run.action earlier) := by
  obtain ⟨issued, pending⟩ := adjacent_emission run submit fresh log required
  obtain ⟨earlier, prior, guard, claimed⟩ := append_follows_claim run issued
  rw [receipt.position] at issued pending
  exact ⟨issued, pending, earlier, prior, by omega, guard, claimed⟩

theorem shortPage {t basis : Nat} (page : Log.Logkeeper.VerifiedPage Multi.HistoryA.hash [] (states slots t))
    (short : page.after + page.records.length ≤ basis) :
    ¬ Receipt slots f run db node boot replicas page basis := by
  intro receipt
  have inside := (List.getElem?_eq_some_iff.mp receipt.returned).1
  omega

private theorem fromPage {t basis : Nat}
    (page : Log.Logkeeper.VerifiedPage Multi.HistoryA.hash [] (states slots t))
    (selected : Selected slots t (basis + 1))
    (epoch : ((line slots).prefixAt t).tenure.epochOf 1 = 1) (start : page.after = 0)
    (read : page.records[basis]? = some (slots (basis + 1)))
    (opened : slots (basis + 1) = some f)
    (action : run.action t = .replica db node (SuccessorAppend.reply 1 basis f))
    (live : (run.state t).nodes node = .running boot replicas)
    (phase : (replicas db).writer.phase = .writable 1 1)
    (applied : basis + 1 ≤ (replicas db).writer.applied)
    (position : f.pos = basis + 1)
    (journal : (backend.journal (run.state t).log db).view.history[basis]? = some (some f)) :
    Receipt slots f run db node boot replicas page basis := by
  obtain ⟨issued, observed⟩ := permitted run db node boot t 1 (basis + 1) replicas
    f.stored.digest action live
  refine ⟨selected, epoch, Nat.le_trans (Nat.le_of_eq start) (Nat.zero_le _), ?_, position, journal,
    action, live, issued, observed, node, SuccessorAppend.reply 1 basis f, boot, replicas, action, live, ?_⟩
  · rw [start, Nat.sub_zero, read, opened]
  · rw [(SuccessorAppend.readback (replicas db) 1 1 basis f phase).1, ite_eq_left applied]
    exact List.mem_singleton.mpr rfl

theorem receiptA (opened : slots 2 = some f)
    (action : run.action 9 = .replica db node (SuccessorAppend.reply 1 1 f))
    (live : (run.state 9).nodes node = .running boot replicas)
    (phase : (replicas db).writer.phase = .writable 1 1)
    (applied : 2 ≤ (replicas db).writer.applied)
    (position : f.pos = 2)
    (journal : (backend.journal (run.state 9).log db).view.history[1]? = some (some f)) :
    (∀ encode, Reported2 slots encode) ∧ Receipt slots f run db node boot replicas (page2 slots) 1 :=
  ⟨reported2 slots, fromPage slots f run db node boot replicas (t := 9) (basis := 1)
    (page2 slots) (deliveryA slots) rfl rfl (pageSlotA slots) opened action live phase applied position journal⟩

theorem receiptB (opened : slots 3 = some f)
    (action : run.action 13 = .replica db node (SuccessorAppend.reply 1 2 f))
    (live : (run.state 13).nodes node = .running boot replicas)
    (phase : (replicas db).writer.phase = .writable 1 1)
    (applied : 3 ≤ (replicas db).writer.applied)
    (position : f.pos = 3)
    (journal : (backend.journal (run.state 13).log db).view.history[2]? = some (some f)) :
    (∀ encode, Reported3 slots encode) ∧ Receipt slots f run db node boot replicas (page3 slots) 2 :=
  ⟨reported3 slots, fromPage slots f run db node boot replicas (t := 13) (basis := 2)
    (page3 slots) (deliveryB slots) rfl rfl (pageSlotB slots) opened action live phase applied position journal⟩

end
end RTDB.System.Compose.PacketDelivery
