import RTDB.Log.Contract
import Logkeeper.Composition
import RTDB.System.Multi.PacketReceipt
import RTDB.System.Multi.RecoveredRetry
import RTDB.Core.EmbeddedSnapshot
import RTDB.Read.FrozenHistory
import RTDB.System.Multi.SurvivingCheckpoint

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage.SnapshotComparison

open RTDB.Core.Resolve
open RTDB.Core.EmbeddedSnapshot (Body Recorded Family retry ofTx decodeReceipt encodeReceipt retry_clear)

noncomputable section

variable {A : Type} {units : List Core.Digest}

/-- The receipt projection at an already selected principal and key.
The two readers need only agree on comparison with this one original. -/
theorem observe_iff (d : Directory A) (request original : Retained.Request)
    (pos : Core.Pos) (time : Core.Time) (body : Body A) (presented : Core.Digest)
    (duration : Nat) (same : request.slot = original.slot)
    (row : d.lookup original.slot =
      some ⟨pos, time, some ⟨original, body.recorded.decision, units⟩⟩)
    (live : Retained.reached d.floor original.slot.horizon = false)
    (kept : Retained.lapsed d.floor original.slot time duration = false) :
    d.observe (.retry request) duration true true =
      retry [] presented (decodeReceipt (encodeReceipt [] (.comparable pos body))) ↔
      (presented = body.fingerprint ↔ request = original) := by
  rw [retry_clear]
  by_cases fp : presented = body.fingerprint <;> by_cases req : request = original <;>
    simp [Directory.observe, annotate, Retained.observe, Retained.Query.slot, same,
      live, row, kept, Retained.compareBody, fp, req]

/-- Passing the same occupied comparison to a ready turn consumes no grant.
A pending join or unready predecessor is outside this comparison. -/
theorem retry_iff (d : Directory A) (t : Retained.Turn A) (original : Retained.Request)
    (pos : Core.Pos) (time : Core.Time) (body : Body A) (presented : Core.Digest)
    (same : t.request.slot = original.slot)
    (row : d.lookup original.slot =
      some ⟨pos, time, some ⟨original, body.recorded.decision, units⟩⟩)
    (live : Retained.reached d.floor original.slot.horizon = false)
    (kept : Retained.lapsed d.floor original.slot time t.retention = false)
    (free : t.pending.any (Retained.joins t.request.slot) = false)
    (ready : t.ready d.resumeState = true) :
    Retained.judge d.resumeState t =
      .answer (retry [] presented (decodeReceipt (encodeReceipt [] (.comparable pos body)))) ↔
      (presented = body.fingerprint ↔ t.request = original) := by
  have hit : d.lookup t.request.slot =
      some ⟨pos, time, some ⟨original, body.recorded.decision, units⟩⟩ := by rw [same, row]
  rw [d.occupied_judge t _ hit, retry_clear]
  rw [free, ready, same, live, kept]
  by_cases fp : presented = body.fingerprint <;> by_cases req : t.request = original <;>
    simp [fp, req]

open Multi.Record.ExampleA
open RTDB.Log.RootStore (receive receive_written syncWrites)

def source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer

abbrev Survivor := Surviving Multi.Record.ExampleA.row source (front Command) (back Command)

def key42 : Core.EmbeddedSnapshot.Key := ⟨HistoryA.digest 55, [2], none⟩

def unpinned : Read.FrozenHistory.Pins := { floor := 40, head := 46, holds := [] }

/-- The standalone owner projects the live ordered prefix before encoding.
All five decisions here are ordinary applications without fold dependencies.
The fingerprint function belongs only to the producer and the presenter. -/
def capture (fingerprint : Retained.Request → Core.Digest) : Core.EmbeddedSnapshot.Cut Nat Unit Unit :=
  let live := Retained.project (events [front Command, back Command])
  let rows : Core.EmbeddedSnapshot.Directory Nat := fun k => do
    let row ← live.rows ⟨none, none, some k.principal, false, k.ticket, k.horizon⟩
    match row.body with
    | none => return .redacted row.pos
    | some tx => ofTx (fingerprint tx.request) tx
  ⟨unpinned.frozenFloor, live.floor, rows, [], ⟨none, 0, none, none, []⟩⟩

def embedded (family : Family) (fingerprint : Retained.Request → Core.Digest) :=
  ((Core.EmbeddedSnapshot.encode family (capture fingerprint)).map Core.EmbeddedSnapshot.restore).bind
    (fun cut => cut.receipts key42)

def body42 (fp : Core.Digest) : Body Nat := ⟨fp, .applied 42, [], [], false, 0⟩

def nextInput := intake 2 47 46 46 220 221 222 [effect 10]

/-- Receiver inputs after header authentication. -/
def reopen (disk : Token Nat → Option (Pages Nat)) (h : Header (Token Nat))
    (suffix : List (Packet Nat)) : Option (Material × Directory Nat) :=
  (receive disk h.catalog h.catalog).bind fun received =>
    resumePage source.basis source.openFrame source.codec (advance source) linkedA 3 6
      (decodePages received h.owed) suffix

/-- The producer writes at the catalog's own digest. The successful
object barrier is separate from the keeper WAL and the root publication. -/
def install (w : Survivor) (suffix : List (Packet Nat)) : Option (Material × Directory Nat) :=
  let pages := writePages (initialA (front Command))
  let disk := syncWrites (fun _ => none) [(w.store.digest pages, pages)] 1
  reopen disk w.read.fetched.bytes suffix

theorem transferred (w : Survivor) :
    install w w.cold.suffix = some (emptyMaterial, w.rows) ∧
    install w [Multi.Record.ExampleA.row 4] = none := by
  obtain ⟨headerEq, pagesEq, _⟩ := w.publication.toProtected.selected w.binding w.read
  have key : w.read.fetched.bytes.catalog =
      w.store.digest (writePages (initialA (front Command))) := congrArg Header.catalog headerEq
  unfold install reopen
  simp only [key, syncWrites, List.take_succ_cons, List.take_zero, List.foldl_cons,
    List.foldl_nil, receive_written]
  rw [← pagesEq]
  exact ⟨w.cold_resume, w.interruptions.1⟩

/-- Derive the installed slot from the successful joint replay. The full
fold is used only in the agreement proof, never by the cold reader. -/
theorem installed42 (w : Survivor) :
    w.rows.lookup (req 2).slot = some ⟨42, 100, some ⟨req 2, .applied 42, []⟩⟩ := by
  have replayed : full source [front Command, back Command] = some (emptyMaterial, w.rows) :=
    (w.publication.replay_from (xs := [front Command]) (m := emptyMaterial)
      w.binding w.read w.prior w.folded w.page).2.2.symm.trans w.resumed
  unfold full at replayed
  exact ReceiptReplay.installed_row (front := []) (tx := issued 2 42 100 90)
    (back := [.tx (issued 3 43 120 90), .tx (issued 4 44 160 150),
      .tx (issued 5 45 200 190), .tx (issued 6 46 220 190)]) replayed rfl ⟨rfl, rfl⟩

theorem embedded42 (fingerprint : Retained.Request → Core.Digest) :
    embedded (.standalone []) fingerprint =
      some (decodeReceipt (encodeReceipt [] (.comparable 42 (body42 (fingerprint (req 2)))))) ∧
    embedded .linked fingerprint = none := ⟨rfl, rfl⟩

/-- A grant proposed after head 46 still returns the receipt for grant 42.
The application carried a put, and the proposed retry carries it again. -/
theorem common_retry (fingerprint : Retained.Request → Core.Digest) :
    (firstInput (.notBefore 90)).bind (fun i => i.append? (Retained.project [])) =
      some (issued 2 42 100 90) ∧
    (firstInput (.notBefore 90)).map Multi.Record.Input.selected = some [effect 10] ∧
    ∃ w : Survivor,
      install w w.cold.suffix = some (emptyMaterial, w.rows) ∧
      w.rows.lookup (req 2).slot = some ⟨42, 100, some ⟨req 2, .applied 42, []⟩⟩ ∧
      (embedded (.standalone []) fingerprint).map (retry [] (fingerprint (req 2))) = some (.original 42 (.applied 42)) ∧
      (install w w.cold.suffix).map (fun p =>
        p.2.observe (.retry (req 2)) 3600 true true) =
          (embedded (.standalone []) fingerprint).map (retry [] (fingerprint (req 2))) ∧
      (install w w.cold.suffix).map (fun p => Retained.judge p.2.resumeState nextInput.turn) =
        (embedded (.standalone []) fingerprint).map (fun r => .answer (retry [] (fingerprint (req 2)) r)) ∧
      nextInput.append? w.rows.resumeState = none := by
  obtain ⟨w⟩ := recovered_example.surviving
  have hit := installed42 w
  have head : w.rows.resumeState.lastTx = some (46, 220) :=
    (w.first_turn (fun _ => nextInput.turn)).1
  have ready : nextInput.turn.ready w.rows.resumeState = true := by
    unfold Retained.Turn.ready
    rw [head] <;> rfl
  have floor : w.rows.floor = none := by rw [w.installed.2] <;> rfl
  have kept : Retained.lapsed w.rows.floor (req 2).slot 100 3600 = false := by rw [floor] <;> rfl
  have live : Retained.reached w.rows.floor (req 2).slot.horizon = false := by rw [floor] <;> rfl
  let fp := fingerprint (req 2)
  have lookup := (observe_iff w.rows (req 2) (req 2) 42 100 (body42 fp) fp 3600
    rfl hit live kept).mpr (by simp [body42])
  have verdict := (retry_iff w.rows nextInput.turn (req 2) 42 100 (body42 fp) fp
    rfl hit live (by rw [floor]; rfl) rfl ready).mpr (by simp [body42, nextInput, intake])
  refine ⟨first_window.1, rfl, w, (transferred w).1, hit, ?_, ?_, ?_, ?_⟩
  · rw [(embedded42 fingerprint).1, Option.map_some, retry_clear]
    simp [body42, Recorded.decision]
  · rw [(transferred w).1, (embedded42 fingerprint).1]
    exact congrArg some lookup
  · rw [(transferred w).1, (embedded42 fingerprint).1]
    exact congrArg some verdict
  · exact w.rows.occupied_no_append nextInput _ hit

/-- The standalone export can fail on the same live receipt, or the
replica can stop before the target despite a successful standalone export.
A later witnessed floor changes retry independently of status. -/
theorem boundaries (w : Survivor) (fingerprint : Retained.Request → Core.Digest) :
    let later := w.rows.step (.floor 3700)
    let changed := { nextInput.turn with request := { req 2 with canonical := [9] } }
    embedded .linked fingerprint = none ∧
    install w w.cold.suffix = some (emptyMaterial, w.rows) ∧
    install w [Multi.Record.ExampleA.row 4] = none ∧
    (embedded (.standalone []) fingerprint).map (retry [] (fingerprint (req 2))) = some (.original 42 (.applied 42)) ∧
    Retained.judge w.rows.resumeState changed = .answer .conflict ∧
    later.observe (.status (req 2).slot) 3600 true true = .original 42 (.applied 42) ∧
    later.observe (.retry (req 2)) 3600 true true = .expired := by
  intro later changed
  refine ⟨(embedded42 fingerprint).2, (transferred w).1, (transferred w).2, ?_, ?_, ?_, ?_⟩
  · rw [(embedded42 fingerprint).1, Option.map_some, retry_clear]
    simp [body42, Recorded.decision]
  · exact (w.first_turn (fun _ => changed)).2
  · unfold later
    rw [w.installed.2] <;> rfl
  · unfold later
    rw [w.installed.2] <;> rfl

/-- The embedded probe checks the identity horizon. The replicated
retention rule also times out a principal-scoped row with no horizon.
Even before that divergence, a changed request needs a changed fingerprint. -/
theorem comparison_limits (w : Survivor) (fingerprint : Retained.Request → Core.Digest) :
    let changed := { req 2 with canonical := [9] }
    let frame := Core.EmbeddedSnapshot.encode (.standalone []) (capture fingerprint)
    let query := fun (lower : Option Core.Time) (wanted : Core.Digest) => frame.map fun f =>
      Core.EmbeddedSnapshot.probe (Core.EmbeddedSnapshot.restore f).receipts key42 lower [] wanted
    (query none (fingerprint changed) =
      some (w.rows.observe (.retry changed) 3600 true true) ↔
      fingerprint changed ≠ fingerprint (req 2)) ∧
    query (some 3700) (fingerprint (req 2)) = some (.original 42 (.applied 42)) ∧
    (w.rows.step (.floor 3700)).observe (.retry (req 2)) 3600 true true = .expired := by
  intro changed frame query
  have clear (lower : Option Core.Time) (wanted : Core.Digest) :
      query lower wanted = some (retry [] wanted
        (decodeReceipt (encodeReceipt [] (.comparable 42 (body42 (fingerprint (req 2))))))) := by
    cases lower <;> rfl
  have conflict : w.rows.observe (.retry changed) 3600 true true = .conflict := by
    rw [w.installed.2] <;> rfl
  refine ⟨?_, ?_, (boundaries w fingerprint).2.2.2.2.2.2⟩
  · rw [clear, conflict, retry_clear]
    by_cases same : fingerprint changed = fingerprint (req 2) <;> simp [same, body42]
  · rw [clear, retry_clear]
    simp [body42, Recorded.decision]

/-- Even with no holds, losing the historical cut of the decision
does not lose the retry. These are database versions, not WAL offsets. -/
theorem collected_history (w : Survivor) (fingerprint : Retained.Request → Core.Digest) (s : Read.FrozenHistory.Image)
    (pins : s.pins = unpinned) (intact : s.undone 42 = false)
    (ask : Read.FrozenHistory.Slice → List Nat → Nat) :
    w.rows.resumeState.lastTx = some (s.pins.head, 220) ∧
    s.freeze = s.reclaim [] ∧ s.read 42 ask ≠ s.freeze.read 42 ask ∧
    (embedded (.standalone []) fingerprint).map (retry [] (fingerprint (req 2))) =
      (install w w.cold.suffix).map (fun p => p.2.observe (.retry (req 2)) 3600 true true) := by
  refine ⟨?_, Read.FrozenHistory.same_capture s, ?_, ?_⟩
  · rw [pins]
    exact (w.first_turn (fun _ => nextInput.turn)).1
  · apply (Read.FrozenHistory.before_iff s (by rw [pins] <;> decide) 42 ask).mpr
    exact ⟨intact, by rw [pins] <;> decide, by rw [pins] <;> decide⟩
  · rw [(transferred w).1, (boundaries w fingerprint).2.2.2.1, w.installed.2] <;> rfl

open _root_.Logkeeper.Ideal.WalRestart _root_.Logkeeper.Keeper.DoubleBuffer

open ReceiptReplay (checkedOwner checked_sent)
open ReceiptReplay.FirstPacket (sent owners staged staged_sent)

/-- The joint packet has a different alphabet and chain from the frame
projection. Compare decoded pages, never the two chains. Both owner
sections are consumed before the claim and packet can produce a base. -/
theorem joint_base (w : Survivor) (fp : Retained.Request → Core.Digest)
    {ticket : Option (ReceiptReplay.Pair Nat Nat)}
    (read : ticket = some ((2, sent fp 2), (3, sent fp 3))) :
    ReceiptReplay.FirstPacket.install (Multi.Record.ExampleA.row 1) fp ticket =
      some (decodePages w.cold.pages w.cold.owed) := by
  have left : checkedOwner fp (sent fp 2).2 = some (issued 2 42 100 90) :=
    checked_sent fp (issued 2 42 100 90) (by decide) rfl
  have right : checkedOwner fp (sent fp 3).2 = some (issued 3 43 120 90) :=
    checked_sent fp (issued 3 43 120 90) (by decide) rfl
  rw [read]
  change ((checkedOwner fp (sent fp 2).2).bind fun a =>
    (checkedOwner fp (sent fp 3).2).bind fun b =>
      resumePage HistoryA.basis HistoryA.openFrame (owners a b)
        (applyChunk 1 1 ⟨fun _ => none, []⟩) linkedA 0 3
        (emptyMaterial, directory (Retained.project []))
        [Multi.Record.ExampleA.row 1, Multi.Record.ExampleA.row 2, Multi.Record.ExampleA.row 3]) = _
  rw [left, right]
  exact (Surviving.birth_and_three (codec := Multi.Record.ExampleA.codec Command)
    (producer := Multi.Record.ExampleA.producer) w).1

/-- Pre-trim agreement only. Claim one is supplied separately. The surviving
reporter's pair supplies both remaining records of the early delivery.
No post-trim request for the old packet occurs in the installation. -/
theorem acknowledged_retry (fingerprint replica : Retained.Request → Core.Digest)
    (input : HistoryA.PacketInput (sent replica))
    (limit : (input.packet.body input.codec).length ≤ 268435456)
    (lost : Nat → Bool) (budget : HistoryA.genesis.members.countP lost ≤ 1) :
    ∃ w : Survivor, ∃ a ∈ HistoryA.reports (HistoryA.batch3 (sent replica)),
      lost a.keeper = false ∧
      let bytes := input.packet.body input.codec
      let b := HistoryA.batch3 (sent replica)
      let g := _root_.Logkeeper.Composition.Receipt.pairFlight
        (HistoryA.stamp b 1) (HistoryA.stamp b 2) (fun _ _ => bytes) a.keeper
      ∃ old, Positioned input.codec.writePacked g 24 (36 + bytes.length)
          (g.image input.codec 24) old ∧
        ∀ disk, PowerLoss old disk g.protectedEnd →
          let ticket := input.payload.reader.ticket input.codec disk 24
          let early := ReceiptReplay.FirstPacket.install (Multi.Record.ExampleA.row 1) replica ticket
          let recovered := early.bind fun base =>
            resumePage source.basis source.openFrame source.codec (advance source) linkedA
              3 6 base w.cold.suffix
          early = some (decodePages w.cold.pages w.cold.owed) ∧
          (staged ticket).map (fun body => body.retry (replica (req 2))) =
            (embedded (.standalone []) fingerprint).map (retry [] (fingerprint (req 2))) ∧
          recovered = install w w.cold.suffix ∧
          recovered.map (fun p => Retained.judge p.2.resumeState nextInput.turn) =
            (embedded (.standalone []) fingerprint).map (fun r => .answer (retry [] (fingerprint (req 2)) r)) ∧
          (embedded (.standalone []) fingerprint).map (retry [] (fingerprint (req 2))) =
            some (.original 42 (.applied 42)) := by
  obtain ⟨_, _, w, complete, _, answer, _, verdict, _⟩ := common_retry fingerprint
  obtain ⟨a, voted, live, _, _, _, old, placed, survives⟩ := input.surviving_pair limit lost budget
  refine ⟨w, a, voted, live, old, placed, ?_⟩
  intro disk crash ticket early recovered
  have read : ticket = some ((2, sent replica 2), (3, sent replica 3)) := (survives disk crash).2.1
  have base : early = some (decodePages w.cold.pages w.cold.owed) := joint_base w replica read
  have eq : recovered = install w w.cold.suffix := by
    unfold recovered
    rw [base, complete]
    exact w.cold_resume
  refine ⟨base, ?_, eq, ?_, answer⟩
  · rw [read, staged_sent, answer]
    simp [DurableOutcome.Body.retry, DurableOutcome.Body.compare, DurableOutcome.Body.ofTx, issued]
  · rw [eq]
    exact verdict

#print axioms joint_base
#print axioms acknowledged_retry
#print axioms comparison_limits
#print axioms collected_history
#print axioms boundaries
#print axioms observe_iff
#print axioms retry_iff
#print axioms transferred
#print axioms installed42
#print axioms common_retry

end
end RTDB.System.Multi.RecoveredImage.SnapshotComparison
