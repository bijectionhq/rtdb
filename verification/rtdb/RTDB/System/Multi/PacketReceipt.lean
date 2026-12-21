import RTDB.System.Multi.ReceiptReplay
import RTDB.System.Multi.DurableOutcome

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage.ReceiptReplay

open RTDB.Core.Resolve
open RTDB.System.Multi.DurableOutcome

noncomputable section

/-- The two projections must be opened from the same authenticated member.
An ordinary WAL packet can carry an adapter transaction.
The logical frame alone cannot supply its outcome section. -/
abbrev Member (V A : Type) := Packet V × Option (DurableOutcome.RecordFields A)
abbrev Pair (V A : Type) := (Nat × Member V A) × (Nat × Member V A)

variable {A : Type}

/-- The native guard vector stays in the answer, without a Submit frame.
The plain path takes its fingerprint from the record. Agreement with the
requested comparison is a producer obligation, separate from parsing. -/
def plainRow (d : Directory Plain) (record : RecordFields Plain) : Option (Directory Plain) :=
  (decodePlainRecord aligned record).map fun result => d.step (.tx result.1)

theorem plain_installed (d : Directory Plain) (tx : Retained.Tx Plain)
    (answer : Plain) (fp : Core.Digest) (matchesAnswer : tx.decision = answer.decision)
    (ordered : tx.admittedAt ≤ tx.time) (fresh : d.permits (.tx tx)) :
    let record := encodePlainRecord tx answer fp none
    ∃ out, plainRow d record = some out ∧
      out.lookup tx.request.slot =
        some ⟨tx.pos, tx.time, some ⟨tx.request, tx.decision, tx.units⟩⟩ ∧
      (plainStage record).bind (readPlainStored aligned tx.request.slot) =
        some (Body.ofTx tx fp none none) := by
  dsimp only
  refine ⟨d.step (.tx tx), ?_, grant_row fresh [], plain_recovered tx answer fp matchesAnswer ordered⟩
  unfold plainRow
  rw [plain_record tx answer fp matchesAnswer ordered] <;> rfl

def directSlot (k : Retained.Slot) : Bool :=
  k.namespace.isNone && k.principal.isSome && !k.publication

def checkedOwner (fp : Retained.Request → Core.Digest)
    (section? : Option (DurableOutcome.RecordFields A)) : Option (Retained.Tx A) := do
  let record ← section?
  let (tx, stored, _) ← DurableOutcome.decodeRecord aligned record
  if stored = fp tx.request ∧ directSlot tx.request.slot then some tx else none

theorem checked_sent (fp : Retained.Request → Core.Digest) (tx : Retained.Tx A)
    (ordered : tx.admittedAt ≤ tx.time) (scope : directSlot tx.request.slot = true) :
    checkedOwner fp (some (encodeRecord tx (fp tx.request) none)) = some tx := by
  simp [checkedOwner, aligned_record tx (fp tx.request) ordered, scope]

theorem wrong_comparison (fp : Retained.Request → Core.Digest) (tx : Retained.Tx A)
    (ordered : tx.admittedAt ≤ tx.time) (stored : Core.Digest) (wrong : stored ≠ fp tx.request) :
    checkedOwner fp (some (encodeRecord tx stored none)) = none := by
  simp [checkedOwner, aligned_record tx stored ordered, wrong]

/-- Compare the typed StoredReceipt projection with the installed symbolic row.
The empty historical annotation is erased by encodeStored.
This models a direct Submit without publication intent or extensions.
It is a projection from symbolic rows, never an inverse for stored bytes. -/
def directBody (fp : Retained.Request → Core.Digest) (d : Directory A) (k : Retained.Slot) :
    Option (Body A) := do
  let r ← (annotate d (Retained.project [])).rows k
  let t ← r.body
  readStored aligned k r.pos r.time (encodeStored t (fp t.request) none none)

theorem direct_readback (fp : Retained.Request → Core.Digest) (d : Directory A)
    (tx : Retained.Tx A)
    (hit : d.lookup tx.request.slot =
      some ⟨tx.pos, tx.time, some ⟨tx.request, tx.decision, tx.units⟩⟩) :
    directBody fp d tx.request.slot = some (Body.ofTx tx (fp tx.request) none none) := by
  simp only [directBody, annotate, hit]
  exact stored_roundtrip tx (fp tx.request) none none aligned rfl rfl

namespace FirstPacket

open RTDB.System.Multi.Record.ExampleA

/-- Only the claim and two grants of this packet are in scope.
The claim has its own opening and no outcome.
The selected operations come from the linked frames. -/
def owners (left right : Retained.Tx Nat) : Multi.Record.Codec Nat Nat Command where
  decode _ f := match f.pos with
    | 1 => if f = entry 1 (.claim ⟨1, .writer⟩) then some (.control .noop) else none
    | 2 => some (.tx left)
    | 3 => some (.tx right)
    | _ => none

def install (claim : Packet Nat) (fp : Retained.Request → Core.Digest)
    (ticket : Option (Pair Nat Nat)) : Option (Material × Directory Nat) := do
  let ((2, left), (3, right)) ← ticket | none
  let a ← checkedOwner fp left.2
  let b ← checkedOwner fp right.2
  resumePage HistoryA.basis HistoryA.openFrame (owners a b)
    (applyChunk 1 1 ⟨fun _ => none, []⟩) linkedA 0 3
    (emptyMaterial, directory (Retained.project [])) [claim, left.1, right.1]

def sent (fp : Retained.Request → Core.Digest) (i : Nat) : Member Nat Nat :=
  (row i, match i with
    | 2 => some (encodeRecord (issued 2 42 100 90) (fp (req 2)) none)
    | 3 => some (encodeRecord (issued 3 43 120 90) (fp (req 3)) none)
    | _ => none)

variable (fp : Retained.Request → Core.Digest)

/-- Withholding either owner prevents installation, even with both frames. -/
theorem withheld (x : Member Nat Nat) :
    install (row 1) fp none = none ∧
    install (row 1) fp (some ((2, (row 2, none)), (3, x))) = none ∧
    install (row 1) fp (some ((2, x), (3, (row 3, none)))) = none := by
  refine ⟨rfl, rfl, ?_⟩
  cases h : checkedOwner fp x.2 <;> simp [install, h, show checkedOwner (A := Nat) fp none = none from rfl]

/-- Repeating the left ordinal cannot complete the packet. -/
theorem duplicate (x : Member Nat Nat) :
    install (row 1) fp (some ((2, x), (2, x))) = none := rfl

/-- The ticket equality is the reader result of PacketInput.surviving_pair.
Only this agreement statement mentions the sending history. -/
theorem packet_row {ticket : Option (Pair Nat Nat)}
    (received : ticket = some ((2, sent fp 2), (3, sent fp 3))) :
    ∃ out, install (row 1) fp ticket = some out ∧
      out.2.lookup (req 2).slot = some ⟨42, 100, some ⟨req 2, .applied 42, []⟩⟩ ∧
      out.2.lookup (req 3).slot = some ⟨43, 120, some ⟨req 3, .applied 43, []⟩⟩ := by
  have left : checkedOwner fp (sent fp 2).2 = some (issued 2 42 100 90) :=
    checked_sent fp (issued 2 42 100 90) (by decide) rfl
  have right : checkedOwner fp (sent fp 3).2 = some (issued 3 43 120 90) :=
    checked_sent fp (issued 3 43 120 90) (by decide) rfl
  rw [received]
  have restored : install (row 1) fp (some ((2, sent fp 2), (3, sent fp 3))) =
      replay (sourceA (owners (issued 2 42 100 90) (issued 3 43 120 90)) producer)
        (emptyMaterial, directory (Retained.project [])) [front Command] := by
    change ((checkedOwner fp (sent fp 2).2).bind fun a =>
      (checkedOwner fp (sent fp 3).2).bind fun b =>
        resumePage HistoryA.basis HistoryA.openFrame (owners a b)
          (applyChunk 1 1 ⟨fun _ => none, []⟩) linkedA 0 3
          (emptyMaterial, directory (Retained.project [])) [row 1, row 2, row 3]) = _
    rw [left, right] <;> rfl
  rw [restored]
  refine ⟨(emptyMaterial, (events [front Command]).foldl Directory.step
    (directory (Retained.project []))), rfl, ?_, ?_⟩
  · exact grant_row (d := directory (Retained.project [])) (tx := issued 2 42 100 90)
      ⟨rfl, rfl⟩ [.tx (issued 3 43 120 90)]
  · rfl

theorem packet_stored {ticket : Option (Pair Nat Nat)}
    (received : ticket = some ((2, sent fp 2), (3, sent fp 3))) :
    ∃ out, install (row 1) fp ticket = some out ∧
      directBody fp out.2 (req 2).slot =
        some (Body.ofTx (issued 2 42 100 90) (fp (req 2)) none none) := by
  obtain ⟨out, installed, hit, _⟩ := packet_row fp received
  exact ⟨out, installed, direct_readback fp out.2 (issued 2 42 100 90) hit⟩

/-- Compare the installed directory with staging the very same received
record. The latter sees neither the original turn nor the installed row. -/
def staged (ticket : Option (Pair Nat Nat)) : Option (Body Nat) := do
  let pair ← ticket
  let record ← pair.1.2.2
  let (tx, _, _) ← DurableOutcome.decodeRecord aligned record
  DurableOutcome.recover aligned tx.request.slot tx.pos tx.time record

theorem staged_sent :
    staged (some ((2, sent fp 2), (3, sent fp 3))) =
      some (Body.ofTx (issued 2 42 100 90) (fp (req 2)) none none) := by
  let tx := issued 2 42 100 90
  let record := encodeRecord tx (fp (req 2)) none
  change ((DurableOutcome.decodeRecord aligned record).bind fun result =>
    DurableOutcome.recover aligned result.1.request.slot result.1.pos result.1.time record) = _
  have ordered : tx.admittedAt ≤ tx.time := show (90 : Core.Time) ≤ 100 by decide
  rw [show DurableOutcome.decodeRecord aligned record = some (tx, fp (req 2), none) from
    aligned_record tx _ ordered]
  exact recover_record tx _ none aligned rfl rfl ordered

open _root_.Logkeeper.Keeper.DoubleBuffer _root_.Logkeeper.Ideal.WalRestart
  _root_.Logkeeper.Composition

/-- Take the reading of the surviving voter's own protected write.
The claim is supplied independently, before the indivisible packet.
An accessible file and a faithful joint payload opening remain external. -/
theorem surviving_rows (input : HistoryA.PacketInput (sent fp))
    (limit : (input.packet.body input.codec).length ≤ 268435456)
    (lost : Nat → Bool) (budget : HistoryA.genesis.members.countP lost ≤ 1)
    (claim : Packet Nat) (opened : claim = row 1) :
    ∃ a ∈ HistoryA.reports (HistoryA.batch3 (sent fp)), lost a.keeper = false ∧
      let bytes := input.packet.body input.codec
      let b := HistoryA.batch3 (sent fp)
      let g := Receipt.pairFlight (HistoryA.stamp b 1) (HistoryA.stamp b 2)
        (fun _ _ => bytes) a.keeper
      Receipt.ReportOrigin 1 bytes g a.keeper a.keeper true (fun k => (k,k)) a.keeper ∧
      ∃ old, Positioned input.codec.writePacked g 24 (36 + bytes.length)
          (g.image input.codec 24) old ∧
        ∀ disk, PowerLoss old disk g.protectedEnd →
          let ticket := input.payload.reader.ticket input.codec disk 24
          ∃ out, install claim fp ticket = some out ∧
            directBody fp out.2 (req 2).slot = staged ticket ∧
            (staged ticket).map (fun body => body.retry (fp (req 2))) =
              some (.original 42 (.applied 42)) := by
  obtain ⟨a, voted, live, report, _, _, old, placed, survives⟩ :=
    input.surviving_pair limit lost budget
  refine ⟨a, voted, live, report, old, placed, ?_⟩
  intro disk power ticket
  have read : ticket = some ((2, sent fp 2), (3, sent fp 3)) := (survives disk power).2.1
  obtain ⟨out, installed, body⟩ := packet_stored fp read
  subst claim
  refine ⟨out, installed, ?_, ?_⟩
  · rw [body, read, staged_sent]
  · rw [read, staged_sent]
    simp [Body.retry, Body.compare, Body.ofTx, issued]

#print axioms surviving_rows
#print axioms packet_stored
#print axioms withheld
#print axioms duplicate
#print axioms packet_row
#print axioms wrong_comparison
#print axioms plain_installed

end FirstPacket
end

end RTDB.System.Multi.RecoveredImage.ReceiptReplay
