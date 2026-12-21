import RTDB.System.Multi.PacketCustody
import RTDB.System.Multi.RecoveredA
import RTDB.System.Multi.SuccessorRun
import RTDB.System.Multi.OrderedOutcome

set_option autoImplicit false

namespace RTDB.System.Multi.PacketCustody

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open RTDB.Core.Resolve
open RecoveredImage.ReceiptReplay DurableOutcome SuccessorRun

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {V S A : Type}

/-- HistoryA's symbolic plaintext roots are ordered leaf lists.
Only use this projection on authenticated packets with available openings.
In particular it is not an inverse for native commitments. -/
def fromSeals (seals : List (BatchSeal (List (Joint V S)))) : Option (List (Joint V S)) :=
  if seals.all (fun b => b.plainRoot.length == b.last - b.previousLast) then
    _root_.Logkeeper.RecoveredPrefix.select 6 seals (seals.reverse.flatMap BatchSeal.plainRoot)
  else none

theorem birth_input (row : Nat → Joint V S) :
    fromSeals (HistoryA.packets row) = some (HistoryA.birthPage row).records := by
  exact (RecoveredA.recoverSix row).1

/-- Read the verified page, without projecting any plaintext from a
digest. Its cut and returned members agree with the original sends. -/
theorem page_input (row : Nat → Joint V S) {F : Nat → Bool} {n : Nat}
    (cert : Cert (PriorWriter.fenced row) 1 F n)
    (page : Log.Logkeeper.VerifiedPage HistoryA.hash [] (PriorWriter.fenced row))
    (birth : page.after = 0) (covered : n ≤ page.records.length) :
    _root_.Logkeeper.RecoveredPrefix.select n (HistoryA.packets row) page.records =
      fromSeals (HistoryA.packets row) := by
  rw [birth_input]
  exact RecoveredA.unique row cert page birth covered

/-- Concatenation alone would hide moving the first grant into the
claim packet. Both the total count and the order remain unchanged. -/
theorem shifted (row : Nat → Joint V S) :
    let seals := [HistoryA.batch6 row, { HistoryA.batch3 row with plainRoot := [row 3] },
      { HistoryA.batch1 row with plainRoot := [row 1, row 2] }]
    seals.reverse.flatMap BatchSeal.plainRoot = (HistoryA.birthPage row).records ∧
      fromSeals seals = none := ⟨rfl, rfl⟩

theorem fenced_at (row : Nat → Joint V S) {ys}
    (opened : (fromSeals (HistoryA.packets row)).bind firstBoot = some ys)
    {p : Nat} (lo : 0 < p) (hi : p ≤ 6) :
    SegmentOpenable (PriorWriter.fenced row) 1 p ∧
      ∃ f s, ys[p - 1]? = some (f, s) ∧ f.pos = p ∧ row p = (some f, s) ∧
        ∃ seal, PacketRun.Holds (HistoryA.packets row) p seal ∧
          seal.plainRoot[p - seal.previousLast - 1]? = some (some f, s) ∧
          ∀ other, PacketRun.Holds (HistoryA.packets row) p other → seal = other := by
  rw [birth_input] at opened
  obtain ⟨_, _, _, _, available⟩ := RecoveredA.member row lo hi
  exact ⟨available, firstBoot_at row rfl opened lo hi⟩

theorem tail_input (row : Nat → Joint V S) (boundary b : Joint V S) :
    (batchBoundary row boundary).plainRoot ++ (batchB row boundary b).plainRoot =
      [boundary, b] := rfl

theorem stream (row : Nat → Joint V S) (boundary b : Joint V S) :
    (fromSeals (HistoryA.packets row)).map (fun xs =>
      xs ++ ((batchBoundary row boundary).plainRoot ++ (batchB row boundary b).plainRoot)) =
      some ((List.range 8).map (fun i => history (throughB row boundary b) (i + 1))) := by
  simp only [birth_input, tail_input, SuccessorRun.records, Option.map_some]

/-- The two outer packets and the protected reader ticket are the only
inputs. No copy of the middle packet is taken from the page. -/
def receive (first last : List (Joint V S))
    (ticket : Option ((Nat × Joint V S) × (Nat × Joint V S))) : Option (List (Joint V S)) :=
  match first, last, ticket with
  | [a], [d, e, f], some ((2, b), (3, c)) => some [a, b, c, d, e, f]
  | _, _, _ => none

open _root_.Logkeeper.Keeper.DoubleBuffer _root_.Logkeeper.Ideal.WalRestart
  _root_.Logkeeper.Composition in
/-- The history appears only in agreement. The two slices are from the
verified read at the fence. The pair is from one surviving voter's disk.
The later observation includes the control and the attested B member. -/
theorem inherited_input (row : Nat → Joint V S) (boundary b : Joint V S)
    (page : Log.Logkeeper.VerifiedPage HistoryA.hash [] (PriorWriter.fenced row))
    (birth : page.after = 0) (covered : 6 ≤ page.records.length)
    (input : HistoryA.PacketInput row)
    (limit : (input.packet.body input.codec).length ≤ 268435456)
    (lost : Nat → Bool) (budget : HistoryA.genesis.members.countP lost ≤ 1) :
    ∃ xs, _root_.Logkeeper.RecoveredPrefix.select 6 (HistoryA.packets row) page.records = some xs ∧
      xs = (HistoryA.birthPage row).records ∧
      (∀ i, i < 6 → xs[i]? = some (history (throughB row boundary b) (i + 1))) ∧
      (attestedB row boundary b).WriterAttested HistoryA.hash [] (throughB row boundary b) 2 ∧
      (batchBoundary row boundary).plainRoot ++ (attestedB row boundary b).plainRoot =
        [boundary, b] ∧
      ∃ a ∈ HistoryA.reports (HistoryA.batch3 row), lost a.keeper = false ∧
        let bytes := input.packet.body input.codec
        let seal := HistoryA.batch3 row
        let g := Receipt.pairFlight (HistoryA.stamp seal 1) (HistoryA.stamp seal 2)
          (fun _ _ => bytes) a.keeper
        ∃ old, Positioned input.codec.writePacked g 24 (36 + bytes.length)
            (g.image input.codec 24) old ∧
          ∀ disk, PowerLoss old disk g.protectedEnd →
            receive (xs.take 1) (xs.drop 3) (input.payload.reader.ticket input.codec disk 24) =
              some xs := by
  obtain ⟨_, xs, selected, same, _, actual⟩ := RecoveredA.inherited row page birth covered
    ((boundary_steps row boundary).trans (append_steps row boundary b))
  obtain ⟨a, voted, live, _, _, _, old, placed, survives⟩ :=
    input.surviving_pair limit lost budget
  refine ⟨xs, selected, same, fun i h => (actual i h).1,
    (attestation row boundary b).2.2, rfl, a, voted, live, old, placed, ?_⟩
  intro disk power
  rw [(survives disk power).2.1, same] <;> rfl

/-- Use the actual successor partition. The control is outside the
data seal and occupies a different physical position. -/
theorem successor_at (row : Nat → Joint V S) (boundary b : Joint V S) :
    let seals := [batchB row boundary b, batchBoundary row boundary]
    Committed (throughB row boundary b) 2 8 ∧
      (throughB row boundary b).log 2 7 = boundary ∧
      (throughB row boundary b).log 2 8 = b ∧
      (batchB row boundary b).plainRoot = [b] ∧
      (∀ seal, PacketRun.Holds seals 7 seal ↔ seal = batchBoundary row boundary) ∧
      (∀ seal, PacketRun.Holds seals 8 seal ↔ seal = batchB row boundary b) := by
  have run := live_run row boundary b
  refine ⟨committed row boundary b, rfl, rfl, rfl, ?_, ?_⟩
  · have held : PacketRun.Holds [batchB row boundary b, batchBoundary row boundary] 7
        (batchBoundary row boundary) :=
      ⟨List.mem_cons_of_mem _ List.mem_cons_self, show 6 < 7 by decide, Nat.le_refl _⟩
    obtain ⟨_, _, unique⟩ := run.cover (p := 7) (by decide) (by decide)
    intro seal
    exact ⟨fun h => (unique seal h).symm.trans (unique _ held), fun h => h.symm ▸ held⟩
  · have held : PacketRun.Holds [batchB row boundary b, batchBoundary row boundary] 8
        (batchB row boundary b) :=
      ⟨List.mem_cons_self, show 7 < 8 by decide, Nat.le_refl _⟩
    obtain ⟨_, _, unique⟩ := run.cover (p := 8) (by decide) (by decide)
    intro seal
    exact ⟨fun h => (unique seal h).symm.trans (unique _ held), fun h => h.symm ▸ held⟩

/-- The checkpoint consumer gets exactly the selected operations with
the decoded outcome. The prior and input belong only to agreement. -/
def readTail (fp : Retained.Request → Core.Digest) (key : Retained.Slot → Core.RetryKey)
    (basis : StreamBasis) (xs : List (Member V A)) :
    Option (Retained.Tx A × List (Core.Op V)) := do
  let (_, f, owner) ← successor xs
  OrderedOutcome.read fp key basis f (some owner)

theorem read_after_boundary (row : Nat → Member V A)
    (fp : Retained.Request → Core.Digest) (key : Retained.Slot → Core.RetryKey)
    (basis : StreamBasis) (control f : Core.Framed V) (d : RecoveredImage.Directory A)
    (i : Record.Input V A) (tx : Retained.Tx A) {b : Core.Batch V}
    (made : i.append? d.resumeState = some tx)
    (scope : directSlot tx.request.slot = true)
    (seven : control.pos = 7) (eight : f.pos = 8)
    (version : basis.version f.pos = some tx.pos) (batch : f.stored.entry = .batch b)
    (time : b.t = tx.time) (identity : b.key = some (key tx.request.slot))
    (effects : b.ops = i.selected) (arm : Record.application tx.decision i.selected = true) :
    let boundary : Member V A := (some control, none)
    let data : Member V A := (some f, OrderedOutcome.section fp d.resumeState i)
    let xs := (batchBoundary row boundary).plainRoot ++ (batchB row boundary data).plainRoot
    Committed (throughB row boundary data) 2 8 ∧ d.permits (.tx tx) ∧
      readTail fp key basis xs = some (tx, i.selected) ∧
      (readTail fp key basis xs).map (fun pair =>
        ((d.step (.tx pair.1)).lookup pair.1.request.slot, pair.2)) =
          some (some ⟨tx.pos, tx.time, some ⟨tx.request, tx.decision, tx.units⟩⟩, i.selected) := by
  intro boundary data xs
  have ordered := OrderedOutcome.judged made
  have permit := (OrderedOutcome.installed fp key basis f d i tx made scope
    version batch time identity effects arm []).1
  have read := OrderedOutcome.read_sent fp key basis f d.resumeState i tx ordered scope
    version batch time identity effects arm
  have sent := OrderedOutcome.sent fp d.resumeState i tx ordered
  rw [sent] at read
  have decoded : readTail fp key basis xs = some (tx, i.selected) := by
    unfold xs
    rw [tail_input]
    simpa [boundary, data, readTail, sent, successor, seven, eight] using read
  refine ⟨(successor_at row boundary data).1, permit, decoded, ?_⟩
  rw [decoded]
  exact congrArg (fun hit => some (hit, i.selected)) (grant_row permit [])

end

end RTDB.System.Multi.PacketCustody
