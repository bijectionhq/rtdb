import RTDB.System.Multi.ControlOpening
import RTDB.System.Multi.ProducedSuffix

set_option autoImplicit false

namespace RTDB.System.Multi.NativeReplay

open NativeControl
open ProducedSuffix (Control)
open ControlOpening (Cold paired)
open RecoveredImage (linkedA Command)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

variable {V A : Type} (run : ProducedSuffix.Run (Slot V)) (e : Encoding V)

def owner : Owners V := run.owner

/-- Agreement only on the indicated occurrences.
The cold program has no argument for the writer, predecessor or delivery history. -/
def Opened (c : Cold V) (lo hi : Nat) : Prop :=
  c.db = run.input.db ∧ c.epoch = 2 ∧
  ∀ n, lo ≤ n → n ≤ hi → ∀ prev body f,
    owner run n = some (prev, body) → run.input.suffix n = some f →
      c.openEntry f = some (paired c.db c.epoch f body)

def Faithful (c : Cold V) := Opened run c 12 15
def Prior (c : Cold V) := Opened run c 9 11

private def Reads (reader : Record.Codec V A Command) (lo hi : Nat) : Prop :=
  ∀ n, lo ≤ n → n ≤ hi → ∀ prev body,
    owner run n = some (prev, body) →
    run.input.suffix n = some (frame e n prev body) →
    reader.read HistoryA.basis (frame e n prev body) = some (.control (n + 40) (effect body))

private theorem version (n : Nat) (bound : n ≤ 15) :
    HistoryA.basis.version n = some (n + 40) := by
  change (if n + 40 ≤ 18446744073709551615 then some (n + 40) else none) = _
  rw [if_pos (by omega)]

private theorem historical (lo hi : Nat) (last : hi ≤ 15) :
    Reads run e (recordCodec (A := A) e (owner run)) lo hi := by
  intro n _ upper prev body atSlot _
  have v := version n (Nat.le_trans upper last)
  rw [Record.Codec.read, show (frame e n prev body).pos = n from rfl, v]
  exact interpret e (owner run) n (n + 40) prev body atSlot

private theorem retained (c : Cold V) (lo hi : Nat) (last : hi ≤ 15)
    (h : Opened run c lo hi) : Reads run e (c.reader (A := A) e) lo hi := by
  intro n lower upper prev body atSlot stored
  exact ControlOpening.read c e n (n + 40) prev body
    (h.2.2 n lower upper prev body _ atSlot stored) (version n (Nat.le_trans upper last))

def Three (reader : Record.Codec V A Command) : Prop :=
  ∃ a b c : Core.Framed V,
    [run.input.suffix 9, run.input.suffix 10, run.input.suffix 11] = [some a, some b, some c] ∧
    a.pos = 9 ∧ b.pos = 10 ∧ c.pos = 11 ∧ linkedA 8 [a,b,c] = true ∧
    [a,b,c].mapM (reader.read HistoryA.basis) =
      some [.control 49 (.material (.catalog (.publication
        (CheckpointMaterial.boundaryOutput run.input.oldDigest)))), .control 50 .noop, .control 51 .noop]

def Four (reader : Record.Codec V A Command) : Prop :=
  ∃ a b c d : Core.Framed V,
    [run.input.suffix 12, run.input.suffix 13, run.input.suffix 14, run.input.suffix 15] =
      [some a, some b, some c, some d] ∧
    a.pos = 12 ∧ b.pos = 13 ∧ c.pos = 14 ∧ d.pos = 15 ∧ linkedA 11 [a,b,c,d] = true ∧
    [a,b,c,d].mapM (reader.read HistoryA.basis) =
      some [.control 52 .noop, .control 53 (.material (.catalog (.publication
        (CheckpointMaterial.output run.input.file)))), .control 54 .noop, .control 55 .noop]

private theorem firstPage (same : run.codec = codec e)
    (data : (run.input.data.map fun f => f.stored.digest) = some (HistoryA.digest 8))
    (reader : Record.Codec V A Command) (reads : Reads run e reader 9 11) :
    Three run reader := by
  let a := frame e 9 run.data (.table run.gates.a.entry)
  let b := frame e 10 run.nine (.sectionAt run.initial.publish)
  let c := frame e 11 run.ten (.sectionAt run.initial.cover)
  have s9 : run.nine = some a := by rw [ProducedSuffix.Run.nine, same] <;> rfl
  have s10 : run.ten = some b := by rw [ProducedSuffix.Run.ten, same] <;> rfl
  have s11 : run.eleven = some c := by rw [ProducedSuffix.Run.eleven, same] <;> rfl
  refine ⟨a,b,c,?_,rfl,rfl,rfl,?_,?_⟩
  · change [run.nine,run.ten,run.eleven] = _
    rw [s9,s10,s11]
  · change (run.data.map fun f => f.stored.digest) = _ at data
    unfold c
    rw [s10]
    unfold b
    rw [s9]
    unfold a
    simp only [frame, data]
    <;> rfl
  · have ra := reads 9 (by decide) (by decide) run.data (.table run.gates.a.entry) rfl s9
    have rb := reads 10 (by decide) (by decide) run.nine (.sectionAt run.initial.publish) rfl s10
    have rc := reads 11 (by decide) (by decide) run.ten (.sectionAt run.initial.cover) rfl s11
    unfold a b c
    simp only [List.mapM_cons, ra, rb, rc]
    <;> rfl

private theorem secondPage (same : run.codec = codec e)
    (reader : Record.Codec V A Command) (reads : Reads run e reader 12 15) :
    Four run reader := by
  let a := frame e 12 run.eleven (.cut run.frozenTip)
  let b := frame e 13 run.twelve (.table run.gates.b.entry)
  let c := frame e 14 run.thirteen (.sectionAt run.nextRoot.publish)
  let d := frame e 15 run.fourteen (.sectionAt run.nextRoot.cover)
  have s12 : run.twelve = some a := by rw [ProducedSuffix.Run.twelve, same] <;> rfl
  have s13 : run.thirteen = some b := by rw [ProducedSuffix.Run.thirteen, same] <;> rfl
  have s14 : run.fourteen = some c := by rw [ProducedSuffix.Run.fourteen, same] <;> rfl
  have s15 : run.fifteen = some d := by rw [ProducedSuffix.Run.fifteen, same] <;> rfl
  refine ⟨a,b,c,d,?_,rfl,rfl,rfl,rfl,?_,?_⟩
  · change [run.twelve,run.thirteen,run.fourteen,run.fifteen] = _
    rw [s12,s13,s14,s15]
  · unfold d
    rw [s14]
    unfold c
    rw [s13]
    unfold b
    rw [s12]
    unfold a ProducedSuffix.Run.eleven
    rw [same] <;> rfl
  · have ra := reads 12 (by decide) (by decide) run.eleven (.cut run.frozenTip) rfl s12
    have rb := reads 13 (by decide) (by decide) run.twelve (.table run.gates.b.entry) rfl s13
    have rc := reads 14 (by decide) (by decide) run.thirteen (.sectionAt run.nextRoot.publish) rfl s14
    have rd := reads 15 (by decide) (by decide) run.fourteen (.sectionAt run.nextRoot.cover) rfl s15
    unfold a b c d
    simp only [List.mapM_cons, ra, rb, rc, rd]
    <;> rfl

theorem three (same : run.codec = codec e)
    (data : (run.input.data.map fun f => f.stored.digest) = some (HistoryA.digest 8)) :
    Three run (recordCodec (A := A) e (owner run)) :=
  firstPage run e same data _ (historical run e 9 11 (by decide))

theorem four (same : run.codec = codec e) :
    Four run (recordCodec (A := A) e (owner run)) :=
  secondPage run e same _ (historical run e 12 15 (by decide))

theorem cold_three (same : run.codec = codec e)
    (data : (run.input.data.map fun f => f.stored.digest) = some (HistoryA.digest 8))
    (c : Cold V) (prior : Prior run c) : Three run (c.reader (A := A) e) :=
  firstPage run e same data _ (retained run e c 9 11 (by decide) prior)

theorem cold_four (same : run.codec = codec e)
    (c : Cold V) (faithful : Faithful run c) : Four run (c.reader (A := A) e) :=
  secondPage run e same _ (retained run e c 12 15 (by decide) faithful)

end
end RTDB.System.Multi.NativeReplay
