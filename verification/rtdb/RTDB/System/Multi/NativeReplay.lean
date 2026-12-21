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
  rw [ite_eq_left (by omega)]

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

/-- Sender projection of one paired declaration, with no retained predecessor. -/
def stored (n : Nat) : Option (ControlOpening.Entry V) := do
  let f ← run.input.suffix n
  let (_, body) ← owner run n
  return paired run.input.db 2 f body

/-- Receiver over a contiguous page of already authenticated typed entries.
Selection by offset only retrieves the candidate.
Cold.reader still checks the scope, frame, singleton shape and carrier. -/
def receive (db after : Nat) (page : List (Option (ControlOpening.Entry V))) : Cold V :=
  ⟨db, 2, fun f => if after < f.pos then (page[f.pos - after - 1]?).bind id else none⟩

def complete := receive run.input.db 8 ((List.range' 9 7).map (stored run))
def surviving := receive run.input.db 11 ((List.range' 12 4).map (stored run))

private theorem positioned (same : run.codec = codec e)
    (n : Nat) (lo : 9 ≤ n) (hi : n ≤ 15) (f : Core.Framed V)
    (atSlot : run.input.suffix n = some f) : f.pos = n := by
  have pos := run.slots (fun i r => run.codec.position r = some i)
    run.codec.table_pos run.codec.section_pos run.codec.cut_pos n lo hi
  change run.codec.position (run.input.suffix n) = some n at pos
  rw [atSlot, same] at pos
  exact Option.some.inj pos

/-- The selected serving window and the singleton's physical slot coincide.
No seal or owner declaration is recovered by looking at the window. -/
theorem reserved (same : run.codec = codec e) (i : Nat) (hi : i < 7) :
    ∃ f prev body, run.input.suffix (8 + i + 1) = some f ∧
      owner run (8 + i + 1) = some (prev, body) ∧
      f.pos = (run.gates.through i hi).reserve.window.position ∧
      stored run (8 + i + 1) = some (paired run.input.db 2 f body) := by
  have slot : ∃ f : Core.Framed V, run.input.suffix (8 + i + 1) = some f ∧
      f.pos = 8 + i + 1 := by
    refine run.slots (fun n r => ∃ f : Core.Framed V, r = some f ∧ f.pos = n)
      ?_ ?_ ?_ (8 + i + 1) (by omega) (by omega)
    · rw [same]
      exact putTable_pos e
    · rw [same]
      exact putSection_pos e
    · rw [same]
      exact putCut_pos e
  have decl : ∃ prev body, owner run (8 + i + 1) = some (prev, body) := by
    have choices : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> exact ⟨_, _, rfl⟩
  obtain ⟨f, found, pos⟩ := slot
  obtain ⟨prev, body, atSlot⟩ := decl
  refine ⟨f, prev, body, found, atSlot, ?_, ?_⟩
  · rw [RootPublication.Reservation.next]
    exact pos
  · simp [stored, found, atSlot]

private theorem delivered (same : run.codec = codec e) (after lo hi : Nat)
    (start : 9 ≤ lo) (stop : hi ≤ 15) (before : after < lo)
    (page : List (Option (ControlOpening.Entry V)))
    (slice : ∀ n, lo ≤ n → n ≤ hi → page[n - after - 1]? = some (stored run n)) :
    Opened run (receive run.input.db after page) lo hi := by
  refine ⟨rfl, rfl, ?_⟩
  intro n lower upper prev body f declaration atSlot
  have pos := positioned run e same n (Nat.le_trans start lower)
    (Nat.le_trans upper stop) f atSlot
  have inside := Nat.lt_of_lt_of_le before lower
  simp [receive, pos, inside, slice n lower upper, stored, atSlot, declaration]

theorem complete_prior (same : run.codec = codec e) : Prior run (complete run) := by
  apply delivered run e same 8 9 11 (by decide) (by decide) (by decide)
  intro n lo hi
  have cases' : n = 9 ∨ n = 10 ∨ n = 11 := by omega
  rcases cases' with rfl | rfl | rfl <;> rfl

theorem complete_faithful (same : run.codec = codec e) : Faithful run (complete run) := by
  apply delivered run e same 8 12 15 (by decide) (by decide) (by decide)
  intro n lo hi
  have cases' : n = 12 ∨ n = 13 ∨ n = 14 ∨ n = 15 := by omega
  rcases cases' with rfl | rfl | rfl | rfl <;> rfl

theorem surviving_faithful (same : run.codec = codec e) : Faithful run (surviving run) := by
  apply delivered run e same 11 12 15 (by decide) (by decide) (by decide)
  intro n lo hi
  have cases' : n = 12 ∨ n = 13 ∨ n = 14 ∨ n = 15 := by omega
  rcases cases' with rfl | rfl | rfl | rfl <;> rfl

theorem trimmed (same : run.codec = codec e) :
    Four run ((surviving run).reader (A := A) e) ∧
    ∀ f : Core.Framed V, f.pos ≤ 11 → (surviving run).openEntry f = none := by
  refine ⟨cold_four run e same _ (surviving_faithful run e same), ?_⟩
  intro f gone
  exact ite_eq_right (Nat.not_lt.mpr gone)

/-- Core counts the unkeyed carrier in its physical batch clock even though
the owner interpretation emits no transaction or receipt. -/
theorem carrier_time (domain : Core.Incarnation) (table : Nat → Core.TableRef)
    (same : run.codec = codec (symbolic V domain table)) :
    Core.frameEntry (run.input.suffix 15) = some (.batch ⟨237, [], none, none⟩) ∧
    ∀ d : Core.Batch V, d.t = 224 →
      ¬ Core.WF [.batch ⟨237, [], none, none⟩, .batch d] := by
  constructor
  · change Core.frameEntry run.fifteen = _
    rw [ProducedSuffix.Run.fifteen, same] <;> rfl
  · intro d time wf
    have order : ([⟨237, [], none, none⟩, d] : List (Core.Batch V)).Pairwise
        (fun a b => a.t_c < b.t_c) := wf.1
    have lt : (237 : Int) < d.t := (List.pairwise_cons.mp order).1 d List.mem_cons_self
    rw [time] at lt
    exact (by decide : ¬ (237 : Int) < 224) lt

/-- Use exactly the singleton selection consumed by Cold.reader before
forgetting the distinction between controls with no material effect. -/
def openedSection (c : Cold V) (e : Encoding V) (slot : Slot V) :
    Option ControlOpening.Section := do
  let f ← slot
  let x ← c.openEntry f
  ControlOpening.select c.db c.epoch e f x

def sections (c : Cold V) (e : Encoding V) (bytes : List (Slot V)) :=
  bytes.mapM (openedSection c e)

private theorem declaration (same : run.codec = codec e) (c : Cold V)
    (faithful : Faithful run c) (n : Nat) (lo : 12 ≤ n) (hi : n ≤ 15)
    (prev : Slot V) (body : Control (Slot V))
    (owned : owner run n = some (prev, body))
    (sent : run.input.suffix n = run.codec.emit n prev body) :
    openedSection c e (run.input.suffix n) = some (ControlOpening.project body) := by
  rw [same, emit] at sent
  have opened := faithful.2.2 n lo hi prev body _ owned sent
  rw [sent]
  change ((c.openEntry (frame e n prev body)).bind
    (ControlOpening.select c.db c.epoch e (frame e n prev body))) = _
  rw [opened]
  apply (ControlOpening.selected c.db c.epoch e (frame e n prev body)
    (paired c.db c.epoch (frame e n prev body) body) (ControlOpening.project body)).mpr
  refine ⟨rfl, rfl, rfl, rfl, ?_⟩
  cases body <;> rfl

theorem declarations (same : run.codec = codec e) (c : Cold V) (faithful : Faithful run c) :
    sections c e [run.input.suffix 12, run.input.suffix 13,
      run.input.suffix 14, run.input.suffix 15] =
      some [.own 48, .table 1 (CheckpointMaterial.output run.input.file),
        .root (.publish ⟨11,run.input.base.catalog⟩ 51),
        .root (.cover ⟨11,run.input.base.catalog⟩ 14)] := by
  have a := declaration run e same c faithful 12 (by decide) (by decide)
    run.eleven (.cut run.frozenTip) rfl rfl
  have b := declaration run e same c faithful 13 (by decide) (by decide)
    run.twelve (.table run.gates.b.entry) rfl rfl
  have d := declaration run e same c faithful 14 (by decide) (by decide)
    run.thirteen (.sectionAt run.nextRoot.publish) rfl rfl
  have g := declaration run e same c faithful 15 (by decide) (by decide)
    run.fourteen (.sectionAt run.nextRoot.cover) rfl rfl
  simp only [sections, List.mapM_cons, a, b, d, g]
  <;> rfl

/-- A backlink to the predecessor publication has the same material effect.
The singleton declarations still distinguish the two histories. -/
theorem wrong_backlink (digest : Nat) :
    let a := ControlOpening.Section.root (.cover ⟨11,digest⟩ 14)
    let b := ControlOpening.Section.root (.cover ⟨11,digest⟩ 10)
    a.material = b.material ∧ a ≠ b := by
  refine ⟨rfl, ?_⟩
  intro eq
  cases eq

end
end RTDB.System.Multi.NativeReplay
