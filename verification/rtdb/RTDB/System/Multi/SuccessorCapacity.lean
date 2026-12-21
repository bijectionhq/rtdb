import RTDB.System.Multi.SuccessorFlush
import Logkeeper.Ideal.Cutoff
import Logkeeper.Ideal.Successor

set_option autoImplicit false

/-!
Capacity of the native successor flush, charged separately in keeper slots, packet frames and versions.

A successor opened at the predecessor end `n` with `k` decisions runs one funded schedule:
boundary, claim, the `k` decisions, the pending boundary's two tables, publication and cover, Own, and Own's two tables, publication and cover.
Each of these records takes exactly one keeper slot, so the schedule charges `k+11` slots, `n+1 … n+k+11` (`charged`, `coordinates`).
Packet frames take no slot: any framing of the schedule replays to the same fold, from one frame for the whole schedule to one per record (`batched`).
Each slot takes one stream version, and the last one, `n+k+11`, must still be representable (`versioned`, `unversioned`).
Appending takes no keeper head version: the register version is the election's, and every report keeps it (`carried`).

A segment whose cutoff reaches `n+k+11` carries the whole schedule as committed and acknowledged keeper rows (`carried`).
One slot fewer and no future ever writes the last record, the cover of the Own root (`oneShort`).
The capacity-two rotation, which holds only the boundary and the claim, is the negative control (`shortRotation`).
The successor's boundary replaces any earlier pending cut, so the first published root is through `n`, not through an earlier end (`superseded`).

Positions are keeper coordinates on the successor segment, which equal the writer fold positions there.
This is replay metadata and the Ideal keeper, conditional on authenticated root identities, file contents and the encoding of each record as a keeper slot, which is supplied by the caller.
-/

namespace RTDB.System.Multi.SuccessorCapacity

open Schedule
open SuccessorFlush

/-! ## Slots -/

/-- The kind of each record of the settled successor schedule, one per keeper slot. -/
inductive Phase where
  | boundary
  | claim
  | decision
  | table
  | publish
  | cover
  | own
  deriving DecidableEq, Repr

/-- The records of a settled successor with `k` decisions, in keeper order.
This is a count only: `charged` equates its length with `schedule`, and positions are read from `schedule` and its replay, never from here. -/
def phases (k : Nat) : List Phase :=
  [.boundary, .claim] ++ List.replicate k .decision ++ [.table, .table, .publish, .cover] ++
    [.own] ++ [.table, .table, .publish, .cover]

/-- Keeper slots the settled successor needs after the predecessor end. -/
def slots (k : Nat) : Nat := (phases k).length

theorem slots_eq (k : Nat) : slots k = k + 11 := by
  simp only [slots, phases, List.length_append, List.length_replicate, List.length_cons,
    List.length_nil] <;> omega

/-- The replayed schedule has exactly one record per phase. -/
theorem charged (rs : RS) (time : Nat) (apps : List Decision) :
    (schedule rs time apps).length = slots apps.length := by
  rw [slots_eq]
  simp only [schedule, landing, List.length_append, List.length_map, List.length_cons,
    List.length_nil] <;> omega

/-- The customer instance: predecessor end 5, C and D. -/
theorem customer : slots 2 = 13 ∧ 5 + slots 2 = 18 := ⟨by decide, by decide⟩

/-- Fold positions of the settled successor at predecessor end `n = rs.lsn` with `k = apps.length` decisions.
Boundary `n+1`, claim `n+2`, the last decision `n+k+2`, the boundary root settled at `n+k+6`, Own at `n+k+7` freezing a cut through `n+k+6`. -/
theorem coordinates (rs : RS) (time : Nat) (apps : List Decision) :
    (absorb rs .boundary).lsn = rs.lsn + 1 ∧
    (claimed rs time).lsn = rs.lsn + 2 ∧
    (applied rs time apps).lsn = rs.lsn + apps.length + 2 ∧
    (released rs time apps).lsn = rs.lsn + apps.length + 6 ∧
    (released rs time apps).stored.map Root.through = some rs.lsn ∧
    (absorb (released rs time apps) .cut).lsn = rs.lsn + apps.length + 7 ∧
    (absorb (released rs time apps) .cut).cut =
      some ⟨rs.lsn + apps.length + 6, (released rs time apps).stamp, false⟩ := by
  have tip := released_lsn rs time apps
  refine ⟨rfl, rfl, applied_lsn rs time apps, tip, rfl, ?_, ?_⟩
  · show (released rs time apps).lsn + 1 = _
    omega
  · show some (Cut.mk (released rs time apps).lsn (released rs time apps).stamp false) = _
    rw [tip]

/-- The successor's boundary replaces any cut the predecessor fold still owed.
A pending boundary through an earlier end is not what the schedule publishes. -/
theorem superseded (rs : RS) (time : Nat) (apps : List Decision) {c : Cut}
    (earlier : c.through ≠ rs.lsn) :
    (applied rs time apps).cut = some ⟨rs.lsn, rs.stamp, true⟩ ∧
    (applied rs time apps).cut ≠ some c ∧
    (released rs time apps).stored.map Root.through = some rs.lsn := by
  refine ⟨applied_cut rs time apps, fun same => earlier ?_, rfl⟩
  rw [applied_cut] at same
  exact (congrArg Cut.through (Option.some.inj same)).symm

/-- The fold a successor opens on when its predecessor writer only wrote its own boundary and claim on top of root `r`.
It is replayed from those two records, never supplied as a root through its end: no root through `r.through + 2` exists.
The predecessor's boundary through `r.through` is still pending there, the next successor's boundary replaces it,
and the first root that successor publishes is through `r.through + 2`. -/
theorem inherited (r : Root) (wall prior time : Nat) (apps : List Decision) :
    let rs := claimed (opened r wall true) prior
    replay verify (opened r wall true) [.boundary, .tx (.at .claim prior)] = some rs ∧
    Good rs ∧ rs.lsn = r.through + 2 ∧ rs.owed = false ∧ rs.stored = some r ∧
    rs.cut = some ⟨r.through, r.stamp, true⟩ ∧
    (applied rs time apps).cut = some ⟨r.through + 2, rs.stamp, true⟩ ∧
    (applied rs time apps).cut ≠ some ⟨r.through, r.stamp, true⟩ ∧
    (released rs time apps).stored.map Root.through = some (r.through + 2) := by
  intro rs
  have good : Good rs := good_tx (good_boundary (good_opened r wall true)) (.at .claim prior)
  have lsn : rs.lsn = r.through + 2 := rfl
  obtain ⟨cut, apart, stored⟩ :=
    superseded rs time apps (c := ⟨r.through, r.stamp, true⟩) (show r.through ≠ rs.lsn by omega)
  rw [lsn] at cut stored
  exact ⟨rfl, good, lsn, rfl, rfl, rfl, cut, apart, stored⟩

/-! ## Packet frames -/

/-- `xs` is `ys` with packet frames inserted anywhere. -/
inductive Framed : List Entry → List Entry → Prop
  | nil : Framed [] []
  | record {e : Entry} {xs ys : List Entry} : Framed xs ys → Framed (e :: xs) (e :: ys)
  | frame {xs ys : List Entry} (last : Nat) : Framed xs ys → Framed (.packet last :: xs) ys

/-- Packet frames occupy no position and change no fold metadata. -/
theorem framed_replay {xs ys : List Entry} (h : Framed xs ys) (rs : RS) :
    replay verify rs xs = replay verify rs ys := by
  induction h generalizing rs with
  | nil => rfl
  | @record e xs ys _ ih =>
    rw [replay_cons, replay_cons, ih (absorb rs e)]
  | frame last _ ih =>
    have ok : verify rs (.packet last) = true := rfl
    rw [replay_cons, ok, ite_eq_left rfl]
    exact ih rs

/-- One frame closing the whole list. -/
theorem whole (xs : List Entry) (last : Nat) : Framed (xs ++ [.packet last]) xs := by
  induction xs with
  | nil => exact .frame last .nil
  | cons _ _ ih => exact .record ih

/-- One frame after every record, ending at the record's position counted from `p`. -/
def single : Nat → List Entry → List Entry
  | _, [] => []
  | p, e :: es => e :: .packet (p+1) :: single (p+1) es

theorem single_framed (p : Nat) (xs : List Entry) : Framed (single p xs) xs := by
  induction xs generalizing p with
  | nil => exact .nil
  | cons _ _ ih => exact .record (.frame (p+1) (ih (p+1)))

/-- However the settled schedule is framed into packets, it reaches the same fold at `n + slots k`.
Batching changes the packet count, never the slot charge. -/
theorem batched (w : W) (time : Nat) (apps : List Decision) (good : Good w.rs)
    {xs : List Entry} (framing : Framed xs (schedule w.rs time apps)) :
    ∃ final, replay verify w.rs xs = some final ∧
      replay verify w.rs (schedule w.rs time apps) = some final ∧
      final.lsn = w.rs.lsn + slots apps.length ∧ final.cut = none ∧
      final.stored.map Root.through = some (w.rs.lsn + apps.length + 6) := by
  obtain ⟨final, run, _, lsn, clear, stored⟩ := (settle w time apps 0 0 good).replayed
  have size := slots_eq apps.length
  exact ⟨final, (framed_replay framing w.rs).trans run, run, by omega, clear, stored⟩

/-! ## Versions -/

/-- Every slot of a schedule ending at `n + slots k` has its stream version when the last one does. -/
theorem versioned (basis : StreamBasis) (n k : Nat)
    (room : n + slots k + basis.offset ≤ 18446744073709551615) :
    ∀ p, p ≤ n + slots k → basis.version p = some (p + basis.offset) := by
  intro p le
  unfold StreamBasis.version
  exact ite_eq_left (show p + basis.offset ≤ 18446744073709551615 by omega)

/-- One version short: the Own publication still has a stream version, its cover has none. -/
theorem unversioned (basis : StreamBasis) (n k : Nat)
    (short : n + slots k + basis.offset = 18446744073709551616) :
    basis.version (n + slots k - 1) = some (n + slots k - 1 + basis.offset) ∧
    basis.version (n + slots k) = none := by
  have size := slots_eq k
  constructor
  · unfold StreamBasis.version
    exact ite_eq_left (show n + slots k - 1 + basis.offset ≤ 18446744073709551615 by omega)
  · unfold StreamBasis.version
    exact ite_eq_right (show ¬ n + slots k + basis.offset ≤ 18446744073709551615 by omega)

/-! ## Keeper capacity -/

/-- The cutoff of a segment opened after the predecessor end `n` reaches the last slot of the settled schedule. -/
def Funds {K Wr : Type} (g : _root_.Logkeeper.Ideal.Genesis K Wr) (n k : Nat) : Prop :=
  n + slots k ≤ g.lastAllowed

/-- For a successor genesis the slot budget is the requested capacity. -/
theorem funds_successor {Wr : Type} (writer : Wr) (n capacity k : Nat) :
    Funds (_root_.Logkeeper.Ideal.Successor.genesis writer n capacity) n k ↔ k + 11 ≤ capacity := by
  have size := slots_eq k
  show n + slots k ≤ n + capacity ↔ _
  constructor <;> intro h <;> omega

/-- What a writer admission checks before it opens a successor that will settle natively with `k` decisions.
Head versions are charged once by the election, not here, and packet framing is free. -/
structure Admits {K Wr : Type} (g : _root_.Logkeeper.Ideal.Genesis K Wr) (basis : StreamBasis)
    (n k : Nat) : Prop where
  room : Funds g n k
  stream : n + slots k + basis.offset ≤ 18446744073709551615

variable {V : Type} {s : NativeSegment.Keeper V} {S T epoch time n : Nat}
  {g : _root_.Logkeeper.Ideal.Genesis Nat Nat} {votes : Nat → Bool}
  {e : NativeControl.Encoding V} {rows : List (NativeControl.Slot V)}

/-- Reporting the boundary and then `i` rows is the same keeper state as reporting `i+1` rows from the opened state,
when the row supplied at `n+1` is the boundary row.
So the native opening and a funded election that runs all rows from its opened state reach one keeper state. -/
theorem unified (next : Nat → NativeControl.Slot V) (boundary : next (n+1) = NativeSegment.row e rows n)
    (i : Nat) :
    _root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1) votes next i =
      _root_.Logkeeper.ControlPackets.run s T n votes next (i+1) := by
  induction i with
  | zero =>
    show _root_.Logkeeper.ControlPackets.report s T n (NativeSegment.row e rows n) votes =
      _root_.Logkeeper.ControlPackets.report s T n (next (n+1)) votes
    rw [boundary]
  | succ i ih =>
    show _root_.Logkeeper.ControlPackets.report
        (_root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1) votes next i)
        T (n+1+i) (next (n+1+i+1)) votes =
      _root_.Logkeeper.ControlPackets.report (_root_.Logkeeper.ControlPackets.run s T n votes next (i+1))
        T (n+(i+1)) (next (n+(i+1)+1)) votes
    rw [ih, show n + 1 + i = n + (i + 1) by omega]

/-- The opened segment accepts `i` more reported rows after the boundary while its cutoff allows them.
Each is committed and acknowledged, the rows are the supplied ones in order, and the head version stays the election's. -/
theorem carriedTo (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (next : Nat → NativeControl.Slot V) (i : Nat) (room : n + 1 + (i + 1) ≤ g.lastAllowed) :
    let t := _root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1)
      votes next (i + 1)
    _root_.Logkeeper.Ideal.Steps HistoryA.hash [] s t ∧
    _root_.Logkeeper.ControlPackets.Ready t T epoch time (n + 1 + (i + 1)) g votes ∧
    t.wlen T = n + 1 + (i + 1) ∧ t.ver = epoch ∧
    _root_.Logkeeper.Ideal.Acked t T (n + 1 + (i + 1)) ∧
    (∀ p, n + 1 < p → p ≤ n + 1 + (i + 1) → t.log T p = next p) := by
  intro t
  have path := h.ready.steps HistoryA.hash [] next (i + 1) room
  have ready := h.ready.repeatReady next (i + 1)
  have before : n + 1 + i + 1 ≤ g.lastAllowed := by omega
  obtain ⟨_, _, _, _, _, _, _, ack⟩ :=
    (h.ready.repeatReady next i).packet HistoryA.hash [] (next (n + 1 + i + 1)) before
  exact ⟨h.path.trans path, ready, ready.tip, ready.version, ⟨_, ack⟩,
    h.ready.runRows next (i + 1)⟩

/-- A funded segment carries the whole settled schedule: every row through `n + slots k` lands,
committed and acknowledged, at the election's head version. -/
theorem carried (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (k : Nat) (funds : Funds g n k) (next : Nat → NativeControl.Slot V) :
    let t := _root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1)
      votes next (k + 9 + 1)
    _root_.Logkeeper.Ideal.Steps HistoryA.hash [] s t ∧
    t.wlen T = n + slots k ∧ t.ver = epoch ∧
    _root_.Logkeeper.Ideal.Acked t T (n + slots k) ∧
    (∀ p, n + 1 < p → p ≤ n + slots k → t.log T p = next p) := by
  intro t
  have size := slots_eq k
  unfold Funds at funds
  have room : n + 1 + (k + 9 + 1) ≤ g.lastAllowed := by omega
  have last : n + 1 + (k + 9 + 1) = n + slots k := by omega
  obtain ⟨path, _, tip, version, ack, placed⟩ := carriedTo h next (k + 9) room
  rw [last] at tip ack
  exact ⟨path, tip, version, ack, fun p lo hi => placed p lo (by omega)⟩

/-- Every future of the opened segment stays within its cutoff.
Without the slot budget the schedule's last record, the cover of the Own root, never lands. -/
theorem starved (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (reach : _root_.Logkeeper.Ideal.Reachable HistoryA.hash [] s) (k : Nat) (short : ¬ Funds g n k) :
    ∀ m, _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (NativeSegment.after e rows s T n votes) m →
      m.wlen T ≤ g.lastAllowed ∧ m.wlen T < n + slots k := by
  intro m path
  have cap := (_root_.Logkeeper.Ideal.writer_cutoff ((h.path.trans path).reachable reach)
    (path.keeps_genesis h.ready.gen)).2.1
  unfold Funds at short
  exact ⟨cap, by omega⟩

/-- One slot short: everything up to the Own publication at `n + slots k - 1` lands, its cover never does. -/
theorem oneShort (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (reach : _root_.Logkeeper.Ideal.Reachable HistoryA.hash [] s) (k : Nat)
    (cutoff : g.lastAllowed = n + slots k - 1) (next : Nat → NativeControl.Slot V) :
    (_root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1)
      votes next (k + 8 + 1)).wlen T = n + slots k - 1 ∧
    ∀ m, _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (NativeSegment.after e rows s T n votes) m →
      m.wlen T < n + slots k := by
  have size := slots_eq k
  have room : n + 1 + (k + 8 + 1) ≤ g.lastAllowed := by omega
  obtain ⟨_, _, tip, _⟩ := carriedTo h next (k + 8) room
  have short : ¬ Funds g n k := by
    unfold Funds
    omega
  exact ⟨by omega, fun m path => (starved h reach k short m path).2⟩

/-- The capacity-two rotation holds the boundary and the claim and nothing else.
No decision, settlement record or Own lands on it. -/
theorem shortRotation (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (reach : _root_.Logkeeper.Ideal.Reachable HistoryA.hash [] s) (k : Nat)
    (two : g.lastAllowed = n + 2) :
    ∀ m, _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (NativeSegment.after e rows s T n votes) m →
      m.wlen T ≤ n + 2 ∧ m.wlen T < n + slots k := by
  have size := slots_eq k
  have short : ¬ Funds g n k := by
    unfold Funds
    omega
  intro m path
  obtain ⟨cap, below⟩ := starved h reach k short m path
  exact ⟨by omega, below⟩

/-- Admission suffices for the whole funded path: the writer settles natively, the keeper carries every row,
and every slot has its stream version. -/
theorem admitted (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (basis : StreamBasis) (k : Nat) (admits : Admits g basis n k)
    (w : W) (claimTime : Nat) (apps : List Decision) (prior next : Nat)
    (good : Good w.rs) (atEnd : w.rs.lsn = rows.length) (count : apps.length = k)
    (encoded : Nat → NativeControl.Slot V) :
    SuccessorFlush.Flush w claimTime apps n prior next ∧
    (_root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1)
      votes encoded (k + 9 + 1)).wlen T = n + slots k ∧
    (schedule w.rs claimTime apps).length = slots k ∧
    ∀ p, p ≤ n + slots k → basis.version p = some (p + basis.offset) := by
  obtain ⟨flush, _, _⟩ := SuccessorFlush.native h w claimTime apps prior next good atEnd
  obtain ⟨_, tip, _⟩ := carried h k admits.room encoded
  refine ⟨flush, tip, ?_, versioned basis n k admits.stream⟩
  rw [charged, count]

end RTDB.System.Multi.SuccessorCapacity
