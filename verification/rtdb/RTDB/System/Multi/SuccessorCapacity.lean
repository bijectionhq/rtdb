import RTDB.System.Multi.SuccessorFlush
import RTDB.Log.Contract
import Logkeeper.Ideal.Cutoff
import Logkeeper.Ideal.Successor

set_option autoImplicit false

/-!
Capacity of the native successor flush, charged separately in keeper slots, packet frames and versions.

A successor opened at the predecessor end `n` with `k` decisions runs one funded schedule:
boundary, the `k` decisions, the pending boundary's `a` files, publication and cover, Own, and Own's `b` files, publication and cover.
Either group can be empty. Taking the seat costs no slot.
Each of these records takes exactly one keeper slot, so the schedule charges `k+a+b+6` slots, `n+1 … n+k+a+b+6` (`charged`, `coordinates`).
Packet frames take no slot: any framing of the schedule replays to the same fold, from one frame for the whole schedule to one per record (`batched`).
Each slot takes one stream version, and the last one must still be representable (`versioned`, `unversioned`).
Appending takes no keeper head version: the register version is the election's, and every report keeps it (`carried`).

A segment whose cutoff reaches `n+k+a+b+6` carries the whole schedule as committed and acknowledged keeper rows (`carried`).
One slot fewer and no future ever writes the last record, the cover of the Own root (`oneShort`).
The capacity-one rotation, which holds only the boundary, is the negative control (`shortRotation`).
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
  | decision
  | table
  | publish
  | cover
  | own
  deriving DecidableEq, Repr

/-- The records of a settled successor with `k` decisions and groups of `a` and `b` files, in keeper order.
This is a count only: `charged` equates its length with `schedule`, and positions are read from `schedule` and its replay, never from here. -/
def phases (k a b : Nat) : List Phase :=
  [.boundary] ++ List.replicate k .decision ++ List.replicate a .table ++ [.publish, .cover] ++
    [.own] ++ List.replicate b .table ++ [.publish, .cover]

/-- Keeper slots the settled successor needs after the predecessor end. -/
def slots (k a b : Nat) : Nat := (phases k a b).length

theorem slots_eq (k a b : Nat) : slots k a b = k + a + b + 6 := by
  simp only [slots, phases, List.length_append, List.length_replicate, List.length_cons,
    List.length_nil] <;> omega

/-- The replayed schedule has exactly one record per phase. -/
theorem charged (rs : RS) (apps : List Decision) (a b : List Table) :
    (schedule rs apps a b).length = slots apps.length a.length b.length := by
  rw [slots_eq]
  simp only [schedule, landing, List.length_append, List.length_map, List.length_cons,
    List.length_nil] <;> omega

/-- The customer instance: predecessor end 4, C and D, an empty settlement group and four files in Own's. -/
theorem customer : slots 2 0 4 = 12 ∧ 4 + slots 2 0 4 = 16 := ⟨by decide, by decide⟩

/-- Fold positions of the settled successor at predecessor end `n = rs.lsn` with `k = apps.length` decisions.
Boundary `n+1`, the last decision `n+k+1`, the boundary root settled at `n+k+a+3`, Own at `n+k+a+4` freezing a cut through `n+k+a+3`. -/
theorem coordinates (rs : RS) (apps : List Decision) (a : List Table) :
    (absorb rs .boundary).lsn = rs.lsn + 1 ∧
    (applied rs apps).lsn = rs.lsn + apps.length + 1 ∧
    (released rs apps a).lsn = rs.lsn + apps.length + a.length + 3 ∧
    (released rs apps a).stored.map Root.through = some rs.lsn ∧
    (absorb (released rs apps a) .cut).lsn = rs.lsn + apps.length + a.length + 4 ∧
    (absorb (released rs apps a) .cut).cut =
      some ⟨rs.lsn + apps.length + a.length + 3, (released rs apps a).stamp, false⟩ := by
  have tip := released_lsn rs apps a
  refine ⟨rfl, applied_lsn rs apps, tip, rfl, ?_, ?_⟩
  · show (released rs apps a).lsn + 1 = _
    omega
  · show some (Cut.mk (released rs apps a).lsn (released rs apps a).stamp false) = _
    rw [tip]

/-- The successor's boundary replaces any cut the predecessor fold still owed.
A pending boundary through an earlier end is not what the schedule publishes. -/
theorem superseded (rs : RS) (apps : List Decision) (a : List Table) {c : Cut}
    (earlier : c.through ≠ rs.lsn) :
    (applied rs apps).cut = some ⟨rs.lsn, rs.stamp, true⟩ ∧
    (applied rs apps).cut ≠ some c ∧
    (released rs apps a).stored.map Root.through = some rs.lsn := by
  refine ⟨applied_cut rs apps, fun same => earlier ?_, rfl⟩
  rw [applied_cut] at same
  exact (congrArg Cut.through (Option.some.inj same)).symm

/-- The fold a successor opens on when its predecessor writer only wrote its own boundary on top of root `r`.
It is replayed from that record, never supplied as a root through its end: no root through `r.through + 1` exists.
The predecessor's boundary through `r.through` is still pending there, the next successor's boundary replaces it,
and the first root that successor publishes is through `r.through + 1`. -/
theorem inherited (r : Root) (wall : Nat) (apps : List Decision) (a : List Table) :
    let rs := absorb (opened r wall true) .boundary
    replay verify (opened r wall true) [.boundary] = some rs ∧
    Good rs ∧ rs.lsn = r.through + 1 ∧ rs.owed = false ∧ rs.stored = some r ∧
    rs.cut = some ⟨r.through, r.stamp, true⟩ ∧
    (applied rs apps).cut = some ⟨r.through + 1, rs.stamp, true⟩ ∧
    (applied rs apps).cut ≠ some ⟨r.through, r.stamp, true⟩ ∧
    (released rs apps a).stored.map Root.through = some (r.through + 1) := by
  intro rs
  have good : Good rs := good_boundary (good_opened r wall true)
  have lsn : rs.lsn = r.through + 1 := rfl
  obtain ⟨cut, apart, stored⟩ :=
    superseded rs apps a (c := ⟨r.through, r.stamp, true⟩) (show r.through ≠ rs.lsn by omega)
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

/-- However the settled schedule is framed into packets, it reaches the same fold at `n + slots k a b`.
Batching changes the packet count, never the slot charge. -/
theorem batched (w : W) {apps : List Decision} (a b : List Table) (good : Good w.rs)
    (wrote : apps ≠ []) {xs : List Entry} (framing : Framed xs (schedule w.rs apps a b)) :
    ∃ final, replay verify w.rs xs = some final ∧
      replay verify w.rs (schedule w.rs apps a b) = some final ∧
      final.lsn = w.rs.lsn + slots apps.length a.length b.length ∧ final.cut = none ∧
      final.stored.map Root.through = some (w.rs.lsn + apps.length + a.length + 3) := by
  obtain ⟨final, run, _, lsn, clear, stored⟩ := (settle w a b 0 0 good wrote).replayed
  have size := slots_eq apps.length a.length b.length
  exact ⟨final, (framed_replay framing w.rs).trans run, run, by omega, clear, stored⟩

/-! ## Versions -/

/-- Every slot of a schedule ending at `n + slots k a b` has its stream version when the last one does. -/
theorem versioned (basis : StreamBasis) (n k a b : Nat)
    (room : n + slots k a b + basis.offset ≤ 18446744073709551615) :
    ∀ p, p ≤ n + slots k a b → basis.version p = some (p + basis.offset) := by
  intro p le
  unfold StreamBasis.version
  exact ite_eq_left (show p + basis.offset ≤ 18446744073709551615 by omega)

/-- One version short: the Own publication still has a stream version, its cover has none. -/
theorem unversioned (basis : StreamBasis) (n k a b : Nat)
    (short : n + slots k a b + basis.offset = 18446744073709551616) :
    basis.version (n + slots k a b - 1) = some (n + slots k a b - 1 + basis.offset) ∧
    basis.version (n + slots k a b) = none := by
  have size := slots_eq k a b
  constructor
  · unfold StreamBasis.version
    exact ite_eq_left (show n + slots k a b - 1 + basis.offset ≤ 18446744073709551615 by omega)
  · unfold StreamBasis.version
    exact ite_eq_right (show ¬ n + slots k a b + basis.offset ≤ 18446744073709551615 by omega)

/-! ## Keeper capacity -/

/-- The cutoff of a segment opened after the predecessor end `n` reaches the last slot of the settled schedule. -/
def Funds {K Wr : Type} (g : _root_.Logkeeper.Ideal.Genesis K Wr) (n k a b : Nat) : Prop :=
  n + slots k a b ≤ g.lastAllowed

/-- For a successor genesis the slot budget is the requested capacity. -/
theorem funds_successor {Wr : Type} (writer : Wr) (n capacity k a b : Nat) :
    Funds (_root_.Logkeeper.Ideal.Successor.genesis writer n capacity) n k a b ↔
      k + a + b + 6 ≤ capacity := by
  have size := slots_eq k a b
  show n + slots k a b ≤ n + capacity ↔ _
  constructor <;> intro h <;> omega

/-- What a writer admission checks before it opens a successor that will settle natively with `k` decisions.
Head versions are charged once by the election, not here, and packet framing is free. -/
structure Admits {K Wr : Type} (g : _root_.Logkeeper.Ideal.Genesis K Wr) (basis : StreamBasis)
    (n k a b : Nat) : Prop where
  room : Funds g n k a b
  stream : n + slots k a b + basis.offset ≤ 18446744073709551615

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

/-- A funded segment carries the whole settled schedule: every row through `n + slots k a b` lands,
committed and acknowledged, at the election's head version. -/
theorem carried (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (k a b : Nat) (funds : Funds g n k a b) (next : Nat → NativeControl.Slot V) :
    let t := _root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1)
      votes next (k + a + b + 4 + 1)
    _root_.Logkeeper.Ideal.Steps HistoryA.hash [] s t ∧
    t.wlen T = n + slots k a b ∧ t.ver = epoch ∧
    _root_.Logkeeper.Ideal.Acked t T (n + slots k a b) ∧
    (∀ p, n + 1 < p → p ≤ n + slots k a b → t.log T p = next p) := by
  intro t
  have size := slots_eq k a b
  unfold Funds at funds
  have room : n + 1 + (k + a + b + 4 + 1) ≤ g.lastAllowed := by omega
  have last : n + 1 + (k + a + b + 4 + 1) = n + slots k a b := by omega
  obtain ⟨path, _, tip, version, ack, placed⟩ := carriedTo h next (k + a + b + 4) room
  rw [last] at tip ack
  exact ⟨path, tip, version, ack, fun p lo hi => placed p lo (by omega)⟩

/-- Every future of the opened segment stays within its cutoff.
Without the slot budget the schedule's last record, the cover of the Own root, never lands. -/
theorem starved (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (reach : _root_.Logkeeper.Ideal.Reachable HistoryA.hash [] s) (k a b : Nat) (short : ¬ Funds g n k a b) :
    ∀ m, _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (NativeSegment.after e rows s T n votes) m →
      m.wlen T ≤ g.lastAllowed ∧ m.wlen T < n + slots k a b := by
  intro m path
  have cap := (_root_.Logkeeper.Ideal.writer_cutoff ((h.path.trans path).reachable reach)
    (path.keeps_genesis h.ready.gen)).2.1
  unfold Funds at short
  exact ⟨cap, by omega⟩

/-- One slot short: everything up to the Own publication at `n + slots k a b - 1` lands, its cover never does. -/
theorem oneShort (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (reach : _root_.Logkeeper.Ideal.Reachable HistoryA.hash [] s) (k a b : Nat)
    (cutoff : g.lastAllowed = n + slots k a b - 1) (next : Nat → NativeControl.Slot V) :
    (_root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1)
      votes next (k + a + b + 3 + 1)).wlen T = n + slots k a b - 1 ∧
    ∀ m, _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (NativeSegment.after e rows s T n votes) m →
      m.wlen T < n + slots k a b := by
  have size := slots_eq k a b
  have room : n + 1 + (k + a + b + 3 + 1) ≤ g.lastAllowed := by omega
  obtain ⟨_, _, tip, _⟩ := carriedTo h next (k + a + b + 3) room
  have short : ¬ Funds g n k a b := by
    unfold Funds
    omega
  exact ⟨by omega, fun m path => (starved h reach k a b short m path).2⟩

/-- The capacity-one rotation holds the boundary and nothing else.
No decision, settlement record or Own lands on it. -/
theorem shortRotation (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (reach : _root_.Logkeeper.Ideal.Reachable HistoryA.hash [] s) (k a b : Nat)
    (one : g.lastAllowed = n + 1) :
    ∀ m, _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (NativeSegment.after e rows s T n votes) m →
      m.wlen T ≤ n + 1 ∧ m.wlen T < n + slots k a b := by
  have size := slots_eq k a b
  have short : ¬ Funds g n k a b := by
    unfold Funds
    omega
  intro m path
  obtain ⟨cap, below⟩ := starved h reach k a b short m path
  exact ⟨by omega, below⟩

/-- Admission suffices for the whole funded path: the writer settles natively, the keeper carries every row,
and every slot has its stream version. -/
theorem admitted (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (basis : StreamBasis) {apps : List Decision} (a b : List Table)
    (admits : Admits g basis n apps.length a.length b.length)
    (w : W) (prior next : Nat) (good : Good w.rs) (wrote : apps ≠ [])
    (atEnd : w.rs.lsn = rows.length) (encoded : Nat → NativeControl.Slot V) :
    SuccessorFlush.Flush w apps a b n prior next ∧
    (_root_.Logkeeper.ControlPackets.run (NativeSegment.after e rows s T n votes) T (n+1)
      votes encoded (apps.length + a.length + b.length + 4 + 1)).wlen T =
        n + slots apps.length a.length b.length ∧
    (schedule w.rs apps a b).length = slots apps.length a.length b.length ∧
    ∀ p, p ≤ n + slots apps.length a.length b.length → basis.version p = some (p + basis.offset) := by
  obtain ⟨flush, _, _⟩ := SuccessorFlush.native h w a b prior next good wrote atEnd
  obtain ⟨_, tip, _⟩ := carried h apps.length a.length b.length admits.room encoded
  exact ⟨flush, tip, charged w.rs apps a b,
    versioned basis n apps.length a.length b.length admits.stream⟩

end RTDB.System.Multi.SuccessorCapacity
