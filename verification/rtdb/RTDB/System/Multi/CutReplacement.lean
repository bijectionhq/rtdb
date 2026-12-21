import RTDB.Reclaim.Log
import RTDB.System.Multi.CheckpointCuts
import RTDB.System.Multi.SnapshotComparison

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Composition
open RTDB.Core.Resolve

noncomputable section

variable {W B D X V A : Type} {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {packets : List (BatchSeal D)} {start n other target t segment : Nat}
  {linked : Nat → List (Core.Framed V) → Bool}

/-- Direct recovery in one segment at a common observation. Keeper floors
and the application replay floor are different constraints. The external
correspondence selects the actual segment partition and reclamation state. -/
structure Delivery.Direct (d : Delivery line src linked n target)
    (t segment start : Nat) (packets : List (BatchSeal D)) (s : Reclaim.State) : Prop where
  observed : d.last ≤ t
  partition : PacketRun H d0 ((states t).log segment) start target packets
  matchesHistory : ∀ p, start < p → p ≤ target →
    (states t).log segment p = history (states t) p
  available : DirectCut (states t) segment start target packets n
  floor : s.floor ≤ n
  applied : target ≤ s.head

/-- Admission of a fresh reader uses the floor and the existing recovery
closure. It needs no new assumption that the requested objects are pinned. -/
theorem Delivery.Direct.reacquire {s : Reclaim.State} {id : Reclaim.RootId}
    {d : Delivery line src linked n target} (direct : d.Direct t segment start packets s)
    (basis : Reclaim.ClosureComplete s id n) (inv : s.inv)
    (session : Reclaim.Incarnation) (fresh : Reclaim.RootId)
    (active : s.ended (.session session) = none) (unused : s.roots fresh = none)
    (free : s.released fresh = none) :
    ∃ next, Reclaim.apply s none (.retain (.session session) fresh (Reclaim.replayTarget n)) =
      .ok next ∧ next.live fresh ⟨.session session, Reclaim.replayTarget n⟩ ∧
      ∀ p, n < p → p ≤ target → next.reach (.pos p) := by
  obtain ⟨ok, live, _⟩ := Reclaim.reacquire basis inv direct.floor session fresh active unused free
  refine ⟨_, ok, live, ?_⟩
  intro p lo hi
  exact .seed (.inr (.inr ⟨fresh, _, live, .inr (.inr ⟨n + 1, p, rfl, rfl, lo,
    Nat.le_trans hi direct.applied⟩)⟩))

/-- After moving the replay base, every suffix position still has both a
physical source and a reclamation path. An outstanding older reader can
prevent the trim even though both installations agree. -/
theorem Delivery.Direct.replacement {s : Reclaim.State} {id : Reclaim.RootId}
    {left : Delivery line src linked n target} {right : Delivery line src linked other target}
    (a : left.Direct t segment start packets s) (b : right.Direct t segment start packets s)
    (inj : ChainInjective H) (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through)
    (basis : Reclaim.ClosureComplete s id other) (moves : n < other) :
    left.result = right.result ∧
    right.bytes.zipIdx (other + 1) = historySlots (states t) other target ∧
    (∀ p, other < p → p ≤ target → SegmentOpenable (states t) segment p ∧
      (states t).log segment p = history (states t) p ∧ s.reach (.pos p)) ∧
    (Reclaim.trimBound s = other ↔ Reclaim.TrimSafe s other) ∧
    (∀ reader root, s.live reader root → root.target.suffix = some (n + 1) →
      Reclaim.trimBound s < other) := by
  have bounds := (packet_cut_iff b.partition).mp b.available.1
  have applied := Nat.le_trans bounds.2.1 b.applied
  refine ⟨left.relocate right inj a.observed b.observed keep,
    right.pages.occurrences line inj b.observed right.terminal keep, ?_,
    Reclaim.replacement_bound basis applied, ?_⟩
  · intro p lo hi
    exact ⟨b.available.2 p lo hi, b.matchesHistory p (Nat.lt_of_le_of_lt bounds.1 lo) hi,
      Reclaim.recovery_suffix_reached basis lo (Nat.le_trans hi b.applied)⟩
  · intro reader root live pin
    exact Nat.lt_of_not_ge fun bound => Reclaim.suffix_blocker live pin moves applied
      ((Reclaim.trim_bound_iff applied).mp bound)

open RTDB.Core.EmbeddedSnapshot (Body retry decodeReceipt encodeReceipt) in
/-- Check the row and its retention conditions once, on the original
installation. Relocation transports them to the replacement's retry judge. -/
theorem Delivery.relocated_retry (left : Delivery line src linked n target)
    (right : Delivery line src linked other target) (inj : ChainInjective H)
    (early : left.last ≤ t) (late : right.last ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through)
    {m : Material} {d : Directory A} (installed : left.result = some (m, d))
    (turn : Retained.Turn A) (original : Retained.Request) (pos : Core.Pos) (time : Core.Time)
    (body : Body A) (presented : Core.Digest) (same : turn.request.slot = original.slot)
    {units : List Core.Digest} (row : d.lookup original.slot =
      some ⟨pos, time, some ⟨original, body.recorded.decision, units⟩⟩)
    (live : Retained.reached d.floor original.slot.horizon = false)
    (kept : Retained.lapsed d.floor original.slot time turn.retention = false)
    (free : turn.pending.any (Retained.joins turn.request.slot) = false)
    (ready : turn.ready d.resumeState = true) :
    right.result.map (fun v => Retained.judge v.2.resumeState turn) =
      some (.answer (retry [] presented (decodeReceipt (encodeReceipt [] (.comparable pos body))))) ↔
      (presented = body.fingerprint ↔ turn.request = original) := by
  rw [← left.relocate right inj early late keep, installed]
  simp only [Option.map_some, Option.some.injEq]
  exact SnapshotComparison.retry_iff d turn original pos time body presented same row live kept free ready

open _root_.Logkeeper.Keeper.DoubleBuffer _root_.Logkeeper.Ideal.WalRestart

/-- Only the pair comes from the reporting disk. The claim and later
packet must be supplied separately from the same untrimmed history. -/
def assembleBirth (claim : B) (later : List B) (pair : Option ((Nat × B) × (Nat × B))) :=
  pair.bind fun entries =>
    if entries.1.1 = 2 ∧ entries.2.1 = 3 then
      some (claim :: entries.1.2 :: entries.2.2 :: later)
    else none

theorem surviving_birth {row : Nat → B} (input : HistoryA.PacketInput row)
    (limit : (input.packet.body input.codec).length ≤ 268435456)
    (lost : Nat → Bool) (budget : HistoryA.genesis.members.countP lost ≤ 1) :
    ∃ a ∈ HistoryA.reports (HistoryA.batch3 row), lost a.keeper = false ∧
      let sent := input.packet.body input.codec
      let b := HistoryA.batch3 row
      let g := Receipt.pairFlight (HistoryA.stamp b 1) (HistoryA.stamp b 2) (fun _ _ => sent) a.keeper
      ∃ old, Positioned input.codec.writePacked g 24 (36 + sent.length) (g.image input.codec 24) old ∧
        ∀ disk, PowerLoss old disk g.protectedEnd →
          assembleBirth (row 1) (HistoryA.suffix row).records
            (input.payload.reader.ticket input.codec disk 24) = some (HistoryA.birthPage row).records := by
  obtain ⟨a, member, alive, evidence⟩ := input.surviving_pair limit lost budget
  obtain ⟨_, _, _, old, placed, survives⟩ := evidence
  refine ⟨a, member, alive, old, placed, ?_⟩
  intro disk crash
  rw [(survives disk crash).2.1] <;> rfl

theorem wrong_pair (claim x y : B) (later : List B) :
    assembleBirth claim later (some ((2, x), (4, y))) = none ∧
    assembleBirth claim later none = none := ⟨rfl, rfl⟩

#print axioms Delivery.Direct.replacement
#print axioms Delivery.Direct.reacquire
#print axioms Delivery.relocated_retry
#print axioms surviving_birth
#print axioms wrong_pair

end
end RTDB.System.Multi.RecoveredImage
