import RTDB.Reclaim.Log
import RTDB.System.Multi.CheckpointCuts
import RTDB.System.Multi.SnapshotComparison
import RTDB.System.Multi.RetirementA
import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.InterruptedPublication
import RTDB.System.Multi.SuccessorRun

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

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open RTDB.Reclaim.Replacement
open RetirementA (TailSegment StepDisposition dropTail)
open SuccessorRun (through15 attested11 liveGen)

noncomputable section

/-- On the decided suspension branch the old floor was one, so the
writer's release limit is exactly the recorded read-through. Even a
successful attempt cannot bypass either bound. -/
theorem replacement_sweep {image : Core.ObjectName} (path : Handoff image 0 11 15)
    (readThrough : Nat) (attempt : TailSegment → StepDisposition) :
    let first : TailSegment := ⟨1, 1, 6⟩
    dropTail 11 (min (Reclaim.trimBound (pinned image 0 11 15)) readThrough)
      attempt [first] = [] ∧
    (dropTail 11 (min (Reclaim.trimBound (drained image 0 11 15)) readThrough)
      attempt [first] = [1] ↔ 6 ≤ readThrough ∧ attempt first = .dropped) := by
  intro first
  rw [path.heldBound, path.releasedBound]
  have last : first.«end» = 6 := rfl
  have name : first.id = 1 := rfl
  cases result : attempt first <;>
    by_cases read : 6 ≤ readThrough <;>
      simp [dropTail, result, last, name, Nat.le_min, read]

set_option maxRecDepth 8192 in
set_option maxHeartbeats 8000000 in
/-- Ideal member steps on the actual one-table extension. The two register
slots are observations of the same four writes. The old winning catalog
protects the new segment base. Its replacement covers the live trim.
The third member was never created. This does not model a completed
all-member RPC, native pack preparation, key lease expiry or unlink. -/
theorem replacement_disposal {R : Type} (row : Nat → R) (boundary b : R) (suffix : Nat → R)
    (image : Core.ObjectName) (a digest : Nat) :
    let s := through15 row boundary b suffix
    let batch := attested11 row boundary b suffix
    let reg := (RootPublication.pair a digest a digest).value
    let cp : Checkpoint (List R) R := ⟨11, batch.chain,
      history (SuccessorRun.through11 row boundary b suffix), .committed 2 batch⟩
    Handoff image 0 cp.through 15 ∧
    (reg.roots 6).winner = some a ∧
    (reg.roots cp.through).winner = some digest ∧
    cp.Verified HistoryA.hash [] s ∧
    ∃ t, Steps HistoryA.hash [] s t ∧ Reachable HistoryA.hash [] t ∧
      t.keys 1 = .deleted ∧ t.dropped 1 = true ∧
      (∀ p, ¬ SegmentOpenable t 1 p) ∧
      t.trimBase 1 2 = (finished 0 11).floor + 1 ∧
      t.trimBase 2 2 = (finished 0 11).floor + 1 ∧ ¬ t.Present 3 2 ∧
      (∀ p, p ≤ cp.through → ¬ SegmentOpenable t 2 p) ∧
      (∀ p, cp.through < p → p ≤ 15 → SegmentOpenable t 2 p) ∧
      history t = history s := by
  intro s batch reg cp
  have path := handoff image 0 11 15 (by decide) (by decide)
  obtain ⟨old, current, _⟩ :=
    RootPublication.both_slots a digest a digest
  have reach := SuccessorRun.reachable15 row boundary b suffix
  have kept : (Evidence.committed 2 batch).Retained s 11 := by
    intro loss lost
    change none = some loss at lost
    contradiction
  have later := by
    letI : DecidableEq (List R) := fun a b => Classical.propDecidable (a = b)
    exact _root_.Logkeeper.Composition.Published.installed_later HistoryA.inj
      (SuccessorRun.reachable11 row boundary b suffix) (SuccessorRun.installed11 row boundary b suffix)
      (SuccessorRun.steps15 row boundary b suffix) kept
  have verified : cp.Verified HistoryA.hash [] s := by
    letI : DecidableEq (List R) := fun a b => Classical.propDecidable (a = b)
    exact ⟨(SuccessorRun.verified11 row boundary b suffix).1,
      (_root_.Logkeeper.Composition.Published.verified_cut HistoryA.inj reach later).2⟩
  have coverage : (finished 0 11).floor ≤ cp.through := Nat.le_of_eq path.floor
  have one := Step.trim s 1 2 cp (finished 0 11).floor liveGen rfl (by decide)
    ⟨rfl, rfl⟩ verified coverage (show 11 ≤ 15 by decide) (show 7 ≤ 12 by decide)
  have both := (Steps.tail Steps.refl one).tail
    (.trim _ 2 2 cp (finished 0 11).floor liveGen rfl (by decide)
      ⟨rfl, rfl⟩ verified coverage (show 11 ≤ 15 by decide) (show 7 ≤ 12 by decide))
  have sealedAt : s.sealed 1 = some ⟨6, HistoryA.votes, 39⟩ := rfl
  have covered : 6 ≤ cp.through := show 6 ≤ 11 by decide
  have erased := both.tail (.dropKey _ 1 cp _ sealedAt verified covered)
  have steps := erased.tail (.drop _ 1 cp _ sealedAt verified covered rfl)
  refine ⟨path, old, current, verified, _, steps, ?_, rfl, rfl,
    fun _ => key_deleted_not_openable rfl, rfl, rfl, ?_, ?_, ?_, rfl⟩
  · exact steps.reachable reach
  · intro present
    have impossible : false = true := present.1
    cases impossible
  · rintro p hi ⟨_, _, g, hg, k, hk, created, _, floor, _⟩
    have same : liveGen = g := Option.some.inj hg
    subst g
    change k ∈ [1, 2, 3] at hk
    simp at hk
    rcases hk with rfl | rfl | rfl
    · exact Nat.not_succ_le_self 11 (Nat.le_trans (show 12 ≤ p from floor) hi)
    · exact Nat.not_succ_le_self 11 (Nat.le_trans (show 12 ≤ p from floor) hi)
    · have impossible : false = true := created
      cases impossible
  · intro p lo hi
    exact ⟨rfl, ⟨2, rfl⟩, liveGen, rfl, 1, by decide, rfl, rfl, lo, hi⟩

open RetirementA (Issued PublishedPack ManifestCovers LiveDropGate journalledDisposition)

set_option maxRecDepth 8192 in
set_option maxHeartbeats 8000000 in
/-- The sealed predecessor's own certificate uses the archive model's
digest, distinct from the committed chain of the live checkpoint.
Its log is a ghost witness. Issuance and published packs remain inputs.
The reader bound and the suspension reading both enter the same gate. -/
theorem replacement_journal {R : Type} (row : Nat → R) (boundary b : R) (suffix : Nat → R)
    {image : Core.ObjectName} (path : Handoff image 0 11 15)
    (a digest lease readThrough : Nat) (issued : Issued R) (manifest : List (PublishedPack R))
    (packs : ManifestCovers issued (through15 row boundary b suffix) HistoryA.genesis
      ⟨1, 1, 6⟩ manifest) :
    let s := through15 row boundary b suffix
    let seg : TailSegment := ⟨1, 1, 6⟩
    let cp : Checkpoint (NativeHistory.Digest R) R :=
      ⟨6, chainTo NativeHistory.link NativeHistory.seed (s.log 1) 6, s.log 1, .sealed 1⟩
    let reg := (RootPublication.pair a digest a digest).value
    let gate := fun limit => LiveDropGate issued a s seg HistoryA.genesis 2 cp
      reg.roots (min limit readThrough) false manifest
    let held := Reclaim.trimBound (pinned image 0 11 15)
    let free := Reclaim.trimBound (drained image 0 11 15)
    ¬ gate held ∧ (gate free ↔ 6 ≤ readThrough) ∧
    journalledDisposition (gate held) .absent (.retired lease) = (.stillNeeded, .absent) ∧
    (6 ≤ readThrough →
      journalledDisposition (gate free) .absent .pending = (.pending, .pending) ∧
      journalledDisposition (gate free) .absent (.retired lease) = (.dropped, .settled lease) ∧
      dropTail 6 (min free readThrough)
        (fun _ => (journalledDisposition (gate free) .absent (.retired lease)).1) [seg] = [1]) := by
  intro s seg cp reg gate held free
  have blocked : ¬ gate held := by
    intro admitted
    have le : 6 ≤ Reclaim.trimBound (pinned image 0 11 15) :=
      Nat.le_trans admitted.readerCovered (Nat.min_le_left _ _)
    rw [path.heldBound] at le
    exact (by decide : ¬ 6 ≤ 0) le
  have authorize : 6 ≤ readThrough → gate free := by
    intro read
    have floor : seg.«end» ≤ min free readThrough := by
      change 6 ≤ min (Reclaim.trimBound (drained image 0 11 15)) readThrough
      rw [path.releasedBound]
      exact Nat.le_min.mpr ⟨by decide, read⟩
    have sealedAt : s.sealed 1 = some ⟨6, HistoryA.votes, 39⟩ := rfl
    have verified : cp.Verified NativeHistory.link NativeHistory.seed s :=
      ⟨rfl, _, sealedAt, rfl, rfl⟩
    exact (InterruptedPublication.boundary_retirement a digest a digest issued s seg
      HistoryA.genesis 2 cp (min free readThrough) lease manifest rfl (by decide : 2 ≠ 1)
      ⟨liveGen, 39, rfl, rfl, rfl⟩ ⟨_, sealedAt, rfl⟩ rfl rfl rfl verified floor
      ⟨1, rfl⟩ packs).2.1
  refine ⟨blocked, ⟨fun h => Nat.le_trans h.readerCovered (Nat.min_le_right _ _), authorize⟩,
    ?_, ?_⟩
  · simp [journalledDisposition, blocked]
  · intro read
    have admitted := authorize read
    have covered : seg.«end» ≤ min 6 (min free readThrough) :=
      Nat.le_min.mpr ⟨Nat.le_refl 6, admitted.readerCovered⟩
    have name : seg.id = 1 := rfl
    simp [dropTail, covered, journalledDisposition, admitted, RetirementA.beginLedger,
      RetirementA.settleLedger, name]

end
end RTDB.System.Multi.RecoveredImage
