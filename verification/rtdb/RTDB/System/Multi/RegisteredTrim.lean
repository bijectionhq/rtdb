import RTDB.System.Multi.AdvanceRoot
import RTDB.System.Multi.RecoveryLoss
import RTDB.System.Multi.RewriteDrain
import RTDB.System.Multi.TrimCompletion

set_option autoImplicit false

namespace RTDB.System.Multi.RegisteredTrim

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.RegisterObservation (Scope observe exact_read)
open RTDB.Repr.Catalog.Pages (Codec)
open RootPublication (Plan margin)
open MultiRoot.Advance (plan book candidate object written disk winner selected transfer_iff suffix)
open PhysicalRetirement (ordinary_round repair18)
open RecoveryLoss (partialState)
open SuccessorRun (liveGen)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} (r : ProducedSuffix.L0 R) (codec : Codec FrozenClock.Clock)
  (control : Nat → R → R) (mark : Nat) (u : ProducedSuffix.Upload) (issued checked : Nat)

def scope : Scope Nat :=
  let s := repair18 r.row r.first r.data (suffix r codec control)
  let register := book r codec mark u issued checked
  ⟨r.material.db, s.pool, 2, s.ver, register.value.epoch, register.tag, register.value.latest⟩

/-- Neither the upload clock nor the physical head is the register tag.
Catching up a slot leaves the same pool, version and segment installed. -/
theorem generation (room : margin issued checked = true) :
    let s := repair18 r.row r.first r.data (suffix r codec control)
    s.head = .hot 2 ∧ s.gen 2 = some liveGen ∧ liveGen.writer = 2 ∧
    scope r codec control mark u issued checked = ⟨r.material.db, s.pool, 2, 2, 2, 6, 18⟩ := by
  intro s
  refine ⟨rfl, rfl, rfl, ?_⟩
  have first : r.initial.plan.closed = true :=
    (RootPublication.covered_iff r.initial.plan (by decide : 6 ≤ 8)).2 rfl
  have second : (MultiRoot.plan r).closed = true :=
    (RootPublication.covered_iff (MultiRoot.plan r) (by decide : 11 ≤ 12)).2 rfl
  have third : (plan r codec).closed = true :=
    (RootPublication.covered_iff (plan r codec) (Nat.le_refl 18)).2 rfl
  unfold scope book MultiRoot.book MultiRoot.prior RootAppend.Request.register
  simp only [Plan.finish, r.earlyFences.accepts, r.lateFences.accepts,
    (u.fences room).accepts, ite_true, Plan.registered, first, second, third] <;> rfl

variable [DecidableEq R] (keys : List (RootRef Nat (List R)))
  (policy : RootPolicy Nat (List R)) (noRoot : List R)


/-- Fixed successful publication and policy. A stale generation fails
even with all the bytes. A current sample cannot replace a missing key. -/
theorem scoped_iff
    (room : margin issued checked = true) (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (sample : Scope Nat) (caller : Nat) :
    let w := candidate r codec control mark
    let expected := scope r codec control mark u issued checked
    (caller = liveGen.writer ∧
      observe expected sample (winner r codec control mark u issued checked)
        (fun _ => RegisterObservation.carried (object r codec control mark) none) w.ref =
          some w.ref ∧
      Transfer (disk r codec control mark u issued checked keys) policy r.material.digest noRoot
        w (object r codec control mark)) ↔
      caller = 2 ∧ sample = expected ∧ w.ref ∈ keys := by
  intro w expected
  have shape := (generation r codec control mark u issued checked room).2.2.2
  have delivery := transfer_iff r codec control mark u issued checked keys policy noRoot
    room mask admits named
  rw [exact_read]
  constructor
  · rintro ⟨writer, ⟨same, _⟩, received⟩
    exact ⟨writer, same, delivery.mp received⟩
  · rintro ⟨writer, same, key⟩
    subst sample
    refine ⟨writer, ⟨rfl, rfl, ?_, ?_⟩, delivery.mpr key⟩
    · exact congrArg (fun x : Scope Nat => x.through) shape.symm
    · rw [(selected r codec control mark u issued checked room).2]
      simp [RegisterObservation.carried, object, w]

/-- Apply the exact selected delivery to the released graph and carry
its repaired branch to a fresh opening. The concrete cessation history
requires the matching session. Its correspondence to live observations,
including grant freshness and physical IO, is external. -/
theorem restart
    (room : margin issued checked = true) (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (same : r.gates.db = RewriteDrain.session)
    (continued : ∀ i, 7 ≤ i → i ≤ 9 → ServingAuthority.Live r.gates.samples r.gates.db i)
    (key : (candidate r codec control mark).ref ∈ keys) :
    let rows := suffix r codec control
    let s := MultiRoot.Advance.state r codec control 22
    let ready := repair18 r.row r.first r.data rows
    let t := partialState r.row r.first r.data rows
    let image := Core.ObjectName.mk RewriteDrain.session 18
    let w := candidate r codec control mark
    let expected := scope r codec control mark u issued checked
    r.material.db = 1 ∧ liveGen.writer = 2 ∧
    observe expected expected (winner r codec control mark u issued checked)
      (fun _ => RegisterObservation.carried (object r codec control mark) none) w.ref = some w.ref ∧
    RewriteDrain.successorSession ≠ RewriteDrain.session ∧
    Reclaim.Native.verifyLedger RewriteDrain.resumed = .ok () ∧
    Reclaim.trimBound (Reclaim.Replacement.drained image 11 18 22) = 18 ∧
    _root_.Logkeeper.TrimRound.plan liveGen.members 2 liveGen.base w.ref.through
      (fun _ => PhysicalRetirement.slotReply ready) (fun _ => false) 0 3 = .send 18 ∧
    Steps HistoryA.hash [] s t ∧ CheckpointCovers HistoryA.hash [] t 18 ∧
    ThirdTenure.Input t 22 ∧ Steps HistoryA.hash [] t (ThirdTenure.installed t 22) ∧
    ∃ next, Reclaim.apply (Reclaim.Replacement.installed image 11 18 22) none
        (.retain (.session RewriteDrain.successorSession) 2 (Reclaim.replayTarget 18)) = .ok next ∧
      next.reach (.obj image) ∧ ∀ p, 18 < p → p ≤ 22 →
        next.reach (.pos p) ∧ MemberHolds t 1 2 p ∧ SegmentOpenable t 2 p := by
  intro rows s ready t image w expected
  obtain ⟨writer, observed, received⟩ :=
    (scoped_iff r codec control mark u issued checked keys policy noRoot room mask admits named
      expected 2).mpr ⟨rfl, rfl, key⟩
  obtain ⟨_, fresh, resumed, _, _, next, take, _, obj, tail⟩ :=
    RewriteDrain.fresh_reader r codec same continued
  have permission := (RewriteDrain.survivors r codec).1
  rw [same] at permission
  obtain ⟨_, steps, cover, retired, send, _⟩ :=
    ordinary_round r.row r.first r.data rows permission received
  have input := RecoveryLoss.input r.row r.first r.data rows retired
  refine ⟨r.gates.database, writer.symm, observed, fresh, resumed, permission.releasedBound, send,
    steps, cover, input, ThirdTenure.path input, next, take, obj, ?_⟩
  intro p lo hi
  have held : MemberHolds t 1 2 p := ⟨rfl, rfl, lo, hi⟩
  exact ⟨tail p lo hi, held, rfl, ⟨2, rfl⟩, liveGen, rfl, 1, by decide, held⟩

end
end RTDB.System.Multi.RegisteredTrim
