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

/-- Every reached position propagates to the applied tip along the log
chain. Test the endpoint in the full closure, including indirect edges.
Zero is excluded because TrimSafe quantifies only positive positions. -/
theorem crossing {s : Reclaim.State} {cut : Nat} (positive : 0 < cut) (applied : cut ≤ s.head) :
    cut ≤ Reclaim.trimBound s ↔ ¬ s.reach (.pos cut) := by
  constructor
  · exact fun bound => Reclaim.trim_bound_safe s cut positive bound
  · intro clear
    apply Reclaim.trim_bound_max applied
    intro p _ hi reached
    have path := (Reclaim.chain_closure (Nat.le_trans hi applied) (.pos cut)).mpr
      ⟨cut, rfl, hi, applied⟩
    apply clear
    refine Reclaim.closure_least (edges := Reclaim.chain s.head) (closed := s.reach)
      (fun x (here : x = .pos p) => here.symm ▸ reached) ?_ _ path
    rintro x y seen ⟨n, rfl, rfl, before⟩
    exact .edge seen (.inr (.inr ⟨n, rfl, rfl, before⟩))

/-- At the ordinary publication, require a usable clock image together
with replay permission. The census is over the supplied ledger, not the
catalog inventory. No independent opening or trim-bound premise remains. -/
theorem advance_iff
    (room : margin issued checked = true) (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (sample : Scope Nat) (caller : Nat) (delivered : List (Nat × Nat))
    (s : Reclaim.State) (head : s.head = 22) :
    let w := candidate r codec control mark
    let expected := scope r codec control mark u issued checked
    let d := disk r codec control mark u issued checked keys
    let t := MultiRoot.Advance.tree r codec
    let read := MultiRoot.Advance.reader r codec control mark u issued checked 18
      (Repr.Catalog.Pages.checkpointPages r.material.hash r.material.enc t) delivered
    (caller = liveGen.writer ∧
      observe expected sample (winner r codec control mark u issued checked)
        (fun _ => RegisterObservation.carried (object r codec control mark) none) w.ref =
          some w.ref ∧
      Transfer d policy r.material.digest noRoot w (object r codec control mark) ∧
      Opens d policy r.material.digest noRoot w read (t, [GuardedClock.payload]) ∧
      18 ≤ Reclaim.trimBound s) ↔
      caller = 2 ∧ sample = expected ∧ w.ref ∈ keys ∧ (r.material.db, 3) ∈ delivered ∧
      ¬ s.reach (.pos 18) := by
  intro w expected d t read
  have scoped := scoped_iff r codec control mark u issued checked keys policy noRoot
    room mask admits named sample caller
  have permission := crossing (s := s) (by decide : 0 < 18) (by rw [head]; decide)
  have files := MultiRoot.Advance.opened r codec control mark u issued checked keys policy
    noRoot room mask admits named
  constructor
  · rintro ⟨writer, seen, received, opened, bound⟩
    obtain ⟨owner, current, key⟩ := scoped.mp ⟨writer, seen, received⟩
    refine ⟨owner, current, key, ?_, permission.mp bound⟩
    apply Classical.byContradiction
    intro absent
    have missing : RootOpening.selected d w.ref read = none :=
      (files key 18 (Nat.le_refl _) delivered).2.1 absent
    have ready := RootOpening.selected_ready opened
    rw [missing] at ready
    cases ready
  · rintro ⟨owner, current, key, copied, clear⟩
    obtain ⟨writer, seen, received⟩ := scoped.mpr ⟨owner, current, key⟩
    exact ⟨writer, seen, received, (files key 18 (Nat.le_refl _) delivered).1 copied,
      permission.mpr clear⟩

namespace Replica

open Reclaim.ReplicaTrimAdmission
open Reclaim.Replacement (finished)

/-- Continue the exact replica admission state returned by Handoff.successor.
The live reader vetoes every strict advance, even after publication.
Release, authorization and completion are distinct model steps. -/
theorem next_floor (k : Nat) (later : 18 < k) :
    let reading := setHold (finished 11 18) 2 (some 18)
    let published := { reading with checkpoint := k }
    let released := setHold published 2 none
    let reserved := { released with authorized := k }
    let done := { reserved with floor := max reserved.floor k }
    Reclaim.ReplicaTrimAdmission.Reachable reading ∧
    Reclaim.ReplicaTrimAdmission.Step reading published ∧ ¬ mayAuthorize published k ∧
    Reclaim.ReplicaTrimAdmission.Step published released ∧
    Reclaim.ReplicaTrimAdmission.Step released reserved ∧
    reserved.floor = 18 ∧ ¬ mayAcquire reserved 18 ∧
    Reclaim.ReplicaTrimAdmission.Step reserved done ∧ done.floor = k ∧
    Reclaim.ReplicaTrimAdmission.Reachable (setHold done 3 (some k)) := by
  intro reading published released reserved done
  have start : Reclaim.ReplicaTrimAdmission.Reachable reading :=
    ((RewriteDrain.handoff RewriteDrain.session).successor (by decide)
      RewriteDrain.successorSession).2.2.2.1
  have pub : Reclaim.ReplicaTrimAdmission.Step reading published := .publish _ k later.le
  have leave : Reclaim.ReplicaTrimAdmission.Step published released := .release _ 2
  have allow : mayAuthorize released k := by
    intro reader lowest held
    by_cases two : reader = 2 <;> by_cases one : reader = 1 <;>
      simp [two, one, released, published, reading, setHold, finished, Reclaim.Replacement.authorized,
      Reclaim.Replacement.unpinned, Reclaim.Replacement.waiting,
      Reclaim.Replacement.predecessor] at held
  have reserve : Reclaim.ReplicaTrimAdmission.Step released reserved :=
    .authorize _ k later.le (Nat.le_refl _) allow
  have finish : Reclaim.ReplicaTrimAdmission.Step reserved done := .complete _ k (Nat.le_refl _)
  have path := (((start.next pub).next leave).next reserve).next finish
  refine ⟨start, pub, fun ok => Nat.not_le_of_lt later (ok 2 18 rfl), leave, reserve,
    rfl, Nat.not_le_of_lt later, finish, Nat.max_eq_right later.le, ?_⟩
  exact path.next (.acquire _ 3 k rfl (Nat.le_refl _) (Nat.le_refl _))

end Replica

/-- For the next four-record window, the earlier reader and the
earlier recovery root are independent possible blockers. A new complete
root supplies the tail, but cannot discharge either dependency. -/
theorem twenty {s : Reclaim.State} {id : Nat}
    (head : s.head = 24) (basis : Reclaim.ClosureComplete s id 20) :
    (Reclaim.trimBound s = 20 ↔ ¬ s.reach (.pos 20)) ∧
    (∀ p, 20 < p → p ≤ 24 → s.reach (.pos p)) ∧
    (∀ i root, s.live i root → root.target.suffix = some 19 → Reclaim.trimBound s ≠ 20) ∧
    (∀ i, Reclaim.ClosureComplete s i 18 → Reclaim.trimBound s ≠ 20) := by
  have applied : 20 ≤ s.head := by rw [head]; decide
  have rule := crossing (by decide : 0 < 20) applied
  have exactCut := (Reclaim.replacement_bound basis applied).trans
    ((Reclaim.trim_bound_iff applied).symm.trans rule)
  refine ⟨exactCut, fun p lo hi =>
    Reclaim.recovery_suffix_reached basis lo (by rw [head]; exact hi), ?_, ?_⟩
  · intro i root live suffixAt eq
    exact Reclaim.suffix_blocker (after := 18) live suffixAt (by decide : 18 < 20)
      applied ((Reclaim.replacement_bound basis applied).mp eq)
  · intro i old eq
    exact exactCut.mp eq (Reclaim.recovery_suffix_reached old (by decide : 18 < 20) applied)

/-- Pair the selected opening with the actual repaired run. The same
released graph permits eighteen before the roster can dispatch it.
Reader two then protects nineteen, and member three still holds eighteen.
The later replica publication is a projection, not a received image. -/
theorem protected_restart
    (room : margin issued checked = true) (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (same : r.gates.db = RewriteDrain.session)
    (continued : ∀ i, 7 ≤ i → i ≤ 9 → ServingAuthority.Live r.gates.samples r.gates.db i)
    (key : (candidate r codec control mark).ref ∈ keys)
    (delivered : List (Nat × Nat)) (copied : (r.material.db, 3) ∈ delivered) :
    let rows := suffix r codec control
    let s := MultiRoot.Advance.state r codec control 22
    let t := partialState r.row r.first r.data rows
    let image := Core.ObjectName.mk RewriteDrain.session 18
    let tree := MultiRoot.Advance.tree r codec
    let read := MultiRoot.Advance.reader r codec control mark u issued checked 18
      (Repr.Catalog.Pages.checkpointPages r.material.hash r.material.enc tree) delivered
    let ask := fun x : Sys Nat Nat R Nat => _root_.Logkeeper.TrimRound.plan liveGen.members
      2 liveGen.base 18 (fun _ => PhysicalRetirement.slotReply x) (fun _ => false) 0 3
    let reading := Reclaim.ReplicaTrimAdmission.setHold (Reclaim.Replacement.finished 11 18)
      2 (some 18)
    Opens (disk r codec control mark u issued checked keys) policy r.material.digest noRoot
      (candidate r codec control mark) read (tree, [GuardedClock.payload]) ∧
    MultiRoot.Advance.durable r codec control mark (MultiRoot.candidate r).ref =
      some (MultiRoot.object r) ∧
    Reclaim.Native.verifyLedger RewriteDrain.resumed = .ok () ∧
    18 ≤ Reclaim.trimBound (Reclaim.Replacement.drained image 11 18 22) ∧
    ask s = .deferred ∧ ask (repair18 r.row r.first r.data rows) = .send 18 ∧
    Steps HistoryA.hash [] s t ∧ CheckpointCovers HistoryA.hash [] t 18 ∧
    MemberHolds t 3 2 18 ∧ ThirdTenure.Input t 22 ∧
    ¬ Reclaim.ReplicaTrimAdmission.mayAuthorize { reading with checkpoint := 20 } 20 ∧
    ∃ next, Reclaim.apply (Reclaim.Replacement.installed image 11 18 22) none
        (.retain (.session RewriteDrain.successorSession) 2 (Reclaim.replayTarget 18)) = .ok next ∧
      next.reach (.obj image) ∧ Reclaim.trimBound next < 19 ∧
      ∀ p, 18 < p → p ≤ 22 → next.reach (.pos p) ∧ MemberHolds t 1 2 p ∧ SegmentOpenable t 2 p := by
  intro rows s t image tree read ask reading
  have path := RewriteDrain.handoff RewriteDrain.session
  have clear := Reclaim.trim_bound_safe (Reclaim.Replacement.drained image 11 18 22)
    18 (by decide) (Nat.le_of_eq path.releasedBound.symm)
  obtain ⟨_, _, _, opened, bound⟩ :=
    (advance_iff r codec control mark u issued checked keys policy noRoot room mask admits named
      (scope r codec control mark u issued checked) 2 delivered
      (Reclaim.Replacement.drained image 11 18 22) rfl).mpr ⟨rfl, rfl, key, copied, clear⟩
  obtain ⟨_, _, _, _, resumed, _, send, steps, cover, input, _, next, take, obj, tail⟩ :=
    restart r codec control mark u issued checked keys policy noRoot room mask admits named
      same continued key
  refine ⟨opened, (MultiRoot.Advance.retained r codec control mark).1, resumed, bound,
    (PhysicalRetirement.ordinary_queries r.row r.first r.data rows).2.1, send, steps, cover,
    ⟨rfl, rfl, (by decide : 7 ≤ 18), Nat.le_refl _⟩, input,
    (Replica.next_floor 20 (by decide)).2.2.1, next, take, obj, ?_, tail⟩
  exact Nat.lt_of_not_ge fun passed =>
    Reclaim.trim_bound_safe next 19 (by decide) passed (tail 19 (by decide) (by decide)).1

end
end RTDB.System.Multi.RegisteredTrim
