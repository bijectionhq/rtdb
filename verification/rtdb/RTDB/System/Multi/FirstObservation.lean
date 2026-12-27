import RTDB.Log.RootStore
import RTDB.Log.RootObservation
import RTDB.System.Multi.FirstPublication
import RTDB.System.Multi.ProducedPackets
import RTDB.System.Multi.UploadedSuccessor
import RTDB.System.Multi.SecondFlush

set_option autoImplicit false

namespace RTDB.System.Multi.FirstObservation

open FirstPublication
open UploadedSuccessor (predecessorObject firstStore)
open _root_.RTDB.System.Multi.RegisterObservation (carried)
open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootRef Transfer receiver uploaded_transfer)
open RTDB.Log.RootObservation (Scope exact_read observe)
open _root_.Logkeeper.Composition.Published
open RootPublication
open PublishedSuccessor (Input)

noncomputable section

set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R : Type} (x : Input R)

def state := SuccessorRun.through11 x.row x.first x.data x.suffix

def read :=
  (root x).plan.readback 46 (x.tag x.old) (FirstPublication.initial R) x.earlier (history (state x))
    x.table x.sectionAt (x.reserve 8 (by decide) (by decide)).window.position
    (x.reserve 9 (by decide) (by decide)).window.position
    (x.reserve 10 (by decide) (by decide)).window.position

variable (run : ProducedSuffix.Run R)

theorem completed :
    Result run.input run.gates.a run.gates.early.debt run.gates.early.jobs :=
  complete run.input run.gates.a run.earlyFences rfl rfl _ _ run.gates.early.done

/-- The owner names a body at its slot. Recover that body from the reported
packet with the keeper's actual predecessor, before any subsequent append. -/
theorem reported (i : Nat) (hi : i < 7) (prev : R) (body : ProducedSuffix.Control R)
    (entry : run.owner (8 + i + 1) = some (prev, body)) :
    let n := 8 + i + 1
    let s := SuccessorRun.controlState run.row run.first run.data run.suffix n
    Committed s 2 n ∧ Acked s 2 n ∧ run.codec.read run.owner (history s n) = some body := by
  obtain ⟨_, _, committed, ack, _, actual, owner, decoded⟩ :=
    ProducedPackets.durable run i hi
  have same : actual = body := congrArg Prod.snd (Option.some.inj (owner.symm.trans entry))
  exact ⟨committed, ack, same ▸ decoded⟩

/-- Only the three reported packets up to eleven participate.
No interpretation of the Own seal or any later control is required. -/
theorem readback :
    Committed (state run.input) 2 11 ∧ Acked (state run.input) 2 11 ∧
    read run.input = some (run.input.prior.value.roots 6) ∧
    ((read run.input).bind fun slot => slot.winner) = some (run.input.tag run.input.old) := by
  have table := reported run 0 (by decide) run.data (.table run.gates.a.entry) rfl
  have pub := reported run 1 (by decide) run.nine (.sectionAt run.initial.publish) rfl
  have cov := reported run 2 (by decide) run.ten (.sectionAt run.initial.cover) rfl
  have file : run.input.table (history (state run.input) 9) = some 1 := by
    have row : run.codec.read run.owner (history (state run.input) 9) =
        some (.table run.gates.a.entry) := table.2.2
    change (run.readTable (history (state run.input) 9)).map Prod.fst = some 1
    rw [ProducedSuffix.Run.readTable, row] <;> rfl
  have ten : run.sectionAt (history (state run.input) 10) = some run.initial.publish := by
    have row : run.codec.read run.owner (history (state run.input) 10) =
        some (.sectionAt run.initial.publish) := pub.2.2
    rw [ProducedSuffix.Run.sectionAt, row] <;> rfl
  have eleven : run.sectionAt (history (state run.input) 11) = some run.initial.cover := by
    have row : run.codec.read run.owner (history (state run.input) 11) =
        some (.sectionAt run.initial.cover) := cov.2.2
    rw [ProducedSuffix.Run.sectionAt, row] <;> rfl
  have files : (List.range' 9 1).mapM (fun n => run.input.table (history (state run.input) n)) = some [1] := by
    change [9].mapM (fun n => run.input.table (history (state run.input) n)) = some [1]
    simp [List.mapM_cons, file]
  have same : read run.input = some (run.input.prior.value.roots 6) := by
    unfold read
    rw [Reservation.next, Reservation.next, Reservation.next]
    exact RegisterObservation.registeredSlot (root run.input).plan 46 (run.input.tag run.input.old)
      (FirstPublication.initial R) run.input.earlier (history (state run.input))
      run.input.table run.input.sectionAt 6 run.input.prior rfl rfl files ten eleven
  exact ⟨cov.1, cov.2.1, same, RegisterObservation.readWinner same (completed run).winner⟩

private theorem observed (image : NativePublication.Tagged (List R)) (edit : image = x.prior)
    (accepted : x.earlier.accepts = true) :
    let next := SecondFlush.observed x.row x.first x.data x.suffix x.old 10
    next none = none ∧ (image.value.roots 6).winner = some (x.tag x.old) ∧
    next (some image) = some (x.tag x.old, SecondFlush.payload x.row x.first x.data x.suffix) := by
  intro next
  rw [edit]
  have won := x.priorWinner accepted
  exact ⟨by simp [next, SecondFlush.observed], won,
    SecondFlush.observedWinner x.row x.first x.data x.suffix x.old (x.tag x.old) x.prior won⟩

/-- Start with the table producer's batches frame.
Only their replay states agree. The frozen stamp is the predecessor’s.
The selected continuation distinguishes an absent response from a reread
of the very inventory edited after coverage. -/
theorem continuation :
    let filed := Schedule.step Schedule.fixed run.gates.a.reserve.writer (.file .batches)
    let published := Schedule.step Schedule.fixed filed (.publish false)
    let book := (root run.input).edit run.input.tag (FirstPublication.initial R)
      run.input.earlier [] run.gates.early.debt run.gates.early.jobs
    let next := SecondFlush.observed run.input.row run.input.first run.input.data run.input.suffix run.input.old 10
    filed.rs = SecondFlush.afterTable ∧
    filed.rs.stampFor SecondFlush.predecessor = FrozenPredecessor.recovered.stamp ∧
    published.rs = SecondFlush.afterRoot ∧
    (published.emit .beacon).rs = SecondFlush.tip ∧
    _root_.RTDB.Writer.RootLife.acceptsCoverage (root run.input).id published.rs.lsn
      (published.emit .beacon).rs.lsn (root run.input).id 10 = true ∧
    next none = none ∧ (book.value.roots 6).winner = some (run.input.tag run.input.old) ∧
    next (some book) = some (run.input.tag run.input.old,
      SecondFlush.payload run.input.row run.input.first run.input.data run.input.suffix) := by
  intro filed published book next
  have r := completed run
  have linked := (Schedule.coverage_after_publish
    (rs := SecondFlush.afterTable) (r := SecondFlush.predecessor) rfl run.input.old 11 (root run.input).id 10).2
    ⟨rfl, rfl, by decide⟩
  exact ⟨rfl, rfl, rfl, rfl, linked, observed run.input book r.edit run.decoded.early⟩

private theorem withheld (q : RootAppend.Request) (tag : Nat → List R) (checks : Checks)
    (debt : Nat) (prior image : NativePublication.Tagged (List R))
    (made : image = q.edit tag prior checks [] debt [.ran, .owed])
    (fences : RootAppend.Fences checks) (fresh : prior.value.epoch ≤ 2)
    (free : (prior.value.roots q.through).winner = none) (ordered : q.through ≤ q.start)
    (position : q.through = 6) : (image.value.roots 6).winner = none := by
  rw [made, ← position]
  exact (RootAppend.disposition q tag prior checks fences fresh free ordered [] debt [.ran, .owed]).2

/-- Branch after the identical file, put and publication.
An unarmed failure withholds the proposal and leaves eleven unused by
coverage. The later positive suffix is not appended on this branch. -/
theorem unarmed :
    let q := run.initial
    let debt := run.gates.early.debt
    let prior := FirstPublication.initial R
    let book := q.edit run.material.tag prior run.earlier [] debt [.ran, .owed]
    q.sections run.earlier [] debt [.ran, .owed] = [(10, q.publish)] ∧
    (book.value.roots 6).winner = none ∧
    (run.input.prior.value.roots 6).winner = some (run.input.tag run.input.old) := by
  intro q debt prior book
  have branch := RootAppend.disposition q run.material.tag prior run.earlier run.earlyFences
    (Nat.zero_le _) rfl (by decide : 6 ≤ 8) [] debt [.ran, .owed]
  exact ⟨branch.1, withheld q run.material.tag run.earlier debt prior book rfl run.earlyFences
    (Nat.zero_le _) rfl (by decide : 6 ≤ 8) rfl, (completed run).winner⟩

/-- Later control packets leave the sealed predecessor chain unchanged.
Use the very object retained by the second upload. -/
theorem installed (mark₆ : Nat) :
    let old := predecessorObject x mark₆
    old.witness.evidence.Installed HistoryA.hash [] (state x) 6 old.witness.ref.chain ∧
    old.bytes.catalog = x.tag x.old ∧ old.witness.ref.lastMasking = min mark₆ 6 :=
  ⟨.fence 1 ⟨6, HistoryA.votes, 39⟩ rfl, rfl, rfl⟩

def scope : Scope Nat := ⟨x.db, (state x).group, 2, (state x).ver, 2, x.prior.tag, 6⟩

/-- The caller samples the actual pool, head, register and optional pin together.
Neither the earlier reply nor a free resolver occurs in the transfer criterion.
The actual last_masking sample at put is independent of the later mask. -/
theorem transfer [DecidableEq R]
    (mark₆ : Nat) (actual : Scope Nat) (pin : Option (List R))
    (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (admits : policy.admits run.input.db (.sealed 1) 6 (predecessorObject run.input mark₆).witness.ref.chain)
    (named : (predecessorObject run.input mark₆).witness.ref.root ≠ noRoot)
    (keys : List (RootRef Nat (List R))) :
    let old := predecessorObject run.input mark₆
    let selected := observe (scope run.input) actual ((read run.input).bind fun slot => slot.winner)
      (fun _ => carried old pin) old.witness.ref
    Transfer (receiver selected (firstStore run.input mark₆) keys) policy run.input.digest noRoot old.witness old ↔
      actual = ⟨run.input.db, (state run.input).group, 2, 2, 2, 2, 6⟩ ∧
      (pin = none ∨ pin = some old.witness.ref.root) ∧ old.witness.ref ∈ keys := by
  intro old selected
  have r := completed run
  have check : old.witness.Checked policy :=
    ⟨Nat.zero_le _, Nat.min_le_right mark₆ 6, admits⟩
  have rule := uploaded_transfer (candidate := old.witness) (obj := old)
    (hash := run.input.digest) selected keys (fun _ => none) [] [] [] (by simp) check named check
    (show policy.ValidLoss none from trivial) rfl rfl
  have resolved : carried old pin (run.input.tag run.input.old) = some old.witness.ref ↔
      pin = none ∨ pin = some old.witness.ref.root := by
    change (if run.input.tag run.input.old = run.input.tag run.input.old ∧
      (pin = none ∨ pin = some old.witness.ref.root) then some old.witness.ref else none) = _ ↔ _
    constructor
    · split
      · rename_i ok
        exact fun _ => ok.2
      · intro impossible
        cases impossible
    · intro ok
      exact ite_eq_left ⟨rfl, ok⟩
  refine rule.trans ?_
  unfold selected
  rw [exact_read, (readback run).2.2.2, scope, r.generation]
  constructor
  · rintro ⟨⟨same, _, _, found⟩, delivered⟩
    exact ⟨same, resolved.mp found, delivered⟩
  · rintro ⟨same, allowed, delivered⟩
    subst actual
    exact ⟨⟨rfl, rfl, rfl, resolved.mpr allowed⟩, delivered⟩

end

end RTDB.System.Multi.FirstObservation
