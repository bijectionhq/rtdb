import RTDB.System.Multi.Incorporation
import RTDB.System.Multi.ProducedSuffix

set_option autoImplicit false

namespace RTDB.System.Multi.Incorporation

open RecoveredImage
open Compose.Database
open CheckpointMaterial (image output)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {V A : Type}

def four (f : Repr.Catalog.File) : Chunk V A := controls 51 53 (output f)

def prior (old : Nat) : Material := ⟨⟨CheckpointMaterial.before old, []⟩, [], []⟩

def lastFour (run : ProducedSuffix.Run (Slot V)) :=
  [run.input.suffix 12, run.input.suffix 13, run.input.suffix 14, run.input.suffix 15]

/-- The selected replacement consumes the predecessor. An ordinary L0
append that retains file 1 does not have this material interpretation. -/
structure Selected (run : ProducedSuffix.Run (Slot V)) (src : Source (Slot V) V A)
    (xs : List (Chunk V A)) : Prop where
  count : xs.flatten.length = 11
  covered : materialize src xs = some (prior run.input.oldDigest)
  present : ∃ frames : List (Core.Framed V), lastFour run = frames.map some ∧
    frames.map Core.Framed.pos = [12, 13, 14, 15] ∧
    frames.mapM (src.codec.read src.basis) = some (four run.input.file)
  cut : run.input.own (run.input.suffix 12) = some (48, run.input.seal)
  file : run.input.readTable (run.input.suffix 13) = some (1, output run.input.file)
  ordered : Ordered src 11 (prior run.input.oldDigest) (four run.input.file) [13]
    (image run.input.oldDigest run.input.file xs).material
  duplicate : change src.db src.table (image run.input.oldDigest run.input.file xs).material
    ⟨53, .catalog (.publication (output run.input.file))⟩ = none

private theorem fresh (x : PublishedSuccessor.Input (Slot V)) (src : Source (Slot V) V A)
    (xs : List (Chunk V A)) :
    change src.db src.table (prior x.oldDigest) ⟨53, .catalog (.publication (output x.file))⟩ =
      some (image x.oldDigest x.file xs).material := by
  have ok : Repr.Catalog.publish (CheckpointMaterial.before x.oldDigest) 53 (output x.file) =
      (CheckpointMaterial.hot x.oldDigest x.file, .applied) :=
    (CheckpointMaterial.admitted x.oldDigest x.fileDigest).2.1
  simp only [prior, change, Repr.Catalog.step, ok] <;> rfl

theorem selected (run : ProducedSuffix.Run (Slot V)) (src : Source (Slot V) V A)
    (xs : List (Chunk V A)) (frames : List (Core.Framed V))
    (slots : lastFour run = frames.map some)
    (pos : frames.map Core.Framed.pos = [12, 13, 14, 15])
    (parsed : frames.mapM (src.codec.read src.basis) = some (four run.input.file))
    (covered : materialize src xs = some (prior run.input.oldDigest))
    (count : xs.flatten.length = 11) : Selected run src xs := by
  refine ⟨count, covered, ⟨frames, slots, pos, parsed⟩, run.decoded.cut, run.decoded.tableB,
    four_ordered src 11 51 53 _ rfl (fresh run.input src xs), ?_⟩
  exact (CheckpointMaterial.incorporated xs src.db run.input.oldDigest run.input.file).2

variable {run : ProducedSuffix.Run (Slot V)} {src : Source (Slot V) V A}
  {xs : List (Chunk V A)}

theorem Selected.factor (h : Selected run src xs) :
    Nonempty (Factor src 11 xs (lastFour run) [13]
      (image run.input.oldDigest run.input.file xs).material []) := by
  obtain ⟨frames, delivered, positions, parsed⟩ := h.present
  refine ⟨⟨_, h.count, h.covered, frames, delivered, ?_, four run.input.file, ?_, h.ordered⟩⟩
  · have length : frames.length = 4 := by simpa using congrArg List.length positions
    rw [positions, length]
    rfl
  · rw [List.append_nil]
    exact parsed

theorem Selected.restart (h : Selected run src xs) (tail : List (Chunk V A)) :
    let s := image run.input.oldDigest run.input.file xs
    replay src (s.material, directory s.receipts) tail =
      full src (xs ++ (four run.input.file :: tail)) :=
  h.ordered.restart h.covered tail

theorem Selected.only_thirteen (h : Selected run src xs) {positions : List Nat}
    {result : Material}
    (other : Ordered src 11 (prior run.input.oldDigest) (four run.input.file)
      positions result) : positions = [13] ∧
      result = (image run.input.oldDigest run.input.file xs).material :=
  ⟨h.ordered.charges other, Option.some.inj (other.fold.1.symm.trans h.ordered.fold.1)⟩

/-- A second strict pass at the very same occurrence fails even with a
different proposed list of charges or a different proposed final image. -/
theorem Selected.no_second_charge (h : Selected run src xs) (rest : Chunk V A)
    (positions : List Nat) (result : Material) :
    ¬ Ordered src 12 (image run.input.oldDigest run.input.file xs).material
      (.control 53 (.material (.catalog (.publication (output run.input.file)))) :: rest)
      positions result := by
  apply refused
  change (change src.db src.table (image run.input.oldDigest run.input.file xs).material
    ⟨53, .catalog (.publication (output run.input.file))⟩).bind (fun m =>
      some { m with owed := outstanding src.db 53 src.ledger m.owed }) = none
  rw [h.duplicate] <;> rfl

/-- Feed the maintained checkpoint constructor. Store correspondence and
journal identity are independent of the scoped section reader. The seal
comes from the producing timeline, never from an inverse of a cold frame. -/
theorem checkpoint (h : Selected run src xs) (journal : Journal V)
    (store : RecoveredImage.Store A (List (Slot V)))
    (slice : (journal.view.history.drop 11).take 4 = lastFour run)
    (scope : src.db = run.input.db) (table : src.table = 1) (basis : src.basis = HistoryA.basis)
    (pages : store.digest (writePages (image run.input.oldDigest run.input.file xs)) =
      run.input.written.catalog)
    (hash : store.hash run.input.written = run.input.digest run.input.written)
    (canonical : store.validHeader run.input.written)
    (encoded : store.validPages (writePages (image run.input.oldDigest run.input.file xs)))
    (observed : some (store.register run.input.db 11) = run.input.current) :
    Nonempty (Incorporated journal
      (SuccessorRun.line run.input.row run.input.first run.input.data run.input.suffix)
      src store 5 11 xs (image run.input.oldDigest run.input.file xs).material
      run.input.candidate.ref) := by
  obtain ⟨frames, delivered, positions, parsed⟩ := h.present
  refine ⟨{
    plan := RootPublication.single run.input.base.catalog
    publication := PublishedSuccessor.publication run.input run.decoded src store xs
      scope basis pages hash canonical encoded observed
    tip := rfl
    start := rfl
    group := by rw [table] <;> rfl
    suffix := slice
    own := run.input.own
    transaction := 48
    batchSeal := run.input.seal
    cut := h.cut
    endAt := rfl
    chain := rfl
    attested := rfl
    readTable := run.input.readTable
    table := rfl
    output := output run.input.file
    file := ?_
    version := 53
    logical := by rw [basis] <;> rfl
    frames := frames
    delivered := slice.trans delivered
    positions := positions
    parsed := parsed
    before := prior run.input.oldDigest
    prior := h.covered
    clear := rfl
    unpinned := rfl
    replacement := run.input.file
    single := rfl
    base := rfl
    high := rfl
    adjacent := rfl
    markers := rfl
    erase := rfl
    admitted := fresh run.input src xs }⟩
  rw [table]
  exact h.file

end

end RTDB.System.Multi.Incorporation
