import RTDB.System.Multi.ProducedIncorporation
import RTDB.System.Multi.NativeReplay
import RTDB.System.Multi.ResidualReplay

set_option autoImplicit false

namespace RTDB.System.Multi.Incorporation

open RecoveredImage
open Compose.Database
open CheckpointMaterial (image output)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {V A : Type}

def firstGroup (old : Nat) : Chunk V A :=
  [.control 49 (.material (.catalog (.publication (CheckpointMaterial.boundaryOutput old)))),
   .control 50 .noop, .control 51 .noop]

theorem through_eleven (src : Source (Slot V) V A) (xs : List (Chunk V A))
    (initial : materialize src xs = some emptyMaterial) (old : Nat) :
    materialize src (xs ++ [firstGroup old]) = some (prior old) := by
  unfold materialize at initial ⊢
  rw [List.foldl_append, initial]
  rfl

/-- Only the historical derivation uses the retained owner. Its source
must agree with that interpretation on the seven delivered occurrences.
There is no demand for a control-only codec on the transactions. -/
theorem native (run : ProducedSuffix.Run (Slot V)) (e : NativeControl.Encoding V)
    (same : run.codec = NativeControl.codec e)
    (data : (run.input.data.map fun f => f.stored.digest) = some (HistoryA.digest 8))
    (src : Source (Slot V) V A) (xs : List (Chunk V A))
    (count : xs.flatten.length = 8) (initial : materialize src xs = some emptyMaterial)
    (agrees : ∀ n, 9 ≤ n → n ≤ 15 → ∀ f, run.input.suffix n = some f →
      src.codec.read src.basis f =
        (NativeControl.recordCodec (A := A) e (NativeReplay.owner run)).read HistoryA.basis f) :
    (∃ frames : List (Core.Framed V),
      [run.input.suffix 9, run.input.suffix 10, run.input.suffix 11] = frames.map some ∧
      linkedA 8 frames = true ∧
      frames.mapM (src.codec.read src.basis) = some (firstGroup run.input.oldDigest)) ∧
    Selected run src (xs ++ [firstGroup run.input.oldDigest]) := by
  obtain ⟨a, b, c, slots, _, _, _, links, read⟩ :=
    NativeReplay.three (A := A) run e same data
  obtain ⟨d, f, g, k, post, pd, pf, pg, pk, _, parsed⟩ :=
    NativeReplay.four (A := A) run e same
  constructor
  · refine ⟨[a,b,c], slots, links, ?_⟩
    simp at slots
    simpa only [List.mapM_cons, List.mapM_nil, agrees 9 (by decide) (by decide) a slots.1,
      agrees 10 (by decide) (by decide) b slots.2.1,
      agrees 11 (by decide) (by decide) c slots.2.2, firstGroup] using read
  · refine selected run src _ [d,f,g,k] post ?_ ?_ (through_eleven src xs initial _) ?_
    · simp [pd, pf, pg, pk]
    · simp at post
      simpa only [List.mapM_cons, List.mapM_nil, agrees 12 (by decide) (by decide) d post.1,
        agrees 13 (by decide) (by decide) f post.2.1,
        agrees 14 (by decide) (by decide) g post.2.2.1,
        agrees 15 (by decide) (by decide) k post.2.2.2, four, controls] using parsed
    · simp [List.flatten_append, count, firstGroup]

variable {run : ProducedSuffix.Run (Slot V)} {src : Source (Slot V) V A}
  {xs : List (Chunk V A)}

/-- Read only 12–15 through the separate cold opening. The complete
directory is the proof-side correspondence view of the selected page.
Neither the producer's owner map nor a chain inverse is a reader input. -/
theorem Selected.cold (h : Selected run src xs) (e : NativeControl.Encoding V)
    (same : run.codec = NativeControl.codec e) (c : ControlOpening.Cold V)
    (faithful : NativeReplay.Faithful run c) (floor : Nat) (kept : floor ≤ 11)
    (openFrame : Nat → Slot V → Option (FrameCoordinates × Core.Framed V))
    (auth : ∀ n, 12 ≤ n → n ≤ 15 → ∀ f, run.input.suffix n = some f →
      openFrame n (some f) = some (HistoryA.basis.coordinates, f))
    (tail : List (Chunk V A)) :
    let s := image run.input.oldDigest run.input.file xs
    (ResidualReplay.readPage HistoryA.basis openFrame (c.reader (A := A) e) linkedA
      floor 11 15 51 53 (output run.input.file) (lastFour run)).bind
      (fun rest => replay src (s.material, directory s.receipts) (rest :: tail)) =
      full src (xs ++ (four run.input.file :: tail)) := by
  intro s
  obtain ⟨a, b, d, f, slots, pa, pb, pd, pf, links, parsed⟩ :=
    NativeReplay.cold_four (A := A) run e same c faithful
  have present : lastFour run = [a,b,d,f].map some := slots
  have opened : pageFrames HistoryA.basis openFrame 11 (lastFour run) = some [a,b,d,f] := by
    simp at slots
    rw [present]
    change [(some a, 12), (some b, 13), (some d, 14), (some f, 15)].mapM
      (openSlot HistoryA.basis openFrame) = some [a,b,d,f]
    have one (n : Nat) (lo : 12 ≤ n) (hi : n ≤ 15) (x : Core.Framed V)
        (atPos : x.pos = n) (slot : run.input.suffix n = some x)
        (mapped : (HistoryA.basis.version n).isSome = true) :
        openSlot HistoryA.basis openFrame (some x, n) = some x := by
      simp [openSlot, auth n lo hi x slot, atPos, mapped]
    simp [List.mapM_cons, one 12 (by decide) (by decide) a pa slots.1 rfl,
      one 13 (by decide) (by decide) b pb slots.2.1 rfl,
      one 14 (by decide) (by decide) d pd slots.2.2.1 rfl,
      one 15 (by decide) (by decide) f pf slots.2.2.2 rfl]
  rw [ResidualReplay.read_four HistoryA.basis openFrame (c.reader (A := A) e)
    linkedA floor 11 15 51 53 (output run.input.file) (lastFour run)
    kept rfl present opened links parsed]
  exact h.restart tail

/-- In the typed surviving slice the reader cannot open even the final
covered control. Its empty remainder and the full historical result agree
at fifteen without a supplied reader answer or a fresh catalog retry. -/
theorem Selected.trimmed (h : Selected run src xs) (e : NativeControl.Encoding V)
    (same : run.codec = NativeControl.codec e)
    (openFrame : Nat → Slot V → Option (FrameCoordinates × Core.Framed V))
    (auth : ∀ n, 12 ≤ n → n ≤ 15 → ∀ f, run.input.suffix n = some f →
      openFrame n (some f) = some (HistoryA.basis.coordinates, f)) :
    let c := NativeReplay.surviving run
    let s := image run.input.oldDigest run.input.file xs
    let base := (s.material, directory s.receipts)
    (∀ f : Core.Framed V, f.pos ≤ 11 → c.openEntry f = none) ∧
    (ResidualReplay.readPage HistoryA.basis openFrame (c.reader (A := A) e) linkedA
      11 11 15 51 53 (output run.input.file) (lastFour run)).bind
      (fun rest => replay src base [rest]) = some base ∧
    full src (xs ++ [four run.input.file]) = some base := by
  intro c s base
  have historical : full src (xs ++ [four run.input.file]) = some base :=
    (h.restart []).symm
  exact ⟨(NativeReplay.trimmed (A := A) run e same).2,
    (h.cold e same c (NativeReplay.surviving_faithful run e same)
      11 (Nat.le_refl _) openFrame auth []).trans historical, historical⟩

end

end RTDB.System.Multi.Incorporation
