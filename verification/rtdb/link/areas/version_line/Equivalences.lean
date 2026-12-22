import RTDB.Link.Generated
import RTDB.Log.StreamBasis

/-! The replay stream's version line. `history/src/frame_header/version_line.rs` `version` is what
`FrameCoordinates::version` computes for every replayed frame, and `alignment` is what `FrameCoordinates::aligned_at`
fixes at an authenticated predecessor cut. At a supported Home basis (a nonnegative offset that fits `i64`) they are
Lean `StreamBasis.version` and `StreamBasis.alignedAt`, so the frontier `roots::on_stream` compares a publication with
is the stream's version of its cut in the sense `NativeOpening.mapped_of_onStream` uses. -/

namespace RTDB.Link.version_line

theorem link_version (basis : StreamBasis) (p : Nat) :
    version p (basis.offset : Int) = basis.version p := by
  have bound := basis.bounded
  unfold version StreamBasis.version
  split <;> split
  · have cast : (p : Int) + (basis.offset : Int) = ((p + basis.offset : Nat) : Int) := by omega
    rw [cast, clipUnsigned_nat 64 _ (by omega)]
  · exfalso; omega
  · exfalso; omega
  · rfl

theorem link_alignment (p v : Nat) (bounded : v < 2 ^ 64) :
    alignment p v = (StreamBasis.alignedAt p v).map (fun basis => (basis.offset : Int)) := by
  unfold alignment StreamBasis.alignedAt
  split <;> split
  · simp only [Option.map, Option.some.injEq]
    omega
  · exfalso; omega
  · exfalso; omega
  · rfl

#print axioms link_version
#print axioms link_alignment

end RTDB.Link.version_line
