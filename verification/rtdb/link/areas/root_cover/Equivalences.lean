import RTDB.Link.Generated
import RTDB.System.Compose.CutCoverage

/-! What one table lacks at a flush cut. `fold-persisted/src/live/coverage.rs` states `decide` over these four
functions; they are the ones of Lean `CutCoverage`, whose `rootable_iff` reads them as `GroupCut.Rootable`. -/

namespace RTDB.Link.root_cover

open RTDB.System.Compose

theorem link_lives (oldest : Option Nat) (cut : Nat) :
    lives oldest cut ↔ CutCoverage.liveThrough oldest cut = true := by
  cases oldest <;> simp [lives, CutCoverage.liveThrough]

theorem link_reaches (flushed : Option Nat) (cut : Nat) :
    reaches flushed cut ↔ CutCoverage.reachesCut flushed cut = true := by
  cases flushed <;> simp [reaches, CutCoverage.reachesCut]

theorem link_owes (oldest flushed : Option Nat) (cut : Nat) :
    owes oldest flushed cut ↔ CutCoverage.needsFile oldest flushed cut = true := by
  cases oldest <;> cases flushed <;>
    simp [owes, lives, reaches, CutCoverage.needsFile, CutCoverage.liveThrough, CutCoverage.reachesCut]

theorem link_timed_spec (flushed : Option Nat) (cut : Nat) :
    timed_spec flushed cut = CutCoverage.timesLeave flushed cut := by
  cases flushed <;> simp [timed_spec, CutCoverage.timesLeave]

#print axioms link_lives
#print axioms link_reaches
#print axioms link_owes
#print axioms link_timed_spec

end RTDB.Link.root_cover
