import RTDB.Link.Generated
import RTDB.System.Compose.CutCoverage

/-! What one table lacks at a flush cut or after a rebuild.
`CutCoverage.rootable_iff` reads the live rows and batch times as `GroupCut.Rootable`. -/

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

theorem link_rebuild_gap_spec (first : Nat) (report : Option (Option Nat)) :
    rebuild_gap_spec first report = CutCoverage.rebuildGap first report := by
  cases report <;> rfl

theorem link_lacking_spec (prior : Option Nat) (pos cut : Nat) (found : Bool) :
    lacking_spec prior pos cut found = CutCoverage.recordLoss prior pos cut found := by
  cases prior with
  | none => cases found <;> simp [lacking_spec, CutCoverage.recordLoss, Option.getD]
  | some held =>
    by_cases earlier : held < pos
    · cases found <;> simp [lacking_spec, CutCoverage.recordLoss, Option.getD, earlier,
        Nat.min_eq_left (Nat.le_of_lt earlier)]
    · cases found <;> simp [lacking_spec, CutCoverage.recordLoss, Option.getD, earlier,
        Nat.min_eq_right (Nat.le_of_not_lt earlier)]

#print axioms link_rebuild_gap_spec
#print axioms link_lacking_spec
#print axioms CutCoverage.rebuildGap_clear
#print axioms CutCoverage.recordLoss_clear

#print axioms link_lives
#print axioms link_reaches
#print axioms link_owes
#print axioms link_timed_spec

end RTDB.Link.root_cover
