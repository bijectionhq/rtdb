import RTDB.Link.Generated
import RTDB.Read.SectionHistory
import RTDB.Read.SectionStatus

namespace RTDB.Link.section_status

open RTDB.Read.SectionStatus

theorem link_section_status_spec (advertised : Bool) (lastWritten : Option Nat) (generation : Nat) :
    section_status_spec advertised lastWritten generation = status advertised lastWritten generation := by
  cases advertised <;> cases lastWritten <;> simp [section_status_spec, status]

/-- The mark of a live segment, whose entries the Rust step does not see. -/
theorem link_segment_covers_spec {Version : Type} (segment : RTDB.Read.SectionHistory.Segment Version) (generation : Nat) :
    segment_covers_spec segment.last segment.complete generation ↔ segment.covers generation = true := by
  obtain ⟨last, entries, complete⟩ := segment
  cases last <;> cases complete <;>
    simp [segment_covers_spec, RTDB.Read.SectionHistory.Segment.covers, RTDB.Read.SectionHistory.Segment.below]

/-- A write moves the mark as `Segment.step` does. `a_write_keeps_the_segment` takes the step from there. -/
theorem link_marked_spec {Version : Type} (segment : RTDB.Read.SectionHistory.Segment Version)
    (wrote : RTDB.Read.SectionHistory.Wrote Version) (generation : Nat) :
    marked_spec segment.last segment.complete wrote.indexed wrote.position generation ↔
      (segment.step generation wrote).complete = true := by
  obtain ⟨position, indexed, derives⟩ := wrote
  cases indexed with
  | true => simpa [marked_spec, RTDB.Read.SectionHistory.Segment.step] using link_segment_covers_spec segment generation
  | false => simp [marked_spec, RTDB.Read.SectionHistory.Segment.step]

#print axioms link_section_status_spec
#print axioms link_segment_covers_spec
#print axioms link_marked_spec

end RTDB.Link.section_status
