import RTDB.Link.Generated
import RTDB.Reclaim.SegmentArchive

namespace RTDB.Link.segment_archive

open RTDB.Reclaim

def recallOf : SegmentArchive.Cache → Recall
  | .miss => .Unknown
  | .hit => .Proven
  | .corrupt => .Contradicted

theorem link_recalled (held : Option Nat) (asked : Nat) :
    recalled held asked = recallOf (SegmentArchive.cacheDecision held asked) := by
  cases held with
  | none => simp [recalled, SegmentArchive.cacheDecision, recallOf]
  | some start =>
    by_cases h : start = asked <;> simp [recalled, SegmentArchive.cacheDecision, recallOf, h]

def readingOf : Told → SegmentArchive.Reading
  | .Described => .described
  | .Nothing => .empty
  | .Unreachable => .unreachable
  | .Gone => .gone
  | .Refused => .refused

theorem link_silent (told : Told) :
    silent told ↔ SegmentArchive.mayConsult (readingOf told) := by
  cases told <;> simp [silent, readingOf, SegmentArchive.mayConsult]

theorem link_answer {T E : Type} [Nonempty T] [Nonempty E]
    (archived : Option T) (keepers : Except E (Option T)) :
    answer archived keepers = SegmentArchive.answer archived keepers := by
  cases archived <;> rfl

#print axioms link_recalled
#print axioms link_silent
#print axioms link_answer
#print axioms SegmentArchive.hit_exactly
#print axioms SegmentArchive.no_evidence_preserves_refusal
#print axioms SegmentArchive.a_refusal_stands

end RTDB.Link.segment_archive
