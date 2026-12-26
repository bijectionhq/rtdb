import RTDB.Link.Generated
import RTDB.Reclaim.SegmentArchive

namespace RTDB.Link.segment_archive

open RTDB.Reclaim

theorem link_archive_speaks (refused empty : Bool) :
    archive_speaks refused empty ↔ SegmentArchive.pageAnswers refused empty := by
  cases refused <;> cases empty <;> simp [archive_speaks, SegmentArchive.pageAnswers]

theorem link_archive_page_spec {T E : Type} [Nonempty T] [Nonempty E]
    (refused : Option E) (kept : List T) :
    archive_page_spec refused kept = SegmentArchive.archivePage refused kept := by
  cases refused <;> cases kept <;> simp [archive_page_spec, SegmentArchive.archivePage]

#print axioms link_archive_speaks
#print axioms link_archive_page_spec
#print axioms SegmentArchive.a_page_answers_with_all_its_seals
#print axioms SegmentArchive.an_empty_page_preserves_the_keeper_error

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

theorem link_same_pack (first last segment start stop id : Nat) :
    same_pack first last segment start stop id ↔ SegmentArchive.SamePack first last segment start stop id := by
  simp [same_pack, SegmentArchive.SamePack, and_assoc]

theorem link_previous_position (cursor before : Nat) :
    previous_position cursor before = SegmentArchive.predecessor cursor before := by
  simp [previous_position, SegmentArchive.predecessor]

theorem link_needs_page (cursor through limit : Nat) :
    needs_page cursor through limit ↔ SegmentArchive.NeedsPage cursor through limit := by
  simp [needs_page, SegmentArchive.NeedsPage]

theorem link_pack_budget (first next used limit : Nat) (bounded : limit < 2 ^ 64) :
    pack_budget first next used limit = SegmentArchive.packBudget first next used limit := by
  unfold pack_budget SegmentArchive.packBudget
  by_cases eligible : first ≤ next ∧ used < limit
  · have cast : (limit : Int) - (used : Int) = ((limit - used : Nat) : Int) := by omega
    have small : limit - used < 2 ^ 64 := by omega
    simp [eligible.1, eligible.2, cast, clipUnsigned_nat 64 _ small]
  · simp [eligible]

#print axioms link_same_pack
#print axioms link_previous_position
#print axioms link_needs_page
#print axioms link_pack_budget
#print axioms SegmentArchive.page_admission
#print axioms SegmentArchive.retry_descends
#print axioms link_recalled
#print axioms link_silent
#print axioms link_answer
#print axioms SegmentArchive.hit_exactly
#print axioms SegmentArchive.no_evidence_preserves_refusal
#print axioms SegmentArchive.a_refusal_stands

end RTDB.Link.segment_archive
