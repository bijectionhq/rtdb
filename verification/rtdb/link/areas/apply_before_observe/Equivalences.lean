import RTDB.Link.Generated
import RTDB.Core.Resolve

namespace RTDB.Link.apply_before_observe

open RTDB.Core.Resolve (Pipeline ReadBack publication_consumes_confirmed_head)

local instance (Value : Type) : Nonempty (Pipeline Value) := ⟨⟨[], []⟩⟩

private def applyResult : Option (Pipeline Value) → Except Unit (Pipeline Value)
  | some applied => .ok applied
  | none => .error ()

theorem link_may_observe (pipeline : Pipeline Value) (seen : ReadBack) :
    may_observe (applyResult (pipeline.publish seen)) ↔
      ∃ next, pipeline.publish seen = some next := by
  cases outcome : pipeline.publish seen <;> simp [may_observe, applyResult]

theorem observation_consumes_the_confirmed_head (pipeline : Pipeline Value) (seen : ReadBack)
    (observed : may_observe (applyResult (pipeline.publish seen))) :
    ∃ head rest, pipeline.pending = head :: rest ∧ head.predecessor = pipeline.applied.length ∧
      RTDB.Core.Resolve.confirms (head.predecessor + 1) head.digest seen = true := by
  obtain ⟨next, published⟩ := (link_may_observe pipeline seen).mp observed
  obtain ⟨head, rest, pending, predecessor, confirms, _, _⟩ :=
    publication_consumes_confirmed_head pipeline next seen published
  exact ⟨head, rest, pending, predecessor, confirms⟩

theorem observed_position_cannot_be_released_again (pipeline next later : Pipeline Value)
    (seen rival : ReadBack) (made : pipeline.publish seen = some next)
    (delay : next.Reaches later) (old : rival.pos ≤ seen.pos) :
    may_observe (applyResult (pipeline.publish seen)) ∧
      ¬ may_observe (applyResult (later.publish rival)) := by
  rw [link_may_observe, link_may_observe]
  exact ⟨⟨next, made⟩, by simp [RTDB.Core.Resolve.publication_excludes_reentry made delay old]⟩

end RTDB.Link.apply_before_observe
