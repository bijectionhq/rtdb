import RTDB.Link.Generated
import RTDB.Core.Outcome

/-! The decisions of `value/src/outcome.rs`. `classify_spec`, `turn_spec`, `standing_after` and `withholds_spec` are the
contracts of `classify`, `Fate::turn`, `Standing::after` and `Audience::withholds` in Verus area `outcome`. The enums map
one to one. -/

namespace RTDB.Link.outcome

open RTDB.Core

def effectOf : Outcome.Effect → OutcomeEffect
  | .notApplied => .NotApplied
  | .mayHaveApplied => .MayHaveApplied

def retryOf : Outcome.Retry → Retry
  | .never => .Never
  | .later => .Later
  | .resolveFirst => .ResolveFirst
  | .now => .Now

def recourseOf : Outcome.Recourse → Recourse
  | .sameKey => .SameKey
  | .resolve => .Resolve

def fateOf : Outcome.Fate → Fate
  | .refused => .Refused
  | .unknown recourse => .Unknown (recourseOf recourse)
  | .transient => .Transient

def turnOf : Outcome.Turn → Turn
  | .stop => .Stop
  | .again => .Again
  | .sameKey => .SameKey

def audienceOf : Outcome.Audience → Audience
  | .operator => .Operator
  | .client => .Client

def standingOf : Outcome.Standing → Standing
  | .clean => .Clean
  | .inDoubt => .InDoubt

theorem link_classify_spec (effect : Outcome.Effect) (retry : Outcome.Retry) (priorUnknown interrupted : Bool) :
    classify_spec (effectOf effect) (retryOf retry) priorUnknown interrupted =
      fateOf (Outcome.classify effect retry priorUnknown interrupted) := by
  cases effect <;> cases retry <;> cases priorUnknown <;> cases interrupted <;>
    simp [classify_spec, Outcome.classify, effectOf, retryOf, fateOf, recourseOf]

theorem link_turn_spec (fate : Outcome.Fate) : turn_spec (fateOf fate) = turnOf (Outcome.turn fate) := by
  rcases fate with _ | (_ | _) | _ <;> rfl

theorem link_standing_after (prior : Outcome.Standing) (fate : Outcome.Fate) :
    standing_after (standingOf prior) (fateOf fate) = standingOf (Outcome.standingAfter prior fate) := by
  cases fate <;> rfl

theorem link_withholds_spec (audience : Outcome.Audience) (hidden : Bool) :
    withholds_spec (audienceOf audience) hidden = Outcome.withholds audience hidden := by
  cases audience <;> simp [withholds_spec, audienceOf, Outcome.withholds]

#print axioms link_classify_spec
#print axioms link_turn_spec
#print axioms link_standing_after
#print axioms link_withholds_spec

end RTDB.Link.outcome
