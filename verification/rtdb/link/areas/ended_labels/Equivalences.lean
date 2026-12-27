import RTDB.Link.Generated
import RTDB.Writer.EndedLabels

namespace RTDB.Link.ended_labels

open RTDB.Writer

def takingOf : EndedLabels.Taking → Taking
  | .slice => .Slice
  | .row => .Row
  | .named => .Named

def leftOf : EndedLabels.Content → Left
  | .whole => .Whole
  | .cover => .Cover
  | .gone => .Nothing

def partOf : EndedLabels.Part → Part
  | .out => .Out
  | .covers => .Covers
  | .labels => .Labels

theorem link_part_spec (taking : EndedLabels.Taking) (put : Bool)
    (content : EndedLabels.Content) (earlier named : Bool) :
    part_spec (takingOf taking) put (leftOf content) earlier named =
      partOf (EndedLabels.part taking put content earlier named) := by
  unfold part_spec takingOf leftOf EndedLabels.part
  cases content <;> cases taking <;> cases put <;> cases earlier <;> cases named <;>
    simp only [partOf, Bool.false_eq_true, Bool.false_and, Bool.true_and,
      and_self, and_true, and_false, or_self, or_true, or_false, ite_true, ite_false]

theorem link_asks_history_spec (present : Bool) (unknown : Option Bool) :
    asks_history_spec present unknown ↔ EndedLabels.asksHistory present unknown := by
  simp [asks_history_spec, EndedLabels.asksHistory]

theorem link_takes_unnamed_spec (sameLabel sameGeneration : Bool) :
    takes_unnamed_spec sameLabel sameGeneration ↔ EndedLabels.takesUnnamed sameLabel sameGeneration := by
  cases sameLabel <;> cases sameGeneration <;>
    simp [takes_unnamed_spec, EndedLabels.takesUnnamed]

#print axioms link_part_spec
#print axioms link_asks_history_spec
#print axioms link_takes_unnamed_spec

end RTDB.Link.ended_labels
