import RTDB.Link.Generated
import RTDB.Erase.SettledFamily

namespace RTDB.Link.settled_family

open RTDB.Erase

def facts (fork : Joined) : Bool × Bool := (fork.ended, fork.proven)

theorem link_all_answered_spec (forks : List Joined) :
    all_answered_spec forks ↔ SettledFamily.allMembers (forks.map facts) := by
  unfold all_answered_spec SettledFamily.allMembers
  constructor
  · intro every pair member
    obtain ⟨fork, present, rfl⟩ := List.mem_map.mp member
    obtain ⟨i, inside, same⟩ := exists_seqIndex present
    rw [← same]
    exact every i inside
  · intro every i inside
    exact every _ (List.mem_map.mpr ⟨_, seqIndex_mem inside, rfl⟩)

theorem link_second_reading_spec (late : List Joined) (forgets : Bool) :
    second_reading_spec late forgets ↔ SettledFamily.rechecked (late.map facts) forgets := by
  cases forgets <;> simp [second_reading_spec, SettledFamily.rechecked, link_all_answered_spec]

def answerOf : NamedDeadlines → SettledFamily.Answer
  | .Free => .free
  | .Held => .held
  | .NotKnown => .unknown

theorem link_deadline_passes_spec (reply : Option NamedDeadlines) (forgets : Bool) :
    deadline_passes_spec reply forgets ↔ SettledFamily.admits (reply.map answerOf) forgets := by
  cases reply with
  | none => simp [deadline_passes_spec, SettledFamily.admits]
  | some answer =>
    cases answer <;> cases forgets <;> simp [deadline_passes_spec, SettledFamily.admits, answerOf]

#print axioms link_all_answered_spec
#print axioms link_second_reading_spec
#print axioms link_deadline_passes_spec
#print axioms SettledFamily.a_live_join_requires_birth_evidence
#print axioms SettledFamily.retirement_needs_complete_deadlines
#print axioms SettledFamily.retirement_implies_record
#print axioms SettledFamily.clean_birth_is_not_a_deadline_read

end RTDB.Link.settled_family
