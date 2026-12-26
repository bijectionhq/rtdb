import Std

namespace RTDB.Cell.ArchiveOwner

def owns (owner home : Nat) : Prop := owner = home

/-- The live counter must identify the same Home and the same database as the checked log. -/
def counterOwner (owner home requested database : Nat) : Prop :=
  owns owner home ∧ requested = database

def installed (hot : Bool) (revision : Nat) : Option Nat :=
  if hot then some revision else none

theorem a_counter_names_one_home_and_database (home database first second one two : Nat)
    (a : counterOwner first home one database) (b : counterOwner second home two database) :
    first = second ∧ one = two := by
  unfold counterOwner owns at a b
  exact ⟨a.1.trans b.1.symm, a.2.trans b.2.symm⟩

theorem only_the_hot_revision_is_installed (hot : Bool) (revision seen : Nat) :
    installed hot revision = some seen ↔ hot = true ∧ revision = seen := by
  cases hot <;> simp [installed]

end RTDB.Cell.ArchiveOwner
