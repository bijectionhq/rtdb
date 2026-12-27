/-! Evidence needed to resume a writer, declare loss or hold the source pool of a move. -/
namespace RTDB.System.Multi.CellLifecycle

def completionMatches (expected epoch version writer : Nat) : Prop :=
  (version, writer) = (expected, epoch)

def mayCheck (planned version : Nat) : Prop := version = planned

def mayHold (quarantined retired resuming room : Bool) : Prop :=
  (quarantined || retired || resuming) = false ∧ room = true

theorem unique_completion {expected epoch v w v' w' : Nat}
    (first : completionMatches expected epoch v w)
    (second : completionMatches expected epoch v' w') : (v, w) = (v', w') :=
  Eq.trans first (Eq.symm second)

theorem later_head_supersedes {planned version : Nat} (later : planned < version) :
    ¬ mayCheck planned version := Nat.ne_of_gt later

theorem resume_excludes_hold (quarantined retired room : Bool) :
    ¬ mayHold quarantined retired true room := by
  simp [mayHold]

end RTDB.System.Multi.CellLifecycle
