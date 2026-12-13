namespace RTDB.Query.ScalarTrace

inductive Failure where
  | divisionByZero
  | overflow
  deriving DecidableEq

inductive Event where
  | root (row projection : Nat)
  | effect (row slot : Nat)
  deriving DecidableEq

inductive Step where
  | reach (event : Event)
  | refuse (failure : Failure)

def observe : List Step → List Event × Option Failure
  | [] => ([], none)
  | .refuse failure :: _ => ([], some failure)
  | .reach event :: rest =>
    let (observed, failure) := observe rest
    (event :: observed, failure)

private def firstRoot : List Step := [.reach (.root 0 0)]

private def division : List Step := [.reach (.root 0 1), .refuse .divisionByZero]

private def overflow : List Step := [.reach (.root 1 0), .reach (.effect 1 0), .refuse .overflow]

theorem projection_finishes_the_first_row_before_later_effects :
    observe (firstRoot ++ division ++ overflow) =
      ([.root 0 0, .root 0 1], some .divisionByZero) := by
  decide

theorem column_major_projection_changes_the_first_failure_and_trace :
    observe (firstRoot ++ overflow ++ division) ≠ observe (firstRoot ++ division ++ overflow) := by
  decide

inductive Truth where
  | yes
  | no
  | unknown
  deriving DecidableEq

def negate : Truth → Truth
  | .yes => .no
  | .no => .yes
  | .unknown => .unknown

def membership (next : Nat) (miss : Truth) : List (Except Failure Truth) → List Nat × Except Failure Truth
  | [] => ([], .ok miss)
  | .ok .yes :: _ => ([next], .ok .yes)
  | .error failure :: _ => ([next], .error failure)
  | .ok .unknown :: rest =>
    let (reached, outcome) := membership (next + 1) .unknown rest
    (next :: reached, outcome)
  | .ok .no :: rest =>
    let (reached, outcome) := membership (next + 1) miss rest
    (next :: reached, outcome)

theorem membership_stops_before_a_later_failure :
    membership 0 .no [.ok .unknown, .ok .yes, .error .overflow] = ([0, 1], .ok .yes) := by
  rfl

theorem membership_keeps_unknown_through_an_unmatched_negation :
    (membership 0 .no [.ok .unknown, .ok .no]).2.map negate = .ok .unknown := by
  rfl

#print axioms projection_finishes_the_first_row_before_later_effects
#print axioms column_major_projection_changes_the_first_failure_and_trace
#print axioms membership_stops_before_a_later_failure
#print axioms membership_keeps_unknown_through_an_unmatched_negation

end RTDB.Query.ScalarTrace
