/-!
# SQL operator precedence

The SQL expression parser (`sql-syntax`, a Pratt parser) extends an expression by an operator only when the
operator's level binds at the floor the expression is read with (spec `sql.allium`, the expression grammar). Every
operator belongs to one `Level`, from the loosest (`OR`) to the tightest (`AT TIME ZONE`); each level has a binding
power (`power`, Rust `precedence::left`, link area `sql_precedence`). The operand right of an infix operator is read
with the floor just above its power, and the operand of a prefix operator with its own power.

* Inside the right operand of an operator of level `m`, an operator of level `l` binds exactly when `l` is tighter
  than `m` (`binds_right_iff`). So operators of one level associate to the left (`left_associative`), and a looser
  operator ends the operand.
* Inside the operand of a prefix operator of level `m`, an operator binds exactly when its level is `m` or tighter
  (`binds_left_iff`), and every operator binds at the top (`binds_top`). `NOT` is admitted where its level binds.
* The laws need the powers to grow strictly with the level (`power_strict`): a table that gives two levels one power
  breaks `binds_right_iff` (`Controls.flat_breaks_right`).
-/

namespace RTDB.Query.Precedence

/-- The levels of the SQL expression grammar, loosest first. Rust `precedence::Level`. -/
inductive Level where
  | or | and | not | comparison | pattern | bitwise | additive | multiplicative | sign | json | zone
  deriving DecidableEq, Repr

/-- The position of a level, loosest first. -/
def Level.rank : Level → Nat
  | .or => 0 | .and => 1 | .not => 2 | .comparison => 3 | .pattern => 4 | .bitwise => 5 | .additive => 6
  | .multiplicative => 7 | .sign => 8 | .json => 9 | .zone => 10

/-- The binding power of a level. Rust `precedence::power`. -/
def power : Level → Nat
  | .or => 10 | .and => 20 | .not => 30 | .comparison => 40 | .pattern => 45 | .bitwise => 60 | .additive => 70
  | .multiplicative => 80 | .sign => 90 | .json => 95 | .zone => 110

/-- An operator of `level` extends an expression read with `floor`. Rust `precedence::binds`. -/
def binds (level : Level) (floor : Nat) : Bool := decide (floor ≤ power level)

/-- A successful infix step supplies the floor for the right operand. -/
def operandFloor (level : Level) (floor : Nat) : Option Nat :=
  if binds level floor then some (power level + 1) else none

/-- The powers grow strictly with the level. -/
theorem power_strict (a b : Level) : a.rank < b.rank → power a < power b := by
  cases a <;> cases b <;> decide

/-- In the right operand of an `m` operator (floor `power m + 1`), exactly the tighter levels bind. -/
theorem binds_right_iff (l m : Level) : binds l (power m + 1) = true ↔ m.rank < l.rank := by
  cases l <;> cases m <;> decide

/-- A nested infix step needs both admission at the original floor and a strictly tighter second operator.
Its result is the floor of that second operator's right operand. -/
theorem nested_iff (parent next : Level) (floor rhs : Nat) :
    (operandFloor parent floor).bind (operandFloor next) = some rhs ↔
      binds parent floor = true ∧ parent.rank < next.rank ∧ power next + 1 = rhs := by
  by_cases admitted : binds parent floor = true
  · rw [operandFloor, ite_eq_left admitted]
    change operandFloor next (power parent + 1) = some rhs ↔ _
    by_cases tighter : parent.rank < next.rank
    · simp [operandFloor, admitted, tighter, (binds_right_iff next parent).mpr tighter]
    · simp [operandFloor, admitted, tighter, mt (binds_right_iff next parent).mp tighter]
  · simp [operandFloor, admitted]

/-- In the operand of a prefix `m` operator (floor `power m`), exactly `m` and the tighter levels bind. -/
theorem binds_left_iff (l m : Level) : binds l (power m) = true ↔ m.rank ≤ l.rank := by
  cases l <;> cases m <;> decide

/-- An operator never binds into the right operand of an operator of its own level: one level associates left. -/
theorem left_associative (l : Level) : binds l (power l + 1) = false := by
  cases l <;> decide

/-- Every operator binds at the top of an expression. -/
theorem binds_top (l : Level) : binds l 0 = true := by
  cases l <;> decide

namespace Controls

/-- A table that puts the pattern operators at the comparison power. -/
def flatPower : Level → Nat
  | .pattern => 40
  | l => power l

/-- With it, `IN`/`LIKE` no longer bind into the right operand of `=`, though they are tighter. -/
theorem flat_breaks_right :
    ¬ ∀ l m : Level, decide (flatPower m + 1 ≤ flatPower l) = true ↔ m.rank < l.rank := by
  intro law
  have h := (law .pattern .comparison).mpr (by decide)
  exact absurd h (by decide)

end Controls

end RTDB.Query.Precedence
