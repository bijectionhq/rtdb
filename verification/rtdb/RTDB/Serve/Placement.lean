import Std

namespace RTDB.Serve.Placement

structure Head where
  database : Nat
  version : Nat
  segment : Nat
  deriving DecidableEq

inductive Origin where
  | placed
  | sameWriterRoll (placed : Head)

structure Token where
  head : Head
  origin : Origin

def Token.placed (head : Head) : Token := ⟨head, .placed⟩

def Token.placedAt (token : Token) : Head :=
  match token.origin with
  | .placed => token.head
  | .sameWriterRoll placed => placed

abbrev CanRoll (before after : Head) : Prop :=
  after.database = before.database ∧ before.version < after.version

def Token.rolled (token : Token) (head : Head) : Token :=
  if CanRoll token.head head then ⟨head, .sameWriterRoll token.placedAt⟩ else .placed head

abbrev Token.continues (current earlier : Token) : Prop :=
  current.head = earlier.head ∨ current.placedAt = earlier.placedAt

inductive RollChain (placed : Head) : Head → Prop where
  | initial : RollChain placed placed
  | next {previous head : Head} : RollChain placed previous → CanRoll previous head → RollChain placed head

theorem chain_head_eq_or_later {placed head : Head} (chain : RollChain placed head) :
    head = placed ∨ CanRoll placed head := by
  induction chain with
  | initial => exact Or.inl rfl
  | next _ allowed ih =>
    rcases ih with same | prior
    · exact Or.inr (same ▸ allowed)
    · exact Or.inr ⟨allowed.1.trans prior.1, Nat.lt_trans prior.2 allowed.2⟩

theorem placed_chain (head : Head) : RollChain (Token.placed head).placedAt (Token.placed head).head :=
  RollChain.initial

theorem rolled_chain (token : Token) (head : Head) (chain : RollChain token.placedAt token.head) :
    RollChain (token.rolled head).placedAt (token.rolled head).head := by
  by_cases allowed : CanRoll token.head head
  · have extended : RollChain token.placedAt head := RollChain.next chain allowed
    simpa only [Token.rolled, ite_eq_left allowed, Token.placedAt] using extended
  · simp only [Token.rolled, ite_eq_right allowed, Token.placed, Token.placedAt]
    exact RollChain.initial

theorem continues_minted_iff (current : Token) (minted : Head)
    (chain : RollChain current.placedAt current.head) :
    current.continues (Token.placed minted) ↔
      current.head = minted ∨
        (current.origin = .sameWriterRoll minted ∧ CanRoll minted current.head) := by
  rcases current with ⟨head, origin⟩
  cases origin with
  | placed =>
    change (head = minted ∨ head = minted) ↔
      (head = minted ∨ (Origin.placed = Origin.sameWriterRoll minted ∧ CanRoll minted head))
    simp
  | sameWriterRoll source =>
    change RollChain source head at chain
    change (head = minted ∨ source = minted) ↔
      (head = minted ∨ (Origin.sameWriterRoll source = Origin.sameWriterRoll minted ∧ CanRoll minted head))
    constructor
    · rintro (same | sourceEq)
      · exact Or.inl same
      · subst minted
        rcases chain_head_eq_or_later chain with same | later
        · exact Or.inl same
        · exact Or.inr ⟨rfl, later⟩
    · rintro (same | ⟨sourceEq, _⟩)
      · exact Or.inl same
      · cases sourceEq
        exact Or.inr rfl

theorem fresh_continues_minted_iff (current minted : Head) :
    (Token.placed current).continues (Token.placed minted) ↔ current = minted := by
  change (current = minted ∨ current = minted) ↔ current = minted
  simp

theorem roll_from_minted_iff (minted head : Head) :
    ((Token.placed minted).rolled head).continues (Token.placed minted) ↔
      head = minted ∨ CanRoll minted head := by
  by_cases allowed : CanRoll minted head
  · constructor
    · intro _
      exact Or.inr allowed
    · intro _
      have rolled : (Token.placed minted).rolled head = ⟨head, .sameWriterRoll minted⟩ :=
        ite_eq_left allowed
      rw [rolled]
      exact Or.inr rfl
  · have fresh : (Token.placed minted).rolled head = Token.placed head := ite_eq_right allowed
    simp only [fresh, fresh_continues_minted_iff, allowed, or_false]

theorem fresh_head_refuses_an_earlier_placement (earlier : Token) (head : Head)
    (chain : RollChain earlier.placedAt earlier.head)
    (changed : head.database ≠ earlier.head.database ∨ earlier.head.version < head.version) :
    ¬ (Token.placed head).continues earlier := by
  have different : head ≠ earlier.head := by
    intro same
    rw [same] at changed
    rcases changed with unequal | earlierVersion
    · exact unequal rfl
    · exact Nat.lt_irrefl _ earlierVersion
  rintro (same | samePlacement)
  · exact different same
  · rcases chain_head_eq_or_later chain with same | later
    · exact different (samePlacement.trans same.symm)
    · rcases changed with otherDatabase | advanced
      · exact otherDatabase ((congrArg Head.database samePlacement).trans later.1.symm)
      · have versions : head.version = earlier.placedAt.version := congrArg Head.version samePlacement
        rw [versions] at advanced
        exact Nat.not_lt_of_ge (Nat.le_of_lt later.2) advanced

private def rollWithoutDatabase (token : Token) (head : Head) : Token :=
  if token.head.version < head.version then ⟨head, .sameWriterRoll token.placedAt⟩ else .placed head

private def rollWithoutVersion (token : Token) (head : Head) : Token :=
  if head.database = token.head.database then ⟨head, .sameWriterRoll token.placedAt⟩ else .placed head

theorem equal_segment_at_another_version_requires_a_roll :
    let earlier := Token.placed ⟨1, 2, 7⟩
    let current := Token.placed ⟨1, 3, 7⟩
    ¬ current.continues earlier ∧ current.head.segment = earlier.head.segment := by decide

theorem cross_database_roll_mutation_continues :
    let earlier := Token.placed ⟨1, 2, 7⟩
    let head : Head := ⟨2, 3, 7⟩
    ¬ (earlier.rolled head).continues earlier ∧ (rollWithoutDatabase earlier head).continues earlier := by decide

theorem backwards_roll_mutation_continues :
    let earlier := Token.placed ⟨1, 2, 7⟩
    let head : Head := ⟨1, 1, 7⟩
    ¬ (earlier.rolled head).continues earlier ∧ (rollWithoutVersion earlier head).continues earlier := by decide

#print axioms placed_chain
#print axioms rolled_chain
#print axioms continues_minted_iff
#print axioms fresh_continues_minted_iff
#print axioms roll_from_minted_iff
#print axioms fresh_head_refuses_an_earlier_placement
#print axioms equal_segment_at_another_version_requires_a_roll
#print axioms cross_database_roll_mutation_continues
#print axioms backwards_roll_mutation_continues

end RTDB.Serve.Placement
