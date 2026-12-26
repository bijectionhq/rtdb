import Std

set_option autoImplicit false

namespace RTDB.Erase.Unrooted

/-- Which live roots may take over an upload that their catalog names. -/
def readerTakes (birth pinned : Bool) (owner reader : Nat) (published : Bool) : Prop :=
  birth = true ∨ pinned = true ∨ (owner = reader ∧ published = true)

theorem foreign_transfer_needs_a_reference {owner reader : Nat} {birth pinned published : Bool}
    (different : owner ≠ reader) (takes : readerTakes birth pinned owner reader published) :
    birth = true ∨ pinned = true := by
  simpa [readerTakes, different] using takes

def stillPublished (observed registered : Nat) (published : Bool) : Prop :=
  observed = registered ∧ published = true

/-- Registration of a later epoch or witnessed lease expiry ends a writer's tenure. -/
def ended (epoch registered : Nat) (lapsed : Bool) : Prop :=
  epoch < registered ∨ lapsed = true

theorem a_superseding_epoch_invalidates_the_publication {observed registered : Nat} (published : Bool)
    (superseded : ended registered observed false) : ¬ stillPublished observed registered published := by
  have later : registered < observed := by simpa [ended] using superseded
  exact fun current => (Nat.ne_of_gt later) current.1

theorem superseded_stays_ended {epoch registered later : Nat}
    (old : ended epoch registered false) (advanced : registered ≤ later) (lapsed : Bool) :
    ended epoch later lapsed := by
  have lt : epoch < registered := by simpa [ended] using old
  exact Or.inl (Nat.lt_of_lt_of_le lt advanced)

/-- Fork birth uses epoch zero and has its own coverage rule. -/
def eligible (epoch registered : Nat) (lapsed : Bool) : Prop :=
  epoch ≠ 0 ∧ ended epoch registered lapsed

theorem waiting_requires_evidence {epoch registered : Nat} {lapsed : Bool}
    (waiting : eligible epoch registered lapsed) (current : registered ≤ epoch) :
    epoch ≠ 0 ∧ lapsed = true :=
  ⟨waiting.1, waiting.2.resolve_left (Nat.not_lt.mpr current)⟩

theorem birth_is_separate (registered : Nat) (lapsed : Bool) : ¬ eligible 0 registered lapsed := by
  simp [eligible]

def revisit (told : Bool) (due later : Int) : Int := if told then later else due

def earlier (held : Option Int) (candidate : Int) : Int :=
  min (held.getD candidate) candidate

theorem reporting_cannot_postpone_pending (old due later : Int) :
    earlier (some (revisit true old later)) (revisit false due later) ≤ due ∧
    earlier (some (revisit false due later)) (revisit true old later) ≤ due := by
  simp [earlier, revisit, Int.min_def] <;> grind

end RTDB.Erase.Unrooted
