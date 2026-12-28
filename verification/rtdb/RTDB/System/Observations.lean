set_option autoImplicit false

/-!
# Public observations of one database

Positions start at one.
Cut zero is the state at birth.
The history here is logical, so retention can remove access to a cut without renumbering later positions.
-/

namespace RTDB.Contract

namespace Read

inductive Bound where
  | atLeast (cut : Nat)
  | exact (cut : Nat)
  | certified (cut : Nat)

def Bound.required : Bound → Nat
  | .atLeast cut | .exact cut | .certified cut => cut

def Bound.Accepts : Bound → Nat → Prop
  | .atLeast asked, cut => asked ≤ cut
  | .exact asked, cut | .certified asked, cut => cut = asked

/-- All projections of one admitted read use the same cut.
A missing selection expresses refusal. -/
structure Reader {Entry : Type} (log : List Entry) where
  select : Nat → Bound → Option Nat
  valid {floor cut : Nat} {bound : Bound} : select floor bound = some cut →
    bound.Accepts cut ∧ floor ≤ cut ∧ cut ≤ log.length

variable {Entry Answer : Type} {log : List Entry} {floor : Nat} {read : List Entry → Answer}

def Reader.answer (reader : Reader log) (floor : Nat) (read : List Entry → Answer) (bound : Bound) : Option Answer :=
  (reader.select floor bound).map fun cut => read (log.take cut)

variable {answer : Answer}

theorem snapshot (reader : Reader log) {bound : Bound} (served : reader.answer floor read bound = some answer) :
    ∃ cut, reader.select floor bound = some cut ∧ bound.Accepts cut ∧ floor ≤ cut ∧ cut ≤ log.length ∧
      answer = read (log.take cut) := by
  unfold Reader.answer at served
  obtain ⟨cut, selected, same⟩ := Option.map_eq_some_iff.mp served
  obtain ⟨accepts, kept, within⟩ := reader.valid selected
  exact ⟨cut, selected, accepts, kept, within, same.symm⟩

theorem an_answer_is_of_one_cut (reader : Reader log) {bound : Bound}
    (served : reader.answer floor read bound = some answer) :
    ∃ cut, bound.required ≤ cut ∧ floor ≤ cut ∧ cut ≤ log.length ∧ answer = read (log.take cut) := by
  obtain ⟨cut, _, accepts, kept, within, same⟩ := snapshot reader served
  refine ⟨cut, ?_, kept, within, same⟩
  cases bound with
  | atLeast => exact accepts
  | exact | certified => exact Nat.le_of_eq (Eq.symm accepts)

theorem an_exact_read_is_of_its_cut (reader : Reader log) {cut : Nat}
    (served : reader.answer floor read (.exact cut) = some answer) :
    floor ≤ cut ∧ cut ≤ log.length ∧ answer = read (log.take cut) := by
  obtain ⟨found, _, named, kept, within, same⟩ := snapshot reader served
  have eq : found = cut := named
  subst found
  exact ⟨kept, within, same⟩

theorem a_head_read_sees_every_earlier_acknowledgement (reader : Reader log) {acknowledged : Nat → Nat → Prop}
    {admitted sent head : Nat} {bound : Bound} (ordered : admitted ≤ sent)
    (covers : ∀ time position, time < sent → acknowledged time position → position ≤ head)
    (round : bound.required = head) (served : reader.answer floor read bound = some answer) :
    ∃ cut, answer = read (log.take cut) ∧
      ∀ time position, time < admitted → acknowledged time position → position ≤ cut := by
  obtain ⟨cut, enough, _, _, same⟩ := an_answer_is_of_one_cut reader served
  rw [round] at enough
  exact ⟨cut, same, fun t p before ack => Nat.le_trans (covers t p (Nat.lt_of_lt_of_le before ordered) ack) enough⟩

theorem a_cut_above_the_log_is_not_answered (reader : Reader log) {bound : Bound}
    (above : log.length < bound.required) : reader.answer floor read bound = none := by
  cases served : reader.answer floor read bound with
  | none => rfl
  | some value =>
    obtain ⟨_, enough, _, within, _⟩ := an_answer_is_of_one_cut reader served
    exact absurd (Nat.le_trans enough within) (Nat.not_le_of_lt above)

end Read

namespace Submit

def Reached (horizon bound : Option Int) : Prop :=
  ∃ deadline now, horizon = some deadline ∧ bound = some now ∧ deadline ≤ now

/-- A key includes its principal and retry namespace.
A missing horizon gives no permission to forget a decision. -/
structure Decisions (Key : Type) (horizon : Key → Option Int) where
  decided : Nat → Option Key
  Shows : Nat → Prop
  bound : Option Int
  once {i j : Nat} {key : Key} : decided i = some key → decided j = some key → i = j
  kept {i : Nat} {key : Key} : decided i = some key → Shows i ∨ Reached (horizon key) bound

variable {Key : Type} {horizon : Key → Option Int}

theorem one_decision (log : Decisions Key horizon) {i j : Nat} {key : Key}
    (first : log.decided i = some key) (second : log.decided j = some key) : i = j :=
  log.once first second

theorem a_decision_is_remembered (log : Decisions Key horizon) {position : Nat} {key : Key}
    (found : log.decided position = some key) : log.Shows position ∨ Reached (horizon key) log.bound :=
  log.kept found

end Submit

namespace Archive

structure History (Holder : Type) where
  pinned : Holder → Option Nat
  Collected : Nat → Prop
  protectedByPin {holder : Holder} {first version : Nat} :
    pinned holder = some first → first ≤ version → ¬ Collected version

theorem a_pinned_history_stands {Holder : Type} (history : History Holder) {holder : Holder} {first version : Nat}
    (pin : history.pinned holder = some first) (covered : first ≤ version) : ¬ history.Collected version :=
  history.protectedByPin pin covered

end Archive

namespace Time

structure Line where
  time : Nat → Option Int
  ordered {i j : Nat} {earlier later : Int} :
    i < j → time i = some earlier → time j = some later → earlier < later

theorem time_never_goes_back (line : Line) {i j : Nat} {earlier later : Int} (before : i < j)
    (first : line.time i = some earlier) (second : line.time j = some later) : earlier < later :=
  line.ordered before first second

end Time

namespace Erasure

/-- Content may remain stored as unreadable ciphertext.
All clear copies and all keys capable of opening that content count. -/
structure Inventory (Content Key : Type) where
  stored : Content → Prop
  plaintext : Content → Prop
  wraps : Content → Key → Prop

def Inventory.recoverable {Content Key : Type} (inventory : Inventory Content Key)
    (live : Key → Prop) (content : Content) : Prop :=
  inventory.plaintext content ∨ (inventory.stored content ∧ ∃ key, inventory.wraps content key ∧ live key)

theorem an_erased_content_is_unrecoverable {Content Key : Type} {inventory : Inventory Content Key}
    {live : Key → Prop} {tainted : Content → Prop}
    (destroyed : ∀ content key, tainted content → inventory.wraps content key → ¬ live key)
    (drained : ∀ content, tainted content → ¬ inventory.plaintext content) {content : Content}
    (erased : tainted content) : ¬ inventory.recoverable live content := by
  rintro (clear | ⟨_, key, opens, usable⟩)
  · exact drained content erased clear
  · exact destroyed content key erased opens usable

end Erasure

namespace Watch

inductive Answer (Change : Type) where
  | page (stop : Nat) (commits : List (Nat × List Change))
  | restored (cap marker : Nat)
  | expired
  | refused

end Watch

end RTDB.Contract
