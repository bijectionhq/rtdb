import Logkeeper.PublicReads
import RTDB.Log.RecordedEpochs

set_option autoImplicit false

/-!
# What the head object shows from a restore's claim to its publication

Logkeeper's `PublicReads` proves that no public read goes back around a restore that publishes. Its structure `Published`
asks RTDB for two facts: no public head write lands between the claim and the publication, and the head that is published
is the working head of the view. Both are derived here from the writes of `log/src/scoped_head.rs`.

The object at the head's key holds one head, or the parked base, the working head and the turn of one restore
(`PendingRestore`). `Write` lists what a write can make of the object that it replaces:

| Write | Code |
| --- | --- |
| `open_` | A public seal and a direct annex write (`put_head`), a control write (`commit_exact_control`), and evidence (`publish_birth`, `publish_last_restore`). Over a pending object each is refused: `restore::owns` answers no to a seal without a turn (Verus `segment_collection`), and the others ask `restore::marked`. |
| `claim` | `begin_restore`: the base and the working head are both the bytes that it read. |
| `stage` | A seal with the turn of the pending restore. `put_head` replaces `working` and keeps the other fields. |
| `publish` | `expose_restore` writes the record of the working head. It adds the serving epoch and the restore evidence. |
| `cancel` | `cancel_unstarted`, `cancel_fenced_empty_restore` and `give_up` write the parked base. |
| `ended` | `put_head` under a turn of `restore::issue_end` writes the End of the parked base. `Final` says what an End is. |

`commit_head` checks one part again for every write that brought no judged seal: if the object was pending and stays so,
its public head does not change (`unjudged_keeps`, link area `seat_ownership`).

## Premises

* A write replaces the object that it was judged on. `commit_head` conditions it on the tag of that object, whose
  revision never repeats, so a write that was prepared before the claim fails. That a store compares the whole tag is the
  store's premise.
* `History.fresh`: a turn names one reservation. It holds the revision of the parked base (`restore::issue`), and each
  claim is over a new one.
* `Restored.outside` and `inside`: what the two executions of `PublicReads` have as their register. They define the two.
* `Restored.before`: before the claim nothing was private, so both have the same events.
* That these are all the writers of the head's key is read from the code, and that no other principal writes there is the
  deployment's (X-27).

An ordinary read of a pending object gets no answer from RTDB: it is refused as `Busy`. `observe_restore_basis` gets the
parked base.

`published` gives Logkeeper's `Published` from these premises, and `public_reads_in_order` applies `reads_in_order` to it.
That the two traces are executions of Logkeeper's model (`Native`, `Built`) stays its premise. The example below does not
meet it.

Lean was not run on this file.
-/

namespace RTDB.System.PublishedRestore

open _root_.Logkeeper.Ideal (Head Sys ChainHash ChainInjective)
open _root_.Logkeeper.NativeRun (Trace Native Built Ledger)
open RTDB.Log.RecordedEpochs (unsealed)

variable {Q K W R X : Type} {Final : Q → Prop}

/-- The object at the head's key. `turn` stands for the ticket of `restore::issue`. -/
inductive Object (Q : Type) where
  | open_ (head : Q)
  | pending (turn : Nat) (base working : Q)

/-- `restore::select` with `base`: the public head. -/
def Object.shown : Object Q → Q
  | .open_ head => head
  | .pending _ base _ => base

/-- `restore::select` without `base`: the head that the holder of the turn sees. -/
def Object.working : Object Q → Q
  | .open_ head => head
  | .pending _ _ working => working

def Object.turn : Object Q → Option Nat
  | .open_ _ => none
  | .pending turn _ _ => some turn

/-- One write over the object that it was judged on. -/
inductive Write (Final : Q → Prop) : Object Q → Object Q → Prop
  | open_ (head next : Q) : Write Final (.open_ head) (.open_ next)
  | claim (turn : Nat) (head : Q) : Write Final (.open_ head) (.pending turn head head)
  | stage (turn : Nat) (base working next : Q) : Write Final (.pending turn base working) (.pending turn base next)
  | publish (turn : Nat) (base working : Q) : Write Final (.pending turn base working) (.open_ working)
  | cancel (turn : Nat) (base working : Q) : Write Final (.pending turn base working) (.open_ base)
  | ended (turn : Nat) (base working last : Q) (final : Final last) : Write Final (.pending turn base working) (.open_ last)

/-- The object before each instant. -/
structure History (Final : Q → Prop) (obj : Nat → Object Q) : Prop where
  each : ∀ i, obj (i + 1) = obj i ∨ Write Final (obj i) (obj (i + 1))
  fresh : ∀ i t, (obj i).turn = none → (obj (i + 1)).turn = some t → ∀ j, j ≤ i → (obj j).turn ≠ some t

/-- What `commit_head` asks of a write that brought no judged seal, if the object stays pending. -/
theorem unjudged_keeps {before next : Nat × Nat} {sameHead : Bool}
    (passed : unsealed before next sameHead true true = true) : before = next ∧ sameHead = true := by
  simpa [unsealed] using passed

theorem Write.turns {a b : Object Q} (write : Write Final a b) : b.turn = a.turn ∨ b.turn = none ∨ a.turn = none := by
  cases write with
  | open_ => exact .inl rfl
  | claim => exact .inr (.inr rfl)
  | stage => exact .inl rfl
  | publish => exact .inr (.inl rfl)
  | cancel => exact .inr (.inl rfl)
  | ended => exact .inr (.inl rfl)

/-- A write that leaves the same restore pending changes nothing public. -/
theorem Write.base {a b : Object Q} {t : Nat} (write : Write Final a b) (held : a.turn = some t) (still : b.turn = some t) :
    b.shown = a.shown := by
  cases write with
  | open_ => exact absurd held (by simp [Object.turn])
  | claim => exact absurd held (by simp [Object.turn])
  | stage => rfl
  | publish => exact absurd still (by simp [Object.turn])
  | cancel => exact absurd still (by simp [Object.turn])
  | ended => exact absurd still (by simp [Object.turn])

/-- A write that takes the mark away leaves the working head, the base, or the End of the database. -/
theorem Write.opens {a : Object Q} {head : Q} (write : Write Final a (.open_ head)) (pending : a.turn ≠ none) :
    head = a.working ∨ head = a.shown ∨ Final head := by
  cases write with
  | open_ => exact absurd rfl pending
  | publish => exact .inl rfl
  | cancel => exact .inr (.inl rfl)
  | ended _ _ _ _ final => exact .inr (.inr final)

section
variable {obj : Nat → Object Q}

theorem History.turns (h : History Final obj) (i : Nat) :
    (obj (i + 1)).turn = (obj i).turn ∨ (obj (i + 1)).turn = none ∨ (obj i).turn = none := by
  rcases h.each i with same | write
  · exact .inl (congrArg Object.turn same)
  · exact write.turns

/-- A restore that is no longer pending never is again. -/
theorem History.lost (h : History Final obj) {c i t : Nat} (order : c ≤ i) (held : (obj c).turn = some t)
    (gone : (obj i).turn ≠ some t) : ∀ k, (obj (i + k)).turn ≠ some t := by
  intro k
  induction k with
  | zero => exact gone
  | succ k ih =>
    intro back
    have again : (obj (i + k + 1)).turn = some t := back
    rcases h.turns (i + k) with same | ended | free
    · exact ih (same.symm.trans again)
    · exact absurd (ended.symm.trans again) (by simp)
    · exact h.fresh (i + k) t free again c (by omega) held

/-- A restore that is pending at two instants is pending between them. -/
theorem History.holds (h : History Final obj) {c p i t : Nat} (low : c ≤ i) (high : i ≤ p) (first : (obj c).turn = some t)
    (last : (obj p).turn = some t) : (obj i).turn = some t := by
  by_cases yes : (obj i).turn = some t
  · exact yes
  · have never := h.lost low first yes (p - i)
    have here : i + (p - i) = p := by omega
    rw [here] at never
    exact absurd last never

/-- **No public head write lands while a restore is pending.** -/
theorem History.base (h : History Final obj) {c p t : Nat} (first : (obj c).turn = some t) (last : (obj p).turn = some t) :
    ∀ k, c + k ≤ p → (obj (c + k)).shown = (obj c).shown := by
  intro k
  induction k with
  | zero => exact fun _ => rfl
  | succ k ih =>
    intro inside
    have here := h.holds (i := c + k) (by omega) (by omega) first last
    have next := h.holds (i := c + k + 1) (by omega) (by omega) first last
    have step : (obj (c + k + 1)).shown = (obj (c + k)).shown := by
      rcases h.each (c + k) with same | write
      · exact congrArg Object.shown same
      · exact write.base here next
    exact step.trans (ih (by omega))

end

/-! ## The premises of `Published` -/

/-- The restore `turn` holds its claim at `claim` and still at `pub`, the instant whose event publishes it. `v` is the
execution of the view, and `o` that of everybody else. -/
structure Restored (o v : Trace K W R X) (obj : Nat → Object (Head R)) (claim pub turn through : Nat) (root : Nat → R) :
    Prop where
  order : claim ≤ pub
  taken : obj claim = .pending turn (.cold through root) (.cold through root)
  still : (obj pub).turn = some turn
  outside : ∀ i, claim ≤ i → i ≤ pub → (o.state i).head = (obj i).shown
  inside : ∀ i, claim ≤ i → i ≤ pub → (v.state i).head = (obj i).working
  before : ∀ i, i < claim → v.event i = o.event i

section
variable {Final : Head R → Prop} {o v : Trace K W R X} {obj : Nat → Object (Head R)} {claim pub turn through : Nat} {root : Nat → R}

/-- **The fields of Logkeeper's `PublicReads.Published`.** -/
theorem published_premises (h : History Final obj) (r : Restored o v obj claim pub turn through root) :
    claim ≤ pub ∧ (∀ i, claim ≤ i → i ≤ pub → (o.state i).head = .cold through root) ∧
      (v.state claim).head = .cold through root ∧ ∀ i, i < claim → v.event i = o.event i := by
  have first : (obj claim).turn = some turn := congrArg Object.turn r.taken
  refine ⟨r.order, fun i low high => ?_, ?_, r.before⟩
  · have kept := h.base first r.still (i - claim) (by omega)
    have here : claim + (i - claim) = i := by omega
    rw [here] at kept
    exact (r.outside i low high).trans (kept.trans (congrArg Object.shown r.taken))
  · exact (r.inside claim (Nat.le_refl _) r.order).trans (congrArg Object.working r.taken)

/-- Logkeeper's premise about a restore that publishes. -/
theorem published [DecidableEq K] (h : History Final obj) (r : Restored o v obj claim pub turn through root) :
    _root_.Logkeeper.PublicReads.Published o v claim pub through root := by
  obtain ⟨order, base, parked, before⟩ := published_premises h r
  exact ⟨order, base, parked, before⟩

/-- **No public read goes back around a restore that publishes.** The second read begins after the first one answered.
RTDB's part is `published`. The rest is Logkeeper's `reads_in_order`. -/
theorem public_reads_in_order [DecidableEq K] {D : Type} {H : ChainHash D R} {d0 : D} {A G : Nat → Ledger K R X}
    {m n : Nat} (h : History Final obj) (r : Restored o v obj claim pub turn through root) (hash : ChainInjective H)
    (public_ : Native H d0 o) (view : Native H d0 v) (bo : Built H d0 o m A) (bv : Built H d0 v n G)
    (lo : m ≤ o.length) (lv : n ≤ v.length) (reaches : pub ≤ m) {a₁ e₁ q₁ x₁ a₂ e₂ q₂ x₂ : Nat}
    (one : _root_.Logkeeper.PublicReads.Read o v pub a₁ e₁ q₁ x₁)
    (two : _root_.Logkeeper.PublicReads.Read o v pub a₂ e₂ q₂ x₂) (after : e₁ < a₂) (last : e₂ < n) : x₁ ≤ x₂ :=
  _root_.Logkeeper.PublicReads.reads_in_order (published h r) hash public_ view bo bv lo lv reaches one two after last

/-- **The published head is the working head of the view.** The restore ended with `head` public. If that is not the
parked base again and no End, it is what the view had at that instant. -/
theorem published_head (h : History Final obj) (r : Restored o v obj claim pub turn through root) {head : Head R}
    (opened : obj (pub + 1) = .open_ head) (moved : head ≠ .cold through root) (alive : ¬ Final head) :
    (v.state pub).head = head := by
  rcases h.each pub with same | write
  · have none_ : (Object.open_ head).turn = some turn :=
      (congrArg Object.turn (opened.symm.trans same)).trans r.still
    exact absurd none_ (by simp [Object.turn])
  · rw [opened] at write
    have pending : (obj pub).turn ≠ none := by
      rw [r.still]
      simp
    rcases write.opens pending with worked | based | final
    · exact (r.inside pub r.order (Nat.le_refl _)).trans worked.symm
    · have base := (published_premises h r).2.1 pub r.order (Nat.le_refl _)
      exact absurd (based.trans ((r.outside pub r.order (Nat.le_refl _)).symm.trans base)) moved
    · exact absurd final alive

end

/-! ## An example

A head parked at 4 is claimed, staged on segment 9, parked at 5 and published. The two traces have only the heads right.
They show that the premises can hold together, and are no executions of Logkeeper's model. -/

namespace Example

def parked (through : Nat) : Head Nat := .cold through id

def stored : Nat → Object (Head Nat)
  | 0 => .open_ (parked 4)
  | 1 => .pending 7 (parked 4) (parked 4)
  | 2 => .pending 7 (parked 4) (.hot 9)
  | 3 => .pending 7 (parked 4) (parked 5)
  | _ + 4 => .open_ (parked 5)

def Done (head : Head Nat) : Prop := head = .done

theorem history : History Done stored where
  each := fun i => match i with
    | 0 => .inr (.claim 7 (parked 4))
    | 1 => .inr (.stage 7 (parked 4) (parked 4) (.hot 9))
    | 2 => .inr (.stage 7 (parked 4) (.hot 9) (parked 5))
    | 3 => .inr (.publish 7 (parked 4) (parked 5))
    | _ + 4 => .inl rfl
  fresh := fun i t free taken j low => match i, free, taken, low with
    | 0, _, _, low => by
      have start : j = 0 := by omega
      rw [start]
      exact fun held => absurd (show (none : Option Nat) = some t from held) (by simp)
    | 1, free, _, _ => absurd (show some 7 = none from free) (by simp)
    | 2, free, _, _ => absurd (show some 7 = none from free) (by simp)
    | 3, free, _, _ => absurd (show some 7 = none from free) (by simp)
    | _ + 4, _, taken, _ => absurd (show (none : Option Nat) = some t from taken) (by simp)

def seen (head : Nat → Head Nat) : Trace Nat Unit Nat Unit where
  length := 5
  state := fun i => { Sys.init id (fun _ _ => 0) with head := head i }
  event := fun _ => .rest
  pick := fun _ _ => none

theorem restored : Restored (seen fun i => (stored i).shown) (seen fun i => (stored i).working) stored 1 3 7 4 id where
  order := by decide
  taken := rfl
  still := rfl
  outside := fun _ _ _ => rfl
  inside := fun _ _ _ => rfl
  before := fun _ _ => rfl

example : ((seen fun i => (stored i).shown).state 3).head = parked 4 :=
  (published_premises history restored).2.1 3 (by decide) (by decide)

example : ((seen fun i => (stored i).working).state 3).head = parked 5 :=
  published_head history restored rfl (fun same => absurd (Head.cold.inj same).1 (by decide))
    (fun same => by cases (show parked 5 = .done from same))

/-- Negative control: no write changes the public head of a pending restore. -/
example : ¬ Write (fun _ => True) (.pending 7 4 9) (.pending 7 5 9) := fun write => by cases write

/-- Negative control: `commit_head` refuses a write without a judged seal that would. -/
example : unsealed (3, 5) (3, 5) false true true = false := by decide

end Example

#print axioms unjudged_keeps
#print axioms published_premises
#print axioms public_reads_in_order
#print axioms published_head
#print axioms Example.restored

end RTDB.System.PublishedRestore
