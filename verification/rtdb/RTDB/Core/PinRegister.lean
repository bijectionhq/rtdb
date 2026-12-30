import RTDB.Core.PinCharge

set_option autoImplicit false

namespace RTDB.Core.PinRegister

def later (prior incoming : Option Nat) : Prop :=
  match prior, incoming with
  | _, none => False
  | none, some _ => True
  | some a, some b => a < b

def original (prior incoming : Option Nat) : Option Nat :=
  match prior with
  | some generation => some generation
  | none => incoming

def initial (generation position : Nat) : Prop := generation = position

/-- A later enrollment cannot turn renewal of a recorded hold into a first placement.
An eligible retry still receives the old generation. -/
theorem renewal_generation (a b cursor : Nat) (h : later (some a) (some b)) :
    ¬ initial a b ∧
    PinCharge.replayGrant (some cursor) cursor (original (some a) (some b)) true true = some a := by
  change a < b at h
  exact ⟨Nat.ne_of_lt h, by simp [PinCharge.replayGrant, original]⟩

def freshRelease (armed request : Bool) : Prop := armed = false ∧ request = true

def enrollment (started armed read : Bool) (cursor position : Nat) : Prop :=
  started = true ∧ armed = false ∧ read = true ∧ cursor < position

theorem enrollment_unarmed (started armed read : Bool) (cursor position : Nat)
    (h : enrollment started armed read cursor position) :
    freshRelease armed true ∧ ¬ initial cursor position :=
  ⟨⟨h.2.1, rfl⟩, Nat.ne_of_lt h.2.2.2⟩

def continuesAt (follows : Bool) (held incoming : Int) : Prop :=
  follows = true ∧ held ≤ incoming

theorem continuation_transitive (a b c : Int)
    (ab : continuesAt true a b) (bc : continuesAt true b c) : continuesAt true a c :=
  ⟨rfl, Int.le_trans ab.2 bc.2⟩

inductive Verdict where
  | fits | early | long

def window (fits early : Bool) : Verdict :=
  match fits, early with
  | true, _ => .fits
  | false, true => .early
  | false, false => .long

def notice (counted : Option Nat) (whole : Nat) : Nat := counted.getD whole

theorem remedy_iff (fits early : Bool) :
    window fits early = .early ↔ fits = false ∧ early = true := by
  cases fits <;> cases early <;> simp [window]

theorem counted_notice_independent (micros a b : Nat) :
    notice (some micros) a = notice (some micros) b := rfl

def closed (entry : Option Bool) : Prop := entry.getD false = true

theorem closed_at_floor (lo expiry : Int) :
    closed (some (PinSettlement.Closed.holds (some lo) (some expiry))) ↔ lo < expiry := by
  simp [closed, PinSettlement.Closed.holds, RTDB.Log.Contract.liveAt_iff]

def fenced (onRefusal refused : Bool) : Prop := onRefusal = true ∧ refused = true

theorem commit_ignores_refusal (refused : Bool) : ¬ fenced false refused := by
  simp [fenced]

def classIndex (read durable : Bool) : UInt8 :=
  match read, durable with
  | true, _ => 0
  | false, true => 1
  | false, false => 2

theorem durable_index (read durable : Bool) :
    classIndex read durable = 1 ↔ read = false ∧ durable = true := by
  cases read <;> cases durable <;> decide

def hasMembers (size : Nat) : Prop := 0 < size

def mustEvict (room : Bool) : Prop := room = false

theorem eviction_has_victim (size cap : Nat) (positive : 0 < cap)
    (full : mustEvict (decide (size < cap))) : hasMembers size := by
  simp [mustEvict] at full
  unfold hasMembers
  omega

def sameEntry (names deadlines : Bool) : Prop := names = true ∧ deadlines = true

/-- A bounded entry precedes an unbounded one even at the largest timestamp. -/
def before (leftOpen : Bool) (a : Int) (rightOpen : Bool) (b : Int) (smaller : Bool) : Prop :=
  if leftOpen = rightOpen then a < b ∨ (a = b ∧ smaller = true)
  else leftOpen = false

theorem bounded_first (a b : Int) (smaller : Bool) :
    before false a true b smaller ∧ ¬ before true b false a smaller := by
  simp [before]

theorem earlier_deadline (a b : Int) (earlier : a < b) (smaller : Bool) :
    before false a false b smaller ∧ ¬ before false b false a (!smaller) := by
  simp [before] <;> omega

theorem tied_deadline (unbounded : Bool) (t : Int) (x y : Nat) :
    sameEntry (decide (x = y)) true ∨
      before unbounded t unbounded t (decide (x < y)) ∨
      before unbounded t unbounded t (decide (y < x)) := by
  simp [sameEntry, before]
  omega

end RTDB.Core.PinRegister
