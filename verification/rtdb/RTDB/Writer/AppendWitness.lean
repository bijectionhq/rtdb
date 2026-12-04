import Std

namespace RTDB.Writer.AppendWitness

structure Witness where
  through : Nat
  upper : Int

def ownWitness (folded : List Witness) (original : Nat) : Option Witness :=
  folded.find? fun witness => decide (original ≤ witness.through)

theorem first_witness_covering_the_original_supplies_its_clock
    (prior later : List Witness) (own : Witness) (original : Nat)
    (earlier : ∀ witness ∈ prior, witness.through < original) (covers : original ≤ own.through) :
    ownWitness (prior ++ own :: later) original = some own := by
  induction prior with
  | nil => simp [ownWitness, List.find?_cons, covers]
  | cons witness rest ih =>
    have before := earlier witness (by simp)
    have remaining := ih (fun next member => earlier next (List.mem_cons_of_mem _ member))
    simp only [ownWitness] at remaining
    simp [ownWitness, List.find?_cons, Nat.not_le_of_lt before, remaining]

def writerSettles (appendUpper : Option Int) (receiptTime cutoff : Int)
    (terminal reserved : Nat) : Bool :=
  appendUpper.any (fun upper => decide (upper < cutoff)) &&
    decide (receiptTime < cutoff ∧ terminal = reserved)

def replaySettles (orderedSettle : Bool) (folded : List Witness) (original : Nat) (cutoff : Int) : Bool :=
  orderedSettle && (ownWitness folded original).any (fun witness => decide (witness.upper < cutoff))

theorem replay_agrees_with_the_writer_on_its_own_witness
    (folded : List Witness) (original : Nat) (own : Witness) (receiptTime cutoff : Int)
    (terminal reserved : Nat) (recorded : ownWitness folded original = some own) :
    replaySettles (writerSettles (some own.upper) receiptTime cutoff terminal reserved) folded original cutoff =
      writerSettles (some own.upper) receiptTime cutoff terminal reserved := by
  by_cases timely : own.upper < cutoff <;> simp [replaySettles, writerSettles, recorded, timely]

theorem an_equal_upper_bound_refuses (receiptTime cutoff : Int) (terminal reserved : Nat) :
    writerSettles (some cutoff) receiptTime cutoff terminal reserved = false := by
  simp [writerSettles]

theorem replay_refuses_without_a_witness (folded : List Witness) (original : Nat) (cutoff : Int)
    (unknown : ownWitness folded original = none) : replaySettles true folded original cutoff = false := by
  simp [replaySettles, unknown]

end RTDB.Writer.AppendWitness
