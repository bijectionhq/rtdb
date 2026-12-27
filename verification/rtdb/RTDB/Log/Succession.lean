import Std

/-!
# The databases that continue one that ended

`rust/crates/log/src/succession.rs` and `rust/crates/log/src/head_annex/succession.rs`.
Logkeeper ends a log and names no other.
The closing write of the head carries the succession in its annex, so the end and its successors become visible together, and
an ended head takes no later write.
A split names two to sixteen children, each once and each with the digest of the filter that selects its rows.
A declared loss names at most one successor.

The segment keys of the ended log drop only once each successor that its end names is settled: it has a published root of its
own register, or its disposal is admitted (`rtdb_log::settled_children`).
An ordinary fork never holds them, because it begins on a stored root and reads its parent's patches and not its log.
A dropped log names no successor, so its keys wait for none.

| Model | Rust |
| --- | --- |
| `Successor`, `SplitChild`, `Succession` | `succession::{Successor, SplitChild, Succession}` |
| `admissible`, `encode`, `read` | `head_annex::succession::{admissible, put, read}` |
| `Standing`, `settled` | `settled_children::ChildStanding` and the admission of `SettledChildren` |

A name enters the codec as one part here. Its length prefix and its grammar are not modelled.
-/

namespace RTDB.Log.Succession

abbrev Digest32 := { bytes : List UInt8 // bytes.length = 32 }

/-- A database that continues another one. -/
structure Successor where
  domain : Nat
  pool : Nat
  db : Nat
  deriving DecidableEq

structure SplitChild where
  successor : Successor
  filter : Digest32
  deriving DecidableEq

inductive Succession where
  | split (children : List SplitChild)
  | lost (successor : Option Successor)
  deriving DecidableEq

def Succession.successors : Succession → List Successor
  | .split children => children.map (·.successor)
  | .lost successor => successor.toList

/-- `MAX_SPLIT_SUCCESSORS`. -/
def maxChildren : Nat := 16

/-- Each child is named once, whatever pool names it. -/
def distinct : List SplitChild → Bool
  | [] => true
  | child :: rest => rest.all (fun other => other.successor.db != child.successor.db) && distinct rest

def admissible : Succession → Bool
  | .split children => decide (2 ≤ children.length) && decide (children.length ≤ maxChildren) && distinct children
  | .lost _ => true

theorem distinct_iff (children : List SplitChild) :
    distinct children = true ↔ children.Pairwise (fun a b => b.successor.db ≠ a.successor.db) := by
  induction children with
  | nil => simp [distinct]
  | cons child rest ih =>
    simp only [distinct, Bool.and_eq_true, List.all_eq_true, bne_iff_ne, ih, List.pairwise_cons]

theorem a_split_is_admitted_iff (children : List SplitChild) :
    admissible (.split children) = true ↔
      2 ≤ children.length ∧ children.length ≤ maxChildren ∧
        children.Pairwise (fun a b => b.successor.db ≠ a.successor.db) := by
  simp only [admissible, Bool.and_eq_true, decide_eq_true_eq, distinct_iff, and_assoc]

/-! ## The annex section -/

inductive Part where
  | byte (value : Nat)
  | successor (named : Successor)
  | digest (bytes : List UInt8)

def childParts : List SplitChild → List Part
  | [] => []
  | child :: rest => .successor child.successor :: .digest child.filter.val :: childParts rest

def encode : Option Succession → List Part
  | none => [.byte 0]
  | some (.split children) => .byte 1 :: .byte children.length :: childParts children
  | some (.lost none) => [.byte 2]
  | some (.lost (some successor)) => [.byte 3, .successor successor]

def readChildren : Nat → List Part → Option (List SplitChild × List Part)
  | 0, rest => some ([], rest)
  | n + 1, .successor named :: .digest bytes :: rest =>
    if fits : bytes.length = 32 then
      (readChildren n rest).map fun read => (⟨named, ⟨bytes, fits⟩⟩ :: read.1, read.2)
    else none
  | _ + 1, _ => none

/-- The section before the admission. -/
def parse : List Part → Option (Option Succession × List Part)
  | .byte 0 :: rest => some (none, rest)
  | .byte 1 :: .byte count :: rest => (readChildren count rest).map fun read => (some (.split read.1), read.2)
  | .byte 2 :: rest => some (some (.lost none), rest)
  | .byte 3 :: .successor named :: rest => some (some (.lost (some named)), rest)
  | _ => none

def admitted : Option Succession → Bool
  | none => true
  | some succession => admissible succession

def read (parts : List Part) : Option (Option Succession × List Part) :=
  (parse parts).bind fun found => if admitted found.1 = true then some found else none

theorem children_read_back (children : List SplitChild) (rest : List Part) :
    readChildren children.length (childParts children ++ rest) = some (children, rest) := by
  induction children with
  | nil => rfl
  | cons child tail ih =>
    obtain ⟨named, ⟨bytes, width⟩⟩ := child
    simp [childParts, readChildren, width, ih]

/-- An admitted succession reads back exactly, and the sections after it are left alone. -/
theorem an_admitted_succession_reads_back (succession : Option Succession) (ok : admitted succession = true)
    (rest : List Part) : read (encode succession ++ rest) = some (succession, rest) := by
  have parsed : parse (encode succession ++ rest) = some (succession, rest) := by
    cases succession with
    | none => rfl
    | some named =>
      cases named with
      | split children => simp [encode, parse, children_read_back]
      | lost successor => cases successor <;> rfl
  simp [read, parsed, ok]

/-- No reader learns of a split into one child, into too many, or into one child named twice. -/
theorem only_an_admitted_succession_reads {parts rest : List Part} {succession : Option Succession}
    (found : read parts = some (succession, rest)) : admitted succession = true := by
  unfold read at found
  cases parsed : parse parts with
  | none => simp [parsed] at found
  | some pair =>
    rw [parsed] at found
    change (if admitted pair.1 = true then some pair else none) = some (succession, rest) at found
    by_cases ok : admitted pair.1 = true
    · rw [ite_eq_left ok] at found
      rw [Option.some.inj found] at ok
      exact ok
    · rw [ite_eq_right ok] at found
      cases found

/-! ## The keys of the ended log -/

/-- `ChildStanding`. A successor that cannot be read is unsettled, and so is one whose root is only pending. -/
inductive Standing where
  | ownRoot (through : Nat)
  | disposed
  | unsettled
  deriving DecidableEq

def Standing.settles : Standing → Bool
  | .ownRoot _ | .disposed => true
  | .unsettled => false

theorem settles_iff (standing : Standing) : standing.settles = true ↔ standing ≠ .unsettled := by
  cases standing <;> simp [Standing.settles]

/-- The databases that an end names, which are the only ones judged. -/
def named : Option Succession → List Successor
  | none => []
  | some succession => succession.successors

def settled (look : Successor → Standing) (ended : Option Succession) : Bool :=
  (named ended).all fun successor => (look successor).settles

theorem a_key_drop_waits_for_each_successor (look : Successor → Standing) (ended : Option Succession) :
    settled look ended = true ↔ ∀ successor ∈ named ended, look successor ≠ .unsettled := by
  simp only [settled, List.all_eq_true, settles_iff]

theorem one_unsettled_successor_keeps_the_keys (look : Successor → Standing) (ended : Option Succession)
    (successor : Successor) (names : successor ∈ named ended) (open_ : look successor = .unsettled) :
    settled look ended = false := by
  cases judged : settled look ended with
  | false => rfl
  | true => exact absurd open_ ((a_key_drop_waits_for_each_successor look ended).mp judged successor names)

/-- A drop, and a loss that nothing continues, wait for no database. -/
theorem an_end_without_successors_is_settled (look : Successor → Standing) :
    settled look none = true ∧ settled look (some (.lost none)) = true := ⟨rfl, rfl⟩

/-- Only the databases that the end names decide. An ordinary fork of the same parent changes nothing. -/
theorem a_fork_never_holds_the_keys (look other : Successor → Standing) (ended : Option Succession)
    (same : ∀ successor ∈ named ended, look successor = other successor) :
    settled look ended = settled other ended := by
  rw [Bool.eq_iff_iff, a_key_drop_waits_for_each_successor, a_key_drop_waits_for_each_successor]
  constructor
  · intro all successor names
    rw [← same successor names]
    exact all successor names
  · intro all successor names
    rw [same successor names]
    exact all successor names

/-! ## Controls -/

private def filled (byte : UInt8) : Digest32 := ⟨List.replicate 32 byte, by simp⟩

/-- Two children in two pools with two filters still name one database. -/
theorem a_pool_makes_no_second_child_control :
    admissible (.split [⟨⟨0, 0, 2⟩, filled 3⟩, ⟨⟨0, 1, 2⟩, filled 4⟩]) = false := rfl

/-- A split into one child is refused. -/
theorem a_single_child_control : admissible (.split [⟨⟨0, 0, 2⟩, filled 3⟩]) = false := rfl

/-- A digest carries no length of its own. -/
theorem a_length_prefix_control :
    readChildren 1 [.successor ⟨0, 0, 2⟩, .digest ([0, 0, 0, 32] ++ (filled 3).val)] = none := rfl

/-- One settled child does not release the keys that its sibling waits for. -/
theorem a_settled_sibling_control :
    settled (fun child => if child.db = 2 then .ownRoot 0 else .unsettled)
      (some (.split [⟨⟨0, 0, 2⟩, filled 3⟩, ⟨⟨0, 0, 5⟩, filled 4⟩])) = false := rfl

end RTDB.Log.Succession
