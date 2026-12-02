import RTDB.Repr.Events

namespace RTDB.Repr.Exec.MergeKeys

structure Key where
  iid : Nat
  system : Int
  ordinal : Nat
  valid : Int
  deriving DecidableEq

def Key.before (left right : Key) : Prop :=
  keyFieldsBefore left.iid ⟨left.system, left.ordinal⟩ left.valid
    right.iid ⟨right.system, right.ordinal⟩ right.valid

instance (left right : Key) : Decidable (left.before right) := by
  unfold Key.before keyFieldsBefore
  infer_instance

def Key.fields (key : Key) : List String :=
  [toString key.iid, toString key.system, toString key.ordinal, toString key.valid]

def observed (left right : Key) : String :=
  if left.before right then "accept" else if left = right then "duplicate" else "unsorted"

def examples (seed : Nat) : List (Key × Key) :=
  let base : Key := ⟨seed, 2 * Int.ofNat seed - 15, seed + 3, -(Int.ofNat seed)⟩
  [ (base, base),
    (base, { base with valid := base.valid + 1 }),
    (base, { base with valid := base.valid - 1 }),
    (base, { base with ordinal := base.ordinal + 1, valid := base.valid + 2 }),
    (base, { base with ordinal := base.ordinal - 1, valid := base.valid - 2 }),
    (base, { base with system := base.system + 1, ordinal := 0 }),
    (base, { base with system := base.system - 1, ordinal := base.ordinal + 9 }),
    (base, { base with iid := base.iid + 1, system := base.system + 5 }) ]

def fixture : String :=
  String.intercalate "\n" ((List.range 12).flatMap fun seed => (examples seed).map fun (left, right) =>
    String.intercalate "\t" (left.fields ++ right.fields ++ [observed left right])) ++ "\n"

end RTDB.Repr.Exec.MergeKeys
