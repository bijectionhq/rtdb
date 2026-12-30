import RTDB.Query.Binary64
import RTDB.Query.Operators

set_option autoImplicit false

/-!
# A hash never separates one group

A table of keys skips a row outside the probe's bucket without comparing it. So two keys that the table's equality puts
together must share a hash, or one group becomes two and a join loses a pair.

`Scalar.hash_of_same` is the leaf: a number hashes its value and a byte string its bytes, whatever its type, and that is
all their equality reads. `hash_of_together` carries it through lists and structs at any depth, under either null rule.
`total_perm` is the case of sets, maps and struct fields, whose members hash to a sum. Equality sorts both sides and then
ties them pair by pair, while the hash adds the members in stored order: `unordered_of_tied` says that this is enough.
`Time.hash_of_same` is the leaf of dates and times, which are compared as readings or by the instant a zone gives them.

Each leaf has a normal form (`Normal`): two keys are equal exactly when their normal forms are. So equality is an
equivalence (`Normal.refl`, `Normal.symm`, `Normal.trans`), and any hash of the normal form follows it
(`Normal.hash_of_same`), whatever word it uses. `Scalar.normal` and `Time.place` are the two.
Verus `member_hash` states the two steps of production, `fold_member` and `add_member`. A sum of members is `total` of
their hashes modulo 2^32 (`sum_is_total`), which `summed_of_tied` consumes.
`raw_bits_separate_one_number` and `types_separate_one_group` are the hashes that fail.

Premises, by reading: the conversion of an integer or decimal to binary64 depends on its value alone, and
`rtdb_columnar::xxhash32` is a function of its bytes.

Rust refinement: `rtdb_query::operators::keys::equality::KeyHash::{scalar, value}` and `keys::member_hash`, beside
`OrderKey::{equality, same_sql_group}`. The numeric form of a float is Verus `float_bits::numeric_classes`.
-/

namespace RTDB.Query.KeyHash

open RTDB.Query.Operators

/-! ## Normal forms -/

/-- `form` decides `same`. -/
def Normal {κ φ : Type} (same : κ → κ → Bool) (form : κ → φ) : Prop := ∀ a b, same a b = true ↔ form a = form b

section
variable {κ φ : Type} {same : κ → κ → Bool} {form : κ → φ}

theorem Normal.refl (n : Normal same form) (a : κ) : same a a = true := (n a a).mpr rfl

theorem Normal.symm (n : Normal same form) {a b : κ} (h : same a b = true) : same b a = true :=
  (n b a).mpr ((n a b).mp h).symm

theorem Normal.trans (n : Normal same form) {a b c : κ} (h : same a b = true) (k : same b c = true) :
    same a c = true :=
  (n a c).mpr (((n a b).mp h).trans ((n b c).mp k))

/-- A hash that reads only the normal form never separates equal keys. -/
theorem Normal.hash_of_same {ω : Type} (n : Normal same form) (word : φ → ω) {a b : κ} (h : same a b = true) :
    word (form a) = word (form b) := congrArg word ((n a b).mp h)

end

/-! ## Leaves -/

/-- A present scalar key: a number, a byte string of some type (text, keyword, binary, UUID), or an object id of some
catalog. `ν` is a number as stored, and `value` below is what it denotes. -/
inductive Scalar (ν β : Type) where
  | number (n : ν)
  | bytes (type : Nat) (content : β)
  | reference (kind : Nat) (n : ν)

variable {ν β Q W : Type}

/-- Equality reads a number's value and a byte string's content. An object id equals only one of its own catalog. -/
def Scalar.same [DecidableEq Q] [DecidableEq β] (value : ν → Q) : Scalar ν β → Scalar ν β → Bool
  | .number a, .number b => decide (value a = value b)
  | .bytes _ a, .bytes _ b => decide (a = b)
  | .reference k a, .reference l b => decide (k = l) && decide (value a = value b)
  | .number _, .bytes _ _ => false
  | .number _, .reference _ _ => false
  | .bytes _ _, .number _ => false
  | .bytes _ _, .reference _ _ => false
  | .reference _ _, .number _ => false
  | .reference _ _, .bytes _ _ => false

/-- What equality reads of a present scalar key. -/
inductive Scalar.Form (Q β : Type) where
  | number (q : Q)
  | bytes (content : β)
  | reference (kind : Nat) (q : Q)

def Scalar.normal (value : ν → Q) : Scalar ν β → Scalar.Form Q β
  | .number n => .number (value n)
  | .bytes _ content => .bytes content
  | .reference kind n => .reference kind (value n)

theorem Scalar.same_iff_normal [DecidableEq Q] [DecidableEq β] (value : ν → Q) :
    Normal (Scalar.same (β := β) value) (Scalar.normal value) := by
  intro a b
  cases a <;> cases b <;> simp [Scalar.same, Scalar.normal]

/-- The hash of a leaf: `word` of a number's value, `raw` of a byte string's content. -/
def Scalar.hash (value : ν → Q) (word : Q → W) (raw : β → W) : Scalar ν β → W
  | .number n => word (value n)
  | .bytes _ content => raw content
  | .reference _ n => word (value n)

theorem Scalar.hash_of_same [DecidableEq Q] [DecidableEq β] (value : ν → Q) (word : Q → W) (raw : β → W)
    (a b : Scalar ν β) (h : Scalar.same value a b = true) : a.hash value word raw = b.hash value word raw := by
  cases a <;> cases b <;> simp_all [Scalar.same, Scalar.hash]

/-! ## Lists and structs -/

variable {α H : Type}

mutual
/-- The hash of a key: `absent` for a NULL, `leaf` for a scalar, and the members of a list folded in order. -/
def hash (absent start : H) (leaf : α → H) (fold : H → H → H) : Nested α → H
  | .absent => absent
  | .atom a => leaf a
  | .list xs => hashAll absent start leaf fold xs start

/-- The members folded onto `acc`. -/
def hashAll (absent start : H) (leaf : α → H) (fold : H → H → H) : List (Nested α) → H → H
  | [], acc => acc
  | x :: xs, acc => hashAll absent start leaf fold xs (fold acc (hash absent start leaf fold x))
end

mutual
/-- Two keys that an equality puts together share a hash, whatever they hold and under either null rule. -/
theorem hash_of_together (nulls : Bool) (absent start : H) (leaf : α → H) (fold : H → H → H) (same : α → α → Bool)
    (coherent : ∀ a b, same a b = true → leaf a = leaf b) :
    ∀ x y : Nested α, together nulls same x y = true →
      hash absent start leaf fold x = hash absent start leaf fold y
  | .absent, .absent, _ => rfl
  | .atom a, .atom b, p => by
    simp only [together] at p
    simp only [hash]
    exact coherent a b p
  | .list xs, .list ys, p => by
    simp only [together] at p
    simp only [hash]
    exact hashAll_of_together nulls absent start leaf fold same coherent xs ys start p
  | .absent, .atom _, p => by simp [together] at p
  | .absent, .list _, p => by simp [together] at p
  | .atom _, .absent, p => by simp [together] at p
  | .atom _, .list _, p => by simp [together] at p
  | .list _, .absent, p => by simp [together] at p
  | .list _, .atom _, p => by simp [together] at p

theorem hashAll_of_together (nulls : Bool) (absent start : H) (leaf : α → H) (fold : H → H → H) (same : α → α → Bool)
    (coherent : ∀ a b, same a b = true → leaf a = leaf b) :
    ∀ (xs ys : List (Nested α)) (acc : H), togetherAll nulls same xs ys = true →
      hashAll absent start leaf fold xs acc = hashAll absent start leaf fold ys acc
  | [], [], _, _ => rfl
  | x :: xs, y :: ys, acc, p => by
    simp only [togetherAll, Bool.and_eq_true] at p
    simp only [hashAll]
    rw [hash_of_together nulls absent start leaf fold same coherent x y p.1]
    exact hashAll_of_together nulls absent start leaf fold same coherent xs ys _ p.2
  | [], _ :: _, _, p => by simp [togetherAll] at p
  | _ :: _, [], _, p => by simp [togetherAll] at p
end

/-! ## Sets, maps and struct fields -/

/-- The sum of the members' hashes, before Rust reduces it to a word. -/
def total : List Nat → Nat
  | [] => 0
  | h :: hs => h + total hs

/-- Members that pair off with equal hashes give one sum, in whatever order each side stores them. -/
theorem total_perm {xs ys : List Nat} (p : List.Perm xs ys) : total xs = total ys := by
  induction p with
  | nil => rfl
  | cons h _ ih => simp only [total, ih]
  | swap a b hs => simp only [total]; omega
  | trans _ _ first second => exact first.trans second

/-- What equality does with two sets after it sorted them: it ties their members pair by pair. -/
def tied (same : α → α → Bool) : List α → List α → Bool
  | [], [] => true
  | x :: xs, y :: ys => same x y && tied same xs ys
  | [], _ :: _ => false
  | _ :: _, [] => false

theorem total_of_tied {same : α → α → Bool} {member : α → Nat}
    (coherent : ∀ a b, same a b = true → member a = member b) :
    ∀ xs ys : List α, tied same xs ys = true → total (xs.map member) = total (ys.map member)
  | [], [], _ => rfl
  | x :: xs, y :: ys, p => by
    simp only [tied, Bool.and_eq_true] at p
    simp only [List.map_cons, total]
    rw [coherent x y p.1, total_of_tied coherent xs ys p.2]
  | [], _ :: _, p => by simp [tied] at p
  | _ :: _, [], p => by simp [tied] at p

/-- Two sets that equality puts together share a hash, whatever order each stores its members in. `sx` and `sy` are the
sorted members that `OrderKey::from_value` compares, and `xs` and `ys` the stored ones that `KeyHash::value` adds. -/
theorem unordered_of_tied {same : α → α → Bool} {member : α → Nat}
    (coherent : ∀ a b, same a b = true → member a = member b) {xs ys sx sy : List α}
    (left : List.Perm xs sx) (right : List.Perm ys sy) (together : tied same sx sy = true) :
    total (xs.map member) = total (ys.map member) :=
  (total_perm (left.map member)).trans
    ((total_of_tied coherent sx sy together).trans (total_perm (right.map member)).symm)

/-- The same of the word that production keeps (`KeyHash::value`, Verus `sum_is_total`). -/
theorem summed_of_tied {same : α → α → Bool} {member : α → Nat} (word : Nat)
    (coherent : ∀ a b, same a b = true → member a = member b) {xs ys sx sy : List α}
    (left : List.Perm xs sx) (right : List.Perm ys sy) (together : tied same sx sy = true) :
    total (xs.map member) % word = total (ys.map member) % word := by
  rw [unordered_of_tied coherent left right together]

/-! ## Entries of maps and fields of records -/

section
variable {κ υ : Type}

def pairAt (position : Nat) (first second : α) : α := if position = 0 then first else second

def foldMember (hash member : Nat) : Nat := (hash * 31 + member) % 4294967296

def addMember (sum member : Nat) : Nat := (sum + member) % 4294967296

private theorem reduce_accumulator (a b n : Nat) : (a + b) % n = (a % n + b) % n := by
  rw [Nat.add_mod a b n, Nat.add_mod (a % n) b n, Nat.mod_mod]

theorem addMember_total (xs : List Nat) (acc : Nat) (fits : acc < 4294967296) :
    xs.foldl addMember acc = (acc + total xs) % 4294967296 := by
  induction xs generalizing acc with
  | nil => simp [total, Nat.mod_eq_of_lt fits]
  | cons x xs ih =>
    have next : addMember acc x < 4294967296 :=
      Nat.mod_lt (acc + x) (show 0 < 4294967296 by decide)
    rw [List.foldl_cons, ih _ next, total, ← Nat.add_assoc]
    exact (reduce_accumulator (acc + x) (total xs) 4294967296).symm

def sameEntry (key : κ → κ → Bool) (value : υ → υ → Bool) (x y : κ × υ) : Bool :=
  key x.1 y.1 && value x.2 y.2

/-- Verus `pair_in_order` gives the two children to `fold_member` in order.
The enclosing sum mixes the completed entry once. -/
def entryHash (key : κ → Nat) (value : υ → Nat) (mix : Nat → Nat) (entry : κ × υ) : Nat :=
  mix ((key entry.1 * 31 + value entry.2) % 4294967296)

/-- The two children can have different types, as a field name and its payload do.
The same selector and fold visit a map entry. -/
def walkedEntry (key : κ → Nat) (value : υ → Nat) (mix : Nat → Nat) (entry : κ × υ) : Nat :=
  let child := fun i => pairAt (α := Sum κ υ) i (.inl entry.1) (.inr entry.2)
  let read := Sum.elim key value
  mix (foldMember (foldMember 0 (read (child 0))) (read (child 1)))

theorem walked_entry_hash (key : κ → Nat) (value : υ → Nat) (mix : Nat → Nat) (entry : κ × υ)
    (fits : key entry.1 < 4294967296) :
    walkedEntry key value mix entry = entryHash key value mix entry := by
  change mix (foldMember (foldMember 0 (key entry.1)) (value entry.2)) = _
  simp only [foldMember, entryHash, Nat.zero_mul, Nat.zero_add, Nat.mod_eq_of_lt fits]

/-- Keys and values may use different equalities, as names and values do in a record.
Only the order of whole entries can change between storage and comparison. -/
theorem entry_sum_of_tied {keyEq : κ → κ → Bool} {valueEq : υ → υ → Bool}
    {key : κ → Nat} {value : υ → Nat} (mix : Nat → Nat)
    (keys : ∀ a b, keyEq a b = true → key a = key b)
    (values : ∀ a b, valueEq a b = true → value a = value b)
    {xs ys sx sy : List (κ × υ)} (left : List.Perm xs sx) (right : List.Perm ys sy)
    (together : tied (sameEntry keyEq valueEq) sx sy = true) :
    total (xs.map (entryHash key value mix)) % 4294967296 =
      total (ys.map (entryHash key value mix)) % 4294967296 := by
  refine summed_of_tied (same := sameEntry keyEq valueEq) (member := entryHash key value mix)
    4294967296 ?_ left right together
  intro x y h
  simp only [sameEntry, Bool.and_eq_true] at h
  simp only [entryHash, keys x.1 y.1 h.1, values x.2 y.2 h.2]

/-- The actual ordered pair walk and wrapping accumulator preserve equality across storage permutations. -/
theorem walked_sum_of_tied {keyEq : κ → κ → Bool} {valueEq : υ → υ → Bool}
    {key : κ → Nat} {value : υ → Nat} (mix : Nat → Nat)
    (fits : ∀ a, key a < 4294967296)
    (keys : ∀ a b, keyEq a b = true → key a = key b)
    (values : ∀ a b, valueEq a b = true → value a = value b)
    {xs ys sx sy : List (κ × υ)} (left : List.Perm xs sx) (right : List.Perm ys sy)
    (together : tied (sameEntry keyEq valueEq) sx sy = true) :
    (xs.map (walkedEntry key value mix)).foldl addMember 0 =
      (ys.map (walkedEntry key value mix)).foldl addMember 0 := by
  have pair : walkedEntry key value mix = entryHash key value mix :=
    funext fun entry => walked_entry_hash key value mix entry (fits entry.1)
  rw [pair, addMember_total _ 0 (by decide), addMember_total _ 0 (by decide), Nat.zero_add, Nat.zero_add]
  exact entry_sum_of_tied mix keys values left right together

theorem swapping_the_children_changes_an_entry :
    entryHash id id id (17, 19) ≠ entryHash id id id (19, 17) := by decide

end

/-! ## Dates and times -/

/-- A date or a local time as it was written, or an instant. A date is the reading of its midnight. -/
inductive Time where
  | reading (at_ : Int)
  | instant (at_ : Int)

/-- Two readings are equal as written. A reading equals the instant that the session zone gives it, and a reading that
the zone skipped equals no instant (`LocalTime::cmp_instant`). -/
def Time.same (resolve : Int → Int) (skipped : Int → Bool) : Time → Time → Bool
  | .reading a, .reading b => decide (a = b)
  | .instant a, .instant b => decide (a = b)
  | .reading a, .instant i => !skipped a && decide (resolve a = i)
  | .instant i, .reading a => !skipped a && decide (resolve a = i)

/-- The normal form of a time (`OrderKey::time_place`). -/
inductive Place where
  | shown (instant : Int)
  | skipped (reading : Int)

/-- A reading that the zone showed is decided by its instant. A skipped one stands for itself. -/
def Time.place (resolve : Int → Int) (skipped : Int → Bool) : Time → Place
  | .reading a => if skipped a then .skipped a else .shown (resolve a)
  | .instant i => .shown i

/-- Equal times have one place, whatever the zone's rules are. -/
theorem Time.place_of_same (resolve : Int → Int) (skipped : Int → Bool) (a b : Time)
    (h : Time.same resolve skipped a b = true) : a.place resolve skipped = b.place resolve skipped := by
  cases a <;> cases b <;> simp_all [Time.same, Time.place]

/-- `offset` is the zone's offset at an instant (`ZoneId::offset_at`). A reading is shown exactly when its own offset is
the one that the zone has at its instant, which is the test of `ZoneId::locate`. -/
theorem Time.same_iff_place (resolve offset : Int → Int) (skipped : Int → Bool)
    (shown : ∀ a, skipped a = false → a = resolve a + offset (resolve a)) :
    Normal (Time.same resolve skipped) (Time.place resolve skipped) := by
  intro a b
  refine ⟨Time.place_of_same resolve skipped a b, fun h => ?_⟩
  cases a with
  | reading a =>
    cases b with
    | reading b =>
      cases ha : skipped a <;> cases hb : skipped b <;> simp [Time.place, ha, hb] at h
      · have readings : a = b := by rw [shown a ha, shown b hb, h]
        subst readings
        simp [Time.same]
      · subst h
        simp [Time.same]
    | instant i =>
      clear shown
      cases ha : skipped a <;> simp_all [Time.place, Time.same]
  | instant i =>
    cases b with
    | reading b =>
      clear shown
      cases hb : skipped b <;> simp_all [Time.place, Time.same]
    | instant j => simp_all [Time.place, Time.same]

/-- The hash that `KeyHash::placed` reads from the place alone. -/
theorem Time.hash_of_same (resolve : Int → Int) (skipped : Int → Bool) (word : Place → W) (a b : Time)
    (h : Time.same resolve skipped a b = true) :
    word (a.place resolve skipped) = word (b.place resolve skipped) :=
  congrArg word (Time.place_of_same resolve skipped a b h)

/-! ## Hashes that fail -/

/-- A hash of the reading separates a local time from the instant that it equals. -/
theorem readings_separate_one_time :
    Time.same (fun a => a - 3600) (fun _ => false) (.reading 3600) (.instant 0) = true ∧
      Time.place id (fun _ => false) (.reading 3600) ≠ Time.place id (fun _ => false) (.instant 0) := by
  constructor
  · simp [Time.same]
  · simp [Time.place]

/-- A hash that folds the members of a set in stored order separates one set from itself. -/
theorem a_fold_separates_one_set :
    [1, 2].foldl (fun hash member => hash * 31 + member) 0 ≠
      [2, 1].foldl (fun hash member => hash * 31 + member) 0 := by decide

/-- A hash of the raw bits separates the two zeros, which are one number. -/
theorem raw_bits_separate_one_number :
    ∃ a b : Nat, Binary64.numeric a = Binary64.numeric b ∧ a ≠ b := by
  refine ⟨0, 9223372036854775808, ?_, by decide⟩
  simp [Binary64.numeric, Binary64.zero_is_number, Binary64.minus_zero_is_number]

/-- A hash that reads the type of a byte string separates a text from the keyword of the same bytes, which one group
holds. -/
theorem types_separate_one_group (value : Unit → Unit) :
    Scalar.same (β := Unit) value (.bytes 0 ()) (.bytes 1 ()) = true ∧
      (Scalar.bytes 0 () : Scalar Unit Unit) ≠ .bytes 1 () := by
  constructor
  · simp [Scalar.same]
  · intro h
    injection h with types
    exact absurd types (by decide)

end RTDB.Query.KeyHash
