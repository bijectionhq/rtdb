import RTDB.Recovery.CanonicalPages

set_option autoImplicit false

/-! Canonical protobuf messages, proved once for every list of fields.

A field is a minimal varint, a ZigZag varint, or bytes after their varint length, of any or of one fixed width.
A slot puts a one-byte key before a field, and says whether the field may be absent. A message is its slots in the
order of their keys and nothing after them. The Rust fields are in `rust/crates/value/src/proto_field.rs`, and the
messages of `contracts/records/` instantiate these laws.

`decode_iff` states both halves of the codec: the decoder accepts exactly the images, and gives back the message that
was written. So a decoder that also takes unknown, repeated or reordered fields, as protobuf permits, is another one.

A byte is a `Nat`, as in `RTDB.Recovery.CanonicalPages`. The laws hold for every such list, bytes or not. -/

namespace RTDB.Recovery.ProtoRecord

open RTDB.Recovery.CanonicalPages (varintBytes readVarint readVarint_prefix)

/-- Only written numbers are read. -/
theorem readVarint_exact (bytes : List Nat) :
    ∀ (n : Nat) (tail : List Nat), readVarint bytes = some (n, tail) → varintBytes n ++ tail = bytes := by
  induction bytes with
  | nil => intro n tail found; simp [readVarint] at found
  | cons b rest ih =>
    intro n tail found
    simp only [readVarint] at found
    by_cases small : b < 128
    · simp only [small, ↓reduceIte, Option.some.injEq, Prod.mk.injEq] at found
      rcases found with ⟨rfl, rfl⟩
      rw [varintBytes]
      simp [small]
    · simp only [small, ↓reduceIte] at found
      by_cases big : 256 ≤ b
      · simp [big] at found
      · simp only [big, ↓reduceIte] at found
        cases h : readVarint rest with
        | none => simp [h] at found
        | some p =>
          obtain ⟨high, more⟩ := p
          simp only [h] at found
          by_cases zero : high = 0
          · simp [zero] at found
          · simp only [zero, ↓reduceIte, Option.some.injEq, Prod.mk.injEq] at found
            rcases found with ⟨rfl, rfl⟩
            have same := ih high more h
            have large : ¬ 128 * high + (b - 128) < 128 := by omega
            have low : 128 + (128 * high + (b - 128)) % 128 = b := by omega
            have up : (128 * high + (b - 128)) / 128 = high := by omega
            rw [varintBytes]
            simp only [large, ↓reduceDIte, low, up, List.cons_append, same]

/-- A codec for the values of one type. -/
structure Field where
  Carrier : Type
  write : Carrier → List Nat
  read : List Nat → Option (Carrier × List Nat)
  read_write : ∀ v rest, read (write v ++ rest) = some (v, rest)
  write_read : ∀ bytes v rest, read bytes = some (v, rest) → write v ++ rest = bytes

/-- A field whose values are some of the values of another. -/
def Field.refine (field : Field) {α : Type} (ofValue : α → field.Carrier) (toValue : field.Carrier → Option α)
    (there : ∀ a, toValue (ofValue a) = some a) (back : ∀ v a, toValue v = some a → ofValue a = v) : Field where
  Carrier := α
  write a := field.write (ofValue a)
  read bytes := (field.read bytes).bind fun r => (toValue r.1).map fun a => (a, r.2)
  read_write a rest := by simp [field.read_write, there]
  write_read bytes a rest found := by
    obtain ⟨⟨v, tail⟩, read, found⟩ := Option.bind_eq_some_iff.mp found
    obtain ⟨b, value, same⟩ := Option.map_eq_some_iff.mp found
    cases same
    rw [back v a value]
    exact field.write_read bytes v tail read

/-- A minimal varint of any size. -/
abbrev varint : Field where
  Carrier := Nat
  write := varintBytes
  read := readVarint
  read_write := readVarint_prefix
  write_read := fun bytes n tail found => readVarint_exact bytes n tail found

/-- The bytes after their length. -/
def counted : Field where
  Carrier := List Nat
  write b := varintBytes b.length ++ b
  read bytes := (readVarint bytes).bind fun r =>
    if r.1 ≤ r.2.length then some (r.2.take r.1, r.2.drop r.1) else none
  read_write b rest := by
    rw [List.append_assoc, readVarint_prefix]
    simp
  write_read bytes b rest found := by
    obtain ⟨⟨n, tail⟩, read, found⟩ := Option.bind_eq_some_iff.mp found
    dsimp only at found
    split at found
    · next whole =>
      cases found
      rw [List.length_take_of_le whole, List.append_assoc, List.take_append_drop]
      exact readVarint_exact bytes n tail read
    · cases found

abbrev Number := Fin (2 ^ 64)

/-- An `i64`. -/
abbrev Signed := { i : Int // -(2 ^ 63) ≤ i ∧ i < 2 ^ 63 }

abbrev Blob := { b : List Nat // b.length < 2 ^ 64 }

abbrev Fixed (n : Nat) := { b : List Nat // b.length = n }

def number : Field :=
  varint.refine (α := Number) (fun n => n.val) (fun n => if small : n < 2 ^ 64 then some ⟨n, small⟩ else none)
    (fun n => by simp [n.isLt])
    (fun v n found => by
      split at found
      · cases found; rfl
      · cases found)

/-- The ZigZag code: `0, -1, 1, -2, …` are `0, 1, 2, 3, …`. -/
def zigzag (i : Int) : Nat := if i < 0 then (-2 * i - 1).toNat else (2 * i).toNat

def unzigzag (n : Nat) : Int := if n % 2 = 0 then (n / 2 : Nat) else -1 - (n / 2 : Nat)

theorem unzigzag_zigzag (i : Int) : unzigzag (zigzag i) = i := by
  by_cases negative : i < 0
  · have code : zigzag i = (-2 * i - 1).toNat := by simp [zigzag, negative]
    rw [code, unzigzag]
    split <;> omega
  · have code : zigzag i = (2 * i).toNat := by simp [zigzag, negative]
    rw [code, unzigzag]
    split <;> omega

theorem zigzag_unzigzag (n : Nat) : zigzag (unzigzag n) = n := by
  by_cases even : n % 2 = 0
  · have value : unzigzag n = ((n / 2 : Nat) : Int) := by simp [unzigzag, even]
    rw [value, zigzag]
    split <;> omega
  · have value : unzigzag n = -1 - ((n / 2 : Nat) : Int) := by simp [unzigzag, even]
    rw [value, zigzag]
    split <;> omega

def signed : Field :=
  varint.refine (α := Signed) (fun i => zigzag i.val)
    (fun n => if fits : -(2 ^ 63) ≤ unzigzag n ∧ unzigzag n < 2 ^ 63 then some ⟨unzigzag n, fits⟩ else none)
    (fun i => by
      obtain ⟨i, fits⟩ := i
      simp only [unzigzag_zigzag]
      split
      · rfl
      · next no => exact absurd fits no)
    (fun v i found => by
      split at found
      · cases found; exact zigzag_unzigzag v
      · cases found)

def blob : Field :=
  counted.refine (α := Blob) (fun b => b.val)
    (fun b => if small : b.length < 2 ^ 64 then some ⟨b, small⟩ else none)
    (fun b => by
      obtain ⟨b, small⟩ := b
      split
      · rfl
      · next no => exact absurd small no)
    (fun v b found => by
      split at found
      · cases found; rfl
      · cases found)

def fixed (n : Nat) : Field :=
  counted.refine (α := Fixed n) (fun b => b.val)
    (fun b => if sized : b.length = n then some ⟨b, sized⟩ else none)
    (fun b => by
      obtain ⟨b, sized⟩ := b
      split
      · rfl
      · next no => exact absurd sized no)
    (fun v b found => by
      split at found
      · cases found; rfl
      · cases found)

inductive Slot where
  | needed (key : Nat) (field : Field)
  | optional (key : Nat) (field : Field)

def Slot.key : Slot → Nat
  | .needed key _ => key
  | .optional key _ => key

@[reducible] def Slot.Carrier : Slot → Type
  | .needed _ field => field.Carrier
  | .optional _ field => Option field.Carrier

def Slot.write : (slot : Slot) → slot.Carrier → List Nat
  | .needed key field, v => key :: field.write v
  | .optional _ _, none => []
  | .optional key field, some v => key :: field.write v

def Slot.read : (slot : Slot) → List Nat → Option (slot.Carrier × List Nat)
  | .needed _ _, [] => none
  | .needed key field, b :: rest => if b = key then field.read rest else none
  | .optional _ _, [] => some (none, [])
  | .optional key field, b :: rest =>
    if b = key then (field.read rest).map fun r => (some r.1, r.2) else some (none, b :: rest)

/-- What follows an optional field must not start with its key, or an absent field would be read. -/
theorem Slot.read_write (slot : Slot) (v : slot.Carrier) (rest : List Nat) (other : rest.head? ≠ some slot.key) :
    slot.read (slot.write v ++ rest) = some (v, rest) := by
  cases slot with
  | needed key field =>
    show (if key = key then field.read (field.write v ++ rest) else none) = _
    simp [field.read_write]
  | optional key field =>
    cases v with
    | some v =>
      show (if key = key then (field.read (field.write v ++ rest)).map _ else _) = _
      simp [field.read_write]
    | none =>
      cases rest with
      | nil => rfl
      | cons b tail =>
        have different : ¬ b = key := fun same => other (by simp [Slot.key, same])
        show (if b = key then _ else some (none, b :: tail)) = _
        simp [different]

theorem Slot.write_read (slot : Slot) (bytes : List Nat) (v : slot.Carrier) (rest : List Nat)
    (found : slot.read bytes = some (v, rest)) : slot.write v ++ rest = bytes := by
  cases slot with
  | needed key field =>
    cases bytes with
    | nil => simp [Slot.read] at found
    | cons b tail =>
      simp only [Slot.read] at found
      split at found
      · next same =>
        subst same
        exact congrArg (b :: ·) (field.write_read tail v rest found)
      · cases found
  | optional key field =>
    cases bytes with
    | nil => simp only [Slot.read] at found; cases found; rfl
    | cons b tail =>
      simp only [Slot.read] at found
      split at found
      · next same =>
        subst same
        obtain ⟨⟨w, more⟩, read, pair⟩ := Option.map_eq_some_iff.mp found
        cases pair
        exact congrArg (b :: ·) (field.write_read tail w more read)
      · cases found; rfl

@[reducible] def Row : List Slot → Type
  | [] => Unit
  | slot :: slots => slot.Carrier × Row slots

def image : (slots : List Slot) → Row slots → List Nat
  | [], _ => []
  | slot :: slots, row => slot.write row.1 ++ image slots row.2

/-- Read every slot, then refuse any byte that follows. -/
def decode : (slots : List Slot) → List Nat → Option (Row slots)
  | [], [] => some ()
  | [], _ :: _ => none
  | slot :: slots, bytes =>
    match slot.read bytes with
    | none => none
    | some (v, rest) => (decode slots rest).map (fun row => (v, row))

/-- The keys rise, as protobuf writers put them. -/
abbrev Ascending (slots : List Slot) : Prop := (slots.map Slot.key).Pairwise (· < ·)

/-- An image starts with the key of one of its slots, if it has a first byte. -/
theorem image_head (slots : List Slot) (key : Nat) (above : ∀ k ∈ slots.map Slot.key, key < k) (row : Row slots) :
    (image slots row).head? ≠ some key := by
  induction slots with
  | nil => simp [image]
  | cons slot slots ih =>
    obtain ⟨v, tail⟩ := row
    have first : key < slot.key := above _ (by simp)
    have later := ih (fun k mem => above k (by simp only [List.map_cons, List.mem_cons]; exact Or.inr mem)) tail
    cases slot with
    | needed k field =>
      show some k ≠ some key
      exact fun same => absurd (Option.some.inj same) (Nat.ne_of_gt first)
    | optional k field =>
      cases v with
      | none => exact later
      | some v =>
        show some k ≠ some key
        exact fun same => absurd (Option.some.inj same) (Nat.ne_of_gt first)

/-- The decoder accepts exactly the images, and gives back the row written. -/
theorem decode_iff (slots : List Slot) (ascending : Ascending slots) :
    ∀ (bytes : List Nat) (row : Row slots), decode slots bytes = some row ↔ image slots row = bytes := by
  induction slots with
  | nil =>
    intro bytes row
    cases bytes <;> simp [decode, image]
  | cons slot slots ih =>
    intro bytes row
    obtain ⟨v, tail⟩ := row
    obtain ⟨above, later⟩ := List.pairwise_cons.mp ascending
    constructor
    · intro found
      simp only [decode] at found
      split at found
      · cases found
      · next w rest read =>
        obtain ⟨more, decoded, same⟩ := Option.map_eq_some_iff.mp found
        cases same
        show slot.write v ++ image slots tail = bytes
        rw [(ih later rest tail).mp decoded]
        exact Slot.write_read slot bytes v rest read
    · intro same
      subst same
      have read := Slot.read_write slot v (image slots tail) (image_head slots slot.key above tail)
      show decode (slot :: slots) (slot.write v ++ image slots tail) = some (v, tail)
      simp only [decode, read, (ih later (image slots tail) tail).mpr rfl, Option.map_some]

/-- The same law for a structure with the fields of a row. -/
theorem mapped_iff {α : Type} {slots : List Slot} (ascending : Ascending slots) (row : α → Row slots)
    (ofRow : Row slots → α) (there : ∀ r, row (ofRow r) = r) (back : ∀ v, ofRow (row v) = v)
    (bytes : List Nat) (v : α) :
    (decode slots bytes).map ofRow = some v ↔ image slots (row v) = bytes := by
  constructor
  · intro found
    obtain ⟨r, decoded, same⟩ := Option.map_eq_some_iff.mp found
    rw [← same, there]
    exact (decode_iff slots ascending bytes r).mp decoded
  · intro same
    rw [(decode_iff slots ascending bytes (row v)).mpr same, Option.map_some, back]

/-- One decoder for every image leaves no two values with one image. -/
theorem injective_of_decode {α β : Type} {image : α → β} {decode : β → Option α}
    (law : ∀ b v, decode b = some v ↔ image v = b) (v w : α) (same : image v = image w) : v = w :=
  Option.some.inj (((law (image v) v).mpr rfl).symm.trans ((law (image v) w).mpr same.symm))

/-- Control: without the order of the keys the law fails. An absent field is read from the field after it. -/
theorem repeated_key_is_ambiguous :
    image [.optional 8 varint, .optional 8 varint] (none, some (1 : Nat), ())
      = image [.optional 8 varint, .optional 8 varint] (some (1 : Nat), none, ()) := rfl

/-- Control: a required field that is absent is refused. -/
theorem absent_refused (key : Nat) (field : Field) : decode [.needed key field] [] = none := rfl

/-- Control: bytes after an absent optional field are refused, so an unknown field is. -/
theorem unknown_refused (field : Field) : decode [.optional 8 field] [16, 1] = none := rfl

end RTDB.Recovery.ProtoRecord
