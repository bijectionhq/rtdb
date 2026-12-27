import RTDB.Transaction.DecisionEncoding

set_option autoImplicit false
set_option warningAsError true

/-!
# The one form of a stored record

`#[derive(CanonicalCodec)]` (`rust/crates/codec-derive`, over `rtdb_value::codec`) writes and reads a record. This module is
its law, over byte strings of any length. A `Codec` writes a value in front of what follows and reads it back. `reads` is
both halves of that at once: the reader gives a value and a rest exactly when they are what was written. So what was
written reads back, no value has two forms, and all other bytes are refused.

The forms of the fields are a word (`word`), bytes of a known number (`fixed`) and a counted list (`Codec.many`). They are
closed under pairs, under a prefix that is a magic or a version (`Codec.behind`), under the arms of an enum
(`Codec.arms`), and along an `Iso`. `Tags.find_iff` is tag exhaustiveness: a tag that names no variant is refused, and
one that names a variant reads that variant only.

The records at the end are examples from the Verus area `canonical_codec`, in the order of their fields. The area checks the
expansion of each record, so a record needs no copy here. An example is written as nested pairs, and the derive packs it in a balanced tree. The bytes are the same, since they do not depend on how the
pairs nest. A signed number is its word in two's complement.
-/

namespace RTDB.Recovery.StoredRecords

open RTDB.Core.Values (Byte bigEndian big_endian_length big_endian_word unsignedWord unsigned_word_fits_in_its_bytes
  equal_width_words_are_injective)
open RTDB.Transaction.DecisionEncoding (Code)

/-- A writer and the reader that takes exactly what it wrote, for the values `ok` admits. -/
structure Codec (α : Type) where
  write : α → List Byte
  ok : α → Prop
  read : List Byte → Option (α × List Byte)
  reads : ∀ bytes a rest, read bytes = some (a, rest) ↔ ok a ∧ write a ++ rest = bytes

variable {α β : Type}

/-- The bytes determine the value and where it ends, so a codec is a `Code`. -/
def Codec.code (c : Codec α) : Code α where
  enc := c.write
  ok := c.ok
  sep a b x y ha hb h := by
    have one := (c.reads (c.write a ++ x) a x).mpr ⟨ha, rfl⟩
    have two := (c.reads (c.write a ++ x) b y).mpr ⟨hb, h.symm⟩
    exact Prod.mk.inj (Option.some.inj (one.symm.trans two))

/-! ## Whole records -/

/-- `read_image`: a value with nothing behind it. -/
def Codec.decode (c : Codec α) (bytes : List Byte) : Option α :=
  (c.read bytes).bind fun p => if p.2 = [] then some p.1 else none

/-- The reader accepts exactly the images, and gives back the value that was written. -/
theorem Codec.decode_iff (c : Codec α) (bytes : List Byte) (a : α) :
    c.decode bytes = some a ↔ c.ok a ∧ c.write a = bytes := by
  constructor
  · intro h
    obtain ⟨p, found, last⟩ := Option.bind_eq_some_iff.mp h
    obtain ⟨okay, joined⟩ := (c.reads bytes p.1 p.2).mp found
    by_cases whole : p.2 = []
    · rw [ite_eq_left whole] at last
      rw [whole, List.append_nil] at joined
      rw [← Option.some.inj last]
      exact ⟨okay, joined⟩
    · rw [ite_eq_right whole] at last
      cases last
  · rintro ⟨okay, joined⟩
    have found := (c.reads bytes a []).mpr ⟨okay, (List.append_nil _).trans joined⟩
    refine Option.bind_eq_some_iff.mpr ⟨(a, []), found, ?_⟩
    show (if ([] : List Byte) = [] then some a else none) = some a
    exact ite_eq_left rfl

theorem Codec.written_reads_back (c : Codec α) {a : α} (okay : c.ok a) : c.decode (c.write a) = some a :=
  (c.decode_iff _ a).mpr ⟨okay, rfl⟩

/-- No value has two forms. -/
theorem Codec.one_form (c : Codec α) {one two : List Byte} {a : α} (h : c.decode one = some a)
    (k : c.decode two = some a) : one = two :=
  ((c.decode_iff one a).mp h).2.symm.trans ((c.decode_iff two a).mp k).2

/-- No two values share their bytes. -/
theorem Codec.binds (c : Codec α) {a b : α} (ha : c.ok a) (hb : c.ok b) (h : c.write a = c.write b) : a = b :=
  c.code.binds ha hb h

/-- Bytes behind a whole record are refused. -/
theorem Codec.longer_is_refused (c : Codec α) {a : α} (okay : c.ok a) {more : List Byte} (longer : more ≠ []) :
    c.decode (c.write a ++ more) = none := by
  have found := (c.reads (c.write a ++ more) a more).mpr ⟨okay, rfl⟩
  unfold Codec.decode
  rw [found]
  show (if more = [] then some a else none) = none
  exact ite_eq_right longer

/-! ## Fields -/

def readFixed (n : Nat) (bytes : List Byte) : Option (List Byte × List Byte) :=
  if n ≤ bytes.length then some (bytes.take n, bytes.drop n) else none

theorem read_fixed (n : Nat) (bytes a rest : List Byte) :
    readFixed n bytes = some (a, rest) ↔ a.length = n ∧ a ++ rest = bytes := by
  unfold readFixed
  constructor
  · intro h
    by_cases enough : n ≤ bytes.length
    · rw [ite_eq_left enough] at h
      obtain ⟨head, tail⟩ := Prod.mk.inj (Option.some.inj h)
      rw [← head, ← tail]
      exact ⟨List.length_take_of_le enough, List.take_append_drop n bytes⟩
    · rw [ite_eq_right enough] at h
      cases h
  · rintro ⟨rfl, rfl⟩
    have enough : a.length ≤ (a ++ rest).length := by
      rw [List.length_append]
      exact Nat.le_add_right _ _
    rw [ite_eq_left enough, List.take_left, List.drop_left]

/-- `n` bytes whose number the reader knows. -/
def fixed (n : Nat) : Codec (List Byte) where
  write a := a
  ok a := a.length = n
  read := readFixed n
  reads := read_fixed n

theorem big_endian_unsigned {width : Nat} (bytes : List Byte) (size : bytes.length = width) :
    bigEndian width (unsignedWord bytes) = bytes := by
  have fits := unsigned_word_fits_in_its_bytes bytes
  rw [size] at fits
  exact equal_width_words_are_injective _ _ ((big_endian_length width _).trans size.symm) (big_endian_word width _ fits)

/-- A number in `width` bytes, the most significant first. -/
def word (width : Nat) : Codec Nat where
  write := bigEndian width
  ok n := n < 256 ^ width
  read bytes := (readFixed width bytes).map fun p => (unsignedWord p.1, p.2)
  reads bytes n rest := by
    constructor
    · intro h
      obtain ⟨p, found, same⟩ := Option.map_eq_some_iff.mp h
      obtain ⟨size, joined⟩ := (read_fixed width bytes p.1 p.2).mp found
      obtain ⟨value, tail⟩ := Prod.mk.inj same
      have fits := unsigned_word_fits_in_its_bytes p.1
      rw [size] at fits
      subst value
      subst tail
      refine ⟨fits, ?_⟩
      show bigEndian width (unsignedWord p.1) ++ p.2 = bytes
      rw [big_endian_unsigned p.1 size]
      exact joined
    · rintro ⟨fits, joined⟩
      have found := (read_fixed width bytes (bigEndian width n) rest).mpr ⟨big_endian_length width n, joined⟩
      exact Option.map_eq_some_iff.mpr ⟨_, found, Prod.ext (big_endian_word width n fits) rfl⟩

/-- No bytes. -/
def unit : Codec Unit where
  write _ := []
  ok _ := True
  read bytes := some ((), bytes)
  reads bytes _ rest := by
    constructor
    · intro h
      exact ⟨trivial, (Prod.mk.inj (Option.some.inj h)).2.symm⟩
    · rintro ⟨_, joined⟩
      have same : bytes = rest := Eq.symm joined
      exact congrArg (fun tail => some ((), tail)) same

/-! ## Combinators -/

def Codec.pair (f : Codec α) (g : Codec β) : Codec (α × β) where
  write p := f.write p.1 ++ g.write p.2
  ok p := f.ok p.1 ∧ g.ok p.2
  read bytes := (f.read bytes).bind fun p => (g.read p.2).map fun q => ((p.1, q.1), q.2)
  reads bytes a rest := by
    constructor
    · intro h
      obtain ⟨p, first, h⟩ := Option.bind_eq_some_iff.mp h
      obtain ⟨q, second, same⟩ := Option.map_eq_some_iff.mp h
      obtain ⟨one, front⟩ := (f.reads bytes p.1 p.2).mp first
      obtain ⟨two, back⟩ := (g.reads p.2 q.1 q.2).mp second
      obtain ⟨value, tail⟩ := Prod.mk.inj same
      subst value
      subst tail
      refine ⟨⟨one, two⟩, ?_⟩
      show (f.write p.1 ++ g.write q.1) ++ q.2 = bytes
      rw [List.append_assoc, back, front]
    · rintro ⟨⟨one, two⟩, joined⟩
      have first := (f.reads bytes a.1 (g.write a.2 ++ rest)).mpr ⟨one, (List.append_assoc _ _ _).symm.trans joined⟩
      have second := (g.reads (g.write a.2 ++ rest) a.2 rest).mpr ⟨two, rfl⟩
      exact Option.bind_eq_some_iff.mpr ⟨_, first, Option.map_eq_some_iff.mpr ⟨_, second, rfl⟩⟩

/-- A value behind a magic or a version. Any other prefix is refused. -/
def Codec.behind (front : List Byte) (c : Codec α) : Codec α where
  write a := front ++ c.write a
  ok := c.ok
  read bytes := (readFixed front.length bytes).bind fun p => if p.1 = front then c.read p.2 else none
  reads bytes a rest := by
    constructor
    · intro h
      obtain ⟨p, found, h⟩ := Option.bind_eq_some_iff.mp h
      obtain ⟨_, joined⟩ := (read_fixed front.length bytes p.1 p.2).mp found
      by_cases same : p.1 = front
      · rw [ite_eq_left same] at h
        obtain ⟨okay, body⟩ := (c.reads p.2 a rest).mp h
        rw [same] at joined
        refine ⟨okay, ?_⟩
        show (front ++ c.write a) ++ rest = bytes
        rw [List.append_assoc, body, joined]
      · rw [ite_eq_right same] at h
        cases h
    · rintro ⟨okay, joined⟩
      have found := (read_fixed front.length bytes front (c.write a ++ rest)).mpr
        ⟨rfl, (List.append_assoc _ _ _).symm.trans joined⟩
      refine Option.bind_eq_some_iff.mpr ⟨_, found, ?_⟩
      show (if front = front then c.read (c.write a ++ rest) else none) = some (a, rest)
      rw [ite_eq_left (rfl : front = front)]
      exact (c.reads (c.write a ++ rest) a rest).mpr ⟨okay, rfl⟩

/-- The tags of an enum: each variant has one, and no two share it. The derive refuses any other declaration. -/
structure Tags (ι : Type) where
  tag : ι → Byte
  all : List ι
  every : ∀ i, i ∈ all
  distinct : ∀ i j, tag i = tag j → i = j

def Tags.find {ι : Type} (tags : Tags ι) (b : Byte) : Option ι := tags.all.find? fun i => decide (tags.tag i = b)

/-- A tag names one variant, and every variant is found by its tag. -/
theorem Tags.find_iff {ι : Type} (tags : Tags ι) (b : Byte) (i : ι) : tags.find b = some i ↔ tags.tag i = b := by
  constructor
  · intro h
    exact of_decide_eq_true (List.find?_some (p := fun i => decide (tags.tag i = b)) h)
  · intro named
    cases found : tags.find b with
    | none =>
      have refused := List.find?_eq_none.mp (show tags.all.find? (fun i => decide (tags.tag i = b)) = none from found)
        i (tags.every i)
      exact absurd (decide_eq_true named) refused
    | some j =>
      have other := of_decide_eq_true (List.find?_some (p := fun i => decide (tags.tag i = b)) found)
      rw [tags.distinct j i (other.trans named.symm)]

def Codec.readArm {ι : Type} (tags : Tags ι) {arm : ι → Type} (c : ∀ i, Codec (arm i)) :
    List Byte → Option ((Σ i, arm i) × List Byte)
  | [] => none
  | b :: rest => (tags.find b).bind fun i => ((c i).read rest).map fun p => (⟨i, p.1⟩, p.2)

/-- One variant and its fields, after the tag that says which. -/
def Codec.arms {ι : Type} (tags : Tags ι) {arm : ι → Type} (c : ∀ i, Codec (arm i)) : Codec (Σ i, arm i) where
  write a := tags.tag a.1 :: (c a.1).write a.2
  ok a := (c a.1).ok a.2
  read := Codec.readArm tags c
  reads bytes a rest := by
    cases bytes with
    | nil =>
      constructor
      · intro h
        exact nomatch (show (none : Option ((Σ i, arm i) × List Byte)) = some (a, rest) from h)
      · rintro ⟨_, joined⟩
        exact nomatch (show tags.tag a.1 :: ((c a.1).write a.2 ++ rest) = [] from joined)
    | cons b tail =>
      constructor
      · intro h
        obtain ⟨i, found, h⟩ := Option.bind_eq_some_iff.mp h
        obtain ⟨p, body, same⟩ := Option.map_eq_some_iff.mp h
        obtain ⟨okay, joined⟩ := ((c i).reads tail p.1 p.2).mp body
        obtain ⟨value, last⟩ := Prod.mk.inj same
        subst value
        subst last
        refine ⟨okay, ?_⟩
        show tags.tag i :: ((c i).write p.1 ++ p.2) = b :: tail
        rw [joined, (tags.find_iff b i).mp found]
      · obtain ⟨i, a⟩ := a
        rintro ⟨okay, joined⟩
        have parts := List.cons.inj (show tags.tag i :: ((c i).write a ++ rest) = b :: tail from joined)
        have found := (tags.find_iff b i).mpr parts.1
        have body := ((c i).reads tail a rest).mpr ⟨okay, parts.2⟩
        exact Option.bind_eq_some_iff.mpr ⟨i, found, Option.map_eq_some_iff.mpr ⟨_, body, rfl⟩⟩

def Codec.items (f : Codec α) : List α → List Byte
  | [] => []
  | a :: rest => f.write a ++ Codec.items f rest

def Codec.readItems (f : Codec α) : Nat → List Byte → Option (List α × List Byte)
  | 0, bytes => some ([], bytes)
  | n + 1, bytes => (f.read bytes).bind fun p => (Codec.readItems f n p.2).map fun q => (p.1 :: q.1, q.2)

theorem Codec.read_items (f : Codec α) : ∀ (n : Nat) (bytes : List Byte) (as : List α) (rest : List Byte),
    Codec.readItems f n bytes = some (as, rest) ↔ as.length = n ∧ (∀ a ∈ as, f.ok a) ∧ Codec.items f as ++ rest = bytes
  | 0, bytes, as, rest => by
    constructor
    · intro h
      obtain ⟨empty, tail⟩ := Prod.mk.inj (Option.some.inj (show some ([], bytes) = some (as, rest) from h))
      subst empty
      subst tail
      exact ⟨rfl, fun _ member => absurd member List.not_mem_nil, rfl⟩
    · rintro ⟨size, _, joined⟩
      cases as with
      | nil =>
        have same : bytes = rest := Eq.symm joined
        exact congrArg (fun tail => some (([] : List α), tail)) same
      | cons _ _ => exact absurd size (Nat.succ_ne_zero _)
  | n + 1, bytes, as, rest => by
    constructor
    · intro h
      rw [Codec.readItems] at h
      obtain ⟨p, first, h⟩ := Option.bind_eq_some_iff.mp h
      obtain ⟨q, others, same⟩ := Option.map_eq_some_iff.mp h
      obtain ⟨one, front⟩ := (f.reads bytes p.1 p.2).mp first
      obtain ⟨size, more, back⟩ := (Codec.read_items f n p.2 q.1 q.2).mp others
      obtain ⟨value, tail⟩ := Prod.mk.inj same
      subst value
      subst tail
      refine ⟨congrArg Nat.succ size, List.forall_mem_cons.mpr ⟨one, more⟩, ?_⟩
      show (f.write p.1 ++ Codec.items f q.1) ++ q.2 = bytes
      rw [List.append_assoc, back, front]
    · rintro ⟨size, okay, joined⟩
      cases as with
      | nil => exact absurd (show 0 = n + 1 from size) (Nat.succ_ne_zero n).symm
      | cons a as =>
        obtain ⟨one, more⟩ := List.forall_mem_cons.mp okay
        have flat : f.write a ++ (Codec.items f as ++ rest) = bytes := (List.append_assoc _ _ _).symm.trans joined
        have first := (f.reads bytes a (Codec.items f as ++ rest)).mpr ⟨one, flat⟩
        have others := (Codec.read_items f n (Codec.items f as ++ rest) as rest).mpr ⟨Nat.succ.inj size, more, rfl⟩
        rw [Codec.readItems]
        exact Option.bind_eq_some_iff.mpr ⟨_, first, Option.map_eq_some_iff.mpr ⟨_, others, rfl⟩⟩

/-- The items after their number, which takes eight bytes. -/
def Codec.many (f : Codec α) : Codec (List α) where
  write as := bigEndian 8 as.length ++ Codec.items f as
  ok as := as.length < 256 ^ 8 ∧ ∀ a ∈ as, f.ok a
  read bytes := ((word 8).read bytes).bind fun p => Codec.readItems f p.1 p.2
  reads bytes as rest := by
    constructor
    · intro h
      obtain ⟨p, count, h⟩ := Option.bind_eq_some_iff.mp h
      obtain ⟨fits, front⟩ := ((word 8).reads bytes p.1 p.2).mp count
      obtain ⟨size, okay, back⟩ := (Codec.read_items f p.1 p.2 as rest).mp h
      have bounded : as.length < 256 ^ 8 := Nat.lt_of_le_of_lt (Nat.le_of_eq size) fits
      refine ⟨⟨bounded, okay⟩, ?_⟩
      show (bigEndian 8 as.length ++ Codec.items f as) ++ rest = bytes
      rw [List.append_assoc, back, size]
      exact front
    · rintro ⟨⟨fits, okay⟩, joined⟩
      have count := ((word 8).reads bytes as.length (Codec.items f as ++ rest)).mpr
        ⟨fits, (List.append_assoc _ _ _).symm.trans joined⟩
      exact Option.bind_eq_some_iff.mpr ⟨_, count, (Codec.read_items f _ _ as rest).mpr ⟨rfl, okay, rfl⟩⟩

/-- A record and the pairs of its fields say the same. -/
structure Iso (α β : Type) where
  make : α → β
  split : β → α
  split_make : ∀ a, split (make a) = a
  make_split : ∀ b, make (split b) = b

/-- The codec of the fields is the codec of the record. -/
def Codec.along (c : Codec α) (e : Iso α β) : Codec β where
  write b := c.write (e.split b)
  ok b := c.ok (e.split b)
  read bytes := (c.read bytes).map fun p => (e.make p.1, p.2)
  reads bytes b rest := by
    constructor
    · intro h
      obtain ⟨p, found, same⟩ := Option.map_eq_some_iff.mp h
      obtain ⟨value, tail⟩ := Prod.mk.inj same
      subst value
      subst tail
      show c.ok (e.split (e.make p.1)) ∧ c.write (e.split (e.make p.1)) ++ p.2 = bytes
      rw [e.split_make]
      exact (c.reads bytes p.1 p.2).mp found
    · intro written
      have found := (c.reads bytes (e.split b) rest).mpr written
      exact Option.map_eq_some_iff.mpr ⟨_, found, Prod.ext (e.make_split b) rfl⟩

/-! ## The stored records -/

def flagTag : Bool → Byte
  | false => 0
  | true => 1

theorem flag_tag_distinct (i j : Bool) (h : flagTag i = flagTag j) : i = j := by
  cases i <;> cases j <;> first | rfl | exact absurd h (by decide)

def flagTags : Tags Bool where
  tag := flagTag
  all := [false, true]
  every i := by cases i <;> decide
  distinct := flag_tag_distinct

/-- A truth value is a byte that is 0 or 1. -/
def flag : Codec Bool :=
  (Codec.arms flagTags (arm := fun _ => Unit) fun _ => unit).along
    ⟨fun a => a.1, fun b => ⟨b, ()⟩, fun _ => rfl, fun _ => rfl⟩

/-- The spatial encoding name is counted in bytes with a single length byte.
The catalog checks UTF-8 after reading this frame. -/
def encodingName : Codec (List Byte) where
  write name := bigEndian 1 name.length ++ name
  ok name := name.length < 256
  read bytes := ((word 1).read bytes).bind fun p => readFixed p.1 p.2
  reads bytes name rest := by
    constructor
    · intro h
      obtain ⟨p, count, h⟩ := Option.bind_eq_some_iff.mp h
      obtain ⟨fits, front⟩ := ((word 1).reads bytes p.1 p.2).mp count
      obtain ⟨size, back⟩ := (read_fixed p.1 p.2 name rest).mp h
      refine ⟨Nat.lt_of_le_of_lt (Nat.le_of_eq size) fits, ?_⟩
      show (bigEndian 1 name.length ++ name) ++ rest = bytes
      rw [List.append_assoc, back, size]
      exact front
    · rintro ⟨fits, joined⟩
      have count := ((word 1).reads bytes name.length (name ++ rest)).mpr
        ⟨fits, (List.append_assoc _ _ _).symm.trans joined⟩
      exact Option.bind_eq_some_iff.mpr ⟨_, count, (read_fixed _ _ name rest).mpr ⟨rfl, rfl⟩⟩

/-- The version and counted name of `spatial_index_spec/frame.rs`. -/
def spatialDeclaration : Codec (List Byte) := encodingName.behind [1]

theorem spatialDeclaration_iff (bytes name : List Byte) :
    spatialDeclaration.decode bytes = some name ↔
      name.length < 256 ∧ [1] ++ (bigEndian 1 name.length ++ name) = bytes :=
  spatialDeclaration.decode_iff bytes name

/-- Only varints, fixed words and length-delimited fields are carried in a transaction record. -/
def recordWire (wire : UInt8) : Option UInt8 :=
  if wire = 0 ∨ wire = 1 ∨ wire = 2 ∨ wire = 5 then some wire else none

theorem record_wire_iff (wire kept : UInt8) :
    recordWire wire = some kept ↔
      (wire = 0 ∨ wire = 1 ∨ wire = 2 ∨ wire = 5) ∧ wire = kept := by
  unfold recordWire
  split <;> simp_all

theorem record_groups_refused : recordWire 3 = none ∧ recordWire 4 = none := by decide

/-- The typed registry addresses each definition by the qualified name. -/
def registryKey (schema table : List UInt8) : List UInt8 := schema ++ (46 :: table)

theorem registry_key_binds_table (schema a b : List UInt8) :
    registryKey schema a = registryKey schema b ↔ a = b := by
  constructor
  · intro h
    unfold registryKey at h
    exact (List.cons.inj (List.append_cancel_left h)).2
  · rintro rfl
    rfl

/-- The cell has exactly the expected header and the decoder receives its entire suffix. -/
def registryPayload (front bytes body : List UInt8) : Prop :=
  bytes.take front.length = front ∧ bytes.drop front.length = body

theorem registry_payload_iff (front bytes body : List UInt8) :
    registryPayload front bytes body ↔ bytes = front ++ body := by
  constructor
  · rintro ⟨header, suffix⟩
    have joined := List.take_append_drop front.length bytes
    rw [header, suffix] at joined
    exact joined.symm
  · rintro rfl
    unfold registryPayload
    rw [List.take_left, List.drop_left]
    exact ⟨rfl, rfl⟩

theorem registry_reads_back (front body read : List UInt8) :
    registryPayload front (front ++ body) read ↔ body = read := by
  rw [registry_payload_iff]
  exact ⟨fun h => List.append_cancel_left h, congrArg (front ++ ·)⟩

def spatialWidth (columns : Nat) : Prop := columns < 17

def spatialColumn (bytes : Nat) (reserved fresh : Bool) : Prop :=
  bytes ≠ 0 ∧ reserved = false ∧ fresh = true

/-- Insertion into the set of preceding names must witness a new stored column. -/
theorem spatial_extension (prior : List String) (distinct : prior.Nodup) (name : String)
    (reserved : Bool) :
    spatialWidth (prior.length + 1) ∧
      spatialColumn name.utf8ByteSize reserved (decide (name ∉ prior)) ↔
    prior.length < 16 ∧ name.utf8ByteSize ≠ 0 ∧ reserved = false ∧ (name :: prior).Nodup := by
  have room : spatialWidth (prior.length + 1) ↔ prior.length < 16 := by
    unfold spatialWidth
    omega
  simp [room, spatialColumn, List.nodup_cons, distinct]

inductive Method where
  | ivf

/-- The tag of the only method. -/
def method : Codec Method :=
  (unit.behind [1]).along ⟨fun _ => .ivf, fun _ => (), fun _ => rfl, fun m => by cases m; rfl⟩

/-- `vector_index_spec/stored.rs`. -/
structure Declaration where
  method : Method
  dimensions : Nat
  recallBits : Nat

def Declaration.fields : Iso (Method × Nat × Nat) Declaration where
  make p := ⟨p.1, p.2.1, p.2.2⟩
  split r := (r.method, r.dimensions, r.recallBits)
  split_make _ := rfl
  make_split _ := rfl

def declaration : Codec Declaration :=
  ((method.pair ((word 4).pair (word 8))).behind [1]).along Declaration.fields

/-- The catalog accepts positive dimensions and positive binary64 recall up to and including one. -/
def checkedDeclaration (bytes : List Byte) : Option Declaration :=
  (declaration.decode bytes).bind fun d =>
    if 0 < d.dimensions ∧ 0 < d.recallBits ∧ d.recallBits ≤ 0x3ff0000000000000 then some d else none

theorem checkedDeclaration_iff (bytes : List Byte) (d : Declaration) :
    checkedDeclaration bytes = some d ↔ declaration.ok d ∧ declaration.write d = bytes ∧
      0 < d.dimensions ∧ 0 < d.recallBits ∧ d.recallBits ≤ 0x3ff0000000000000 := by
  unfold checkedDeclaration
  constructor
  · intro h
    obtain ⟨read, found, accepted⟩ := Option.bind_eq_some_iff.mp h
    split at accepted
    · rename_i valid
      cases Option.some.inj accepted
      exact ⟨((declaration.decode_iff _ _).mp found).1, ((declaration.decode_iff _ _).mp found).2, valid⟩
    · cases accepted
  · rintro ⟨fits, written, valid⟩
    rw [(declaration.decode_iff bytes d).mpr ⟨fits, written⟩]
    exact ite_eq_left valid

/-- `collection/staged_payload/stored.rs`. -/
structure Custody where
  epoch : Nat
  lineage : List Byte
  keyring : List Byte
  object : Nat
  units : List (List Byte)

def Custody.fields : Iso (Nat × List Byte × List Byte × Nat × List (List Byte)) Custody where
  make p := ⟨p.1, p.2.1, p.2.2.1, p.2.2.2.1, p.2.2.2.2⟩
  split r := (r.epoch, r.lineage, r.keyring, r.object, r.units)
  split_make _ := rfl
  make_split _ := rfl

def custody : Codec Custody :=
  (((word 8).pair ((fixed 16).pair ((fixed 16).pair ((word 2).pair (fixed 32).many)))).behind [3]).along Custody.fields

/-- One pack in `seal_archive/stored.rs`. -/
structure Pack where
  first : Nat
  last : Nat
  segment : Nat
  birth : Bool
  bytes : Nat

def Pack.fields : Iso (Nat × Nat × Nat × Bool × Nat) Pack where
  make p := ⟨p.1, p.2.1, p.2.2.1, p.2.2.2.1, p.2.2.2.2⟩
  split r := (r.first, r.last, r.segment, r.birth, r.bytes)
  split_make _ := rfl
  make_split _ := rfl

def pack : Codec Pack := ((word 8).pair ((word 8).pair ((word 16).pair (flag.pair (word 8))))).along Pack.fields

/-- `seal_archive/stored.rs`. -/
structure Index where
  retiredThrough : Nat
  packs : List Pack

def Index.fields : Iso (Nat × List Pack) Index where
  make p := ⟨p.1, p.2⟩
  split r := (r.retiredThrough, r.packs)
  split_make _ := rfl
  make_split _ := rfl

/-- `RTDB-SEAL-INDEX` and its version. -/
def indexMagic : List Byte := [82, 84, 68, 66, 45, 83, 69, 65, 76, 45, 73, 78, 68, 69, 88, 3]

def index : Codec Index := (((word 8).pair pack.many).behind indexMagic).along Index.fields

/-- `lineage/fork_retention/stored.rs`, behind its format. -/
structure Page where
  parent : List Byte
  ordinal : Nat
  previous : List Byte
  floor : Nat
  children : List (List Byte)

def Page.fields : Iso (List Byte × Nat × List Byte × Nat × List (List Byte)) Page where
  make p := ⟨p.1, p.2.1, p.2.2.1, p.2.2.2.1, p.2.2.2.2⟩
  split r := (r.parent, r.ordinal, r.previous, r.floor, r.children)
  split_make _ := rfl
  make_split _ := rfl

def page : Codec Page :=
  (((fixed 16).pair ((word 8).pair ((fixed 32).pair ((word 8).pair (fixed 16).many)))).behind [3]).along Page.fields

/-- `lineage/stored.rs`, behind its format. -/
structure BirthRoot where
  position : Nat
  root : List Byte

def BirthRoot.fields : Iso (Nat × List Byte) BirthRoot where
  make p := ⟨p.1, p.2⟩
  split r := (r.position, r.root)
  split_make _ := rfl
  make_split _ := rfl

def birthRoot : Codec BirthRoot := (((word 8).pair (fixed 32)).behind [2]).along BirthRoot.fields

/-- `lineage_secrets/stored.rs`, behind its format. The tag of a member is 0 and that of a root is 1. -/
structure FamilyBirth where
  root : Bool
  founder : List Byte

def FamilyBirth.fields : Iso (Bool × List Byte) FamilyBirth where
  make p := ⟨p.1, p.2⟩
  split r := (r.root, r.founder)
  split_make _ := rfl
  make_split _ := rfl

def familyBirth : Codec FamilyBirth := ((flag.pair (fixed 16)).behind [3]).along FamilyBirth.fields

/-- `submit/wakeup_lane/layout/stored.rs`. -/
structure Witness where
  incarnation : Nat
  observed : Nat
  principal : List Byte
  id : List Byte
  generation : Nat
  count : Nat

def Witness.fields : Iso (Nat × Nat × List Byte × List Byte × Nat × Nat) Witness where
  make p := ⟨p.1, p.2.1, p.2.2.1, p.2.2.2.1, p.2.2.2.2.1, p.2.2.2.2.2⟩
  split r := (r.incarnation, r.observed, r.principal, r.id, r.generation, r.count)
  split_make _ := rfl
  make_split _ := rfl

def witness : Codec Witness :=
  ((word 8).pair ((word 8).pair ((fixed 32).pair ((fixed 16).pair ((word 8).pair (word 4)))))).along Witness.fields

/-- `reservation/stored.rs`. The footprint follows it. -/
structure ConflictHeader where
  database : List Byte
  principal : List Byte
  scope : List Byte
  incarnation : Nat
  position : Nat
  attempt : List Byte
  guard : Nat

def ConflictHeader.fields :
    Iso (List Byte × List Byte × List Byte × Nat × Nat × List Byte × Nat) ConflictHeader where
  make p := ⟨p.1, p.2.1, p.2.2.1, p.2.2.2.1, p.2.2.2.2.1, p.2.2.2.2.2.1, p.2.2.2.2.2.2⟩
  split r := (r.database, r.principal, r.scope, r.incarnation, r.position, r.attempt, r.guard)
  split_make _ := rfl
  make_split _ := rfl

def conflictHeader : Codec ConflictHeader :=
  ((fixed 16).pair ((fixed 32).pair ((fixed 32).pair ((word 8).pair ((word 8).pair ((fixed 32).pair (word 4))))))).along
    ConflictHeader.fields

/-- `place_census/stored.rs`. The last place follows it. -/
structure CursorHeader where
  cut : List Byte
  systemTime : Nat
  context : List Byte

def CursorHeader.fields : Iso (List Byte × Nat × List Byte) CursorHeader where
  make p := ⟨p.1, p.2.1, p.2.2⟩
  split r := (r.cut, r.systemTime, r.context)
  split_make _ := rfl
  make_split _ := rfl

def cursorHeader : Codec CursorHeader := ((fixed 24).pair ((word 8).pair (fixed 32))).along CursorHeader.fields

/-- `key_id/generation.rs`. -/
structure GenerationUnit where
  protection : List Byte
  generation : Nat

def GenerationUnit.fields : Iso (List Byte × Nat) GenerationUnit where
  make p := ⟨p.1, p.2⟩
  split r := (r.protection, r.generation)
  split_make _ := rfl
  make_split _ := rfl

def generationUnit : Codec GenerationUnit :=
  ((fixed 32).pair (word 8)).along GenerationUnit.fields

/-- `generation_floor/stored.rs`. The generations follow it. -/
structure LeaseHeader where
  database : List Byte
  position : Nat
  before : Nat

def LeaseHeader.fields : Iso (List Byte × Nat × Nat) LeaseHeader where
  make p := ⟨p.1, p.2.1, p.2.2⟩
  split r := (r.database, r.position, r.before)
  split_make _ := rfl
  make_split _ := rfl

def leaseHeader : Codec LeaseHeader :=
  ((fixed 16).pair ((word 8).pair (word 8))).along LeaseHeader.fields

/-- A change in `bound/timeline/stored.rs`. -/
structure TimelinePoint where
  instant : Nat
  change : Nat

def TimelinePoint.fields : Iso (Nat × Nat) TimelinePoint where
  make p := ⟨p.1, p.2⟩
  split r := (r.instant, r.change)
  split_make _ := rfl
  make_split _ := rfl

def timelinePoint : Codec TimelinePoint :=
  ((word 8).pair (word 16)).along TimelinePoint.fields

/-- A child in `bound/timeline/stored.rs`. -/
structure TimelineChild where
  depth : List Byte
  first : Nat
  points : Nat
  net : Nat
  high : Nat

def TimelineChild.fields : Iso (List Byte × Nat × Nat × Nat × Nat) TimelineChild where
  make p := ⟨p.1, p.2.1, p.2.2.1, p.2.2.2.1, p.2.2.2.2⟩
  split r := (r.depth, r.first, r.points, r.net, r.high)
  split_make _ := rfl
  make_split _ := rfl

def timelineChild : Codec TimelineChild :=
  ((fixed 1).pair ((word 8).pair ((word 8).pair ((word 16).pair (word 16))))).along TimelineChild.fields

/-- `erase/binding/stored.rs`. -/
structure UnitImage where
  cell : Nat
  form : List Byte
  mintMs : List Byte
  random : List Byte

def UnitImage.fields : Iso (Nat × List Byte × List Byte × List Byte) UnitImage where
  make p := ⟨p.1, p.2.1, p.2.2.1, p.2.2.2⟩
  split r := (r.cell, r.form, r.mintMs, r.random)
  split_make _ := rfl
  make_split _ := rfl

def unitImage : Codec UnitImage :=
  ((word 8).pair ((fixed 8).pair ((fixed 6).pair (fixed 10)))).along UnitImage.fields

/-- `submit/stored.rs`. -/
structure StageExpiry where
  stamp : List Byte
  attempt : List Byte

def StageExpiry.fields : Iso (List Byte × List Byte) StageExpiry where
  make p := ⟨p.1, p.2⟩
  split r := (r.stamp, r.attempt)
  split_make _ := rfl
  make_split _ := rfl

def stageExpiry : Codec StageExpiry :=
  (((fixed 32).pair (fixed 30)).behind [1]).along StageExpiry.fields

/-- The first header in `family_head/stored.rs`. -/
structure FirstHeader where
  operation : List Byte
  stateRoot : List Byte

def FirstHeader.fields : Iso (List Byte × List Byte) FirstHeader where
  make p := ⟨p.1, p.2⟩
  split r := (r.operation, r.stateRoot)
  split_make _ := rfl
  make_split _ := rfl

def firstHeader : Codec FirstHeader :=
  ((fixed 32).pair (fixed 32)).along FirstHeader.fields

/-- A later header in `family_head/stored.rs`. -/
structure LaterHeader where
  predecessor : List Byte
  operation : List Byte
  stateRoot : List Byte

def LaterHeader.fields : Iso (List Byte × List Byte × List Byte) LaterHeader where
  make p := ⟨p.1, p.2.1, p.2.2⟩
  split r := (r.predecessor, r.operation, r.stateRoot)
  split_make _ := rfl
  make_split _ := rfl

def laterHeader : Codec LaterHeader :=
  ((fixed 32).pair ((fixed 32).pair (fixed 32))).along LaterHeader.fields

/-- `read_token/stored.rs` of the index. -/
structure AnswerHandle where
  position : Nat
  digest : List Byte

def AnswerHandle.fields : Iso (Nat × List Byte) AnswerHandle where
  make p := ⟨p.1, p.2⟩
  split r := (r.position, r.digest)
  split_make _ := rfl
  make_split _ := rfl

def answerHandle : Codec AnswerHandle := ((word 8).pair (fixed 32)).along AnswerHandle.fields

/-- A sealed conflict binds its header and the footprint behind it, although nothing says where the header ends. -/
theorem sealed_conflict_binds {a b : ConflictHeader} {footprint other : List Byte} (ha : conflictHeader.ok a)
    (hb : conflictHeader.ok b) (h : conflictHeader.write a ++ footprint = conflictHeader.write b ++ other) :
    a = b ∧ footprint = other :=
  conflictHeader.code.sep a b footprint other ha hb h

/-- A record behind a version is refused under every other version. -/
theorem other_version_is_refused (c : Codec α) {known found : Byte} (other : found ≠ known) (rest : List Byte) :
    (c.behind [known]).decode (found :: rest) = none := by
  cases answer : (c.behind [known]).decode (found :: rest) with
  | none => rfl
  | some a =>
    have written := (((c.behind [known]).decode_iff (found :: rest) a).mp answer).2
    exact absurd (List.cons.inj (show known :: c.write a = found :: rest from written)).1.symm other

/-- Control: without their number, the items of two lists run into each other. -/
theorem uncounted_items_collide :
    ∃ a b : List (List Byte) × List (List Byte), a ≠ b ∧
      (fixed 1).items a.1 ++ (fixed 1).items a.2 = (fixed 1).items b.1 ++ (fixed 1).items b.2 :=
  ⟨([[1]], []), ([], [[1]]), by decide, rfl⟩

end RTDB.Recovery.StoredRecords
