import Std

namespace RTDB.Repr.Catalog.Pages

abbrev Bytes := List UInt8

/-!
The first field of fold-persisted/src/catalog/pages/codec.rs LeafPage is
live : Vec<Vec<u8>>. Model its singleton case under fixed little-endian
u64 vector lengths. The following life vector belongs to the same leaf.
The projections below expose the parent digest and lifetime name checks.
Protobuf validity, held-unit evidence and the remaining lifetime fields
still belong to the native reader.
-/
namespace SingletonLive

private def little : Nat → Nat → Bytes
  | 0, _ => []
  | k + 1, n => UInt8.ofNat n :: little k (n / 256)

private def number : Bytes → Nat
  | [] => 0
  | b :: bs => b.toNat + 256 * number bs

private theorem inverse (k n : Nat) (fits : n < 256 ^ k) :
    number (little k n) = n := by
  induction k generalizing n with
  | zero => simp [little, number] at * <;> omega
  | succ k ih =>
    rw [Nat.pow_succ] at fits
    have smaller : n / 256 < 256 ^ k := by omega
    rw [little, number, ih _ smaller]
    change n % 256 + 256 * (n / 256) = n
    exact Nat.mod_add_div n 256

def header (n : Nat) : Bytes := little 8 1 ++ little 8 n

def encode (body : Bytes) : Bytes := header body.length ++ body

/-- On an isolated field the extent is known. Compare both count words
with that extent before passing any bytes to the inner decoder.
Only lengths below 2^64 have a native interpretation. -/
def decode (field : Bytes) : Option Bytes :=
  let body := field.drop 16
  if field.take 16 = header body.length then some body else none

theorem roundtrip (body : Bytes) : decode (encode body) = some body := by
  have size : (header body.length).length = 16 := rfl
  unfold decode encode
  simp only [List.take_left' size, List.drop_left' size]
  exact if_pos rfl

theorem malformed (h body : Bytes) (size : h.length = 16)
    (wrong : h ≠ header body.length) : decode (h ++ body) = none := by
  simp only [decode, List.take_left' size, List.drop_left' size, if_neg wrong]

/-- At the start of a whole leaf use the second word to find the life
offset. No supplied length, reference answer or cut selects the split. -/
def splitLive (leaf : Bytes) : Option (Bytes × Bytes) :=
  let n := number ((leaf.drop 8).take 8)
  let rest := leaf.drop 16
  if leaf.take 16 = header n ∧ n ≤ rest.length then
    some (rest.take n, rest.drop n)
  else none

theorem split_encode (body life : Bytes) (fits : body.length < 256 ^ 8) :
    splitLive (encode body ++ life) = some (body, life) := by
  have size : (header body.length).length = 16 := rfl
  have word : ((header body.length ++ (body ++ life)).drop 8).take 8 =
      little 8 body.length := by
    unfold header
    rw [List.append_assoc, List.drop_left' (show (little 8 1).length = 8 from rfl),
      List.take_left' (show (little 8 body.length).length = 8 from rfl)]
  unfold splitLive encode
  rw [List.append_assoc]
  simp only [word, inverse 8 _ fits, List.drop_left' size, List.take_left' size,
    List.length_append]
  have ok : header body.length = header body.length ∧
      body.length ≤ body.length + life.length := ⟨rfl, Nat.le_add_right _ _⟩
  rw [if_pos ok, List.take_left, List.drop_left]

theorem truncated (n : Nat) (rest : Bytes) (short : rest.length < n)
    (fits : n < 256 ^ 8) : splitLive (header n ++ rest) = none := by
  have word : ((header n ++ rest).drop 8).take 8 = little 8 n := by
    unfold header
    rw [List.append_assoc, List.drop_left' (show (little 8 1).length = 8 from rfl),
      List.take_left' (show (little 8 n).length = 8 from rfl)]
  simp only [splitLive, word, inverse 8 n fits,
    List.drop_left' (show (header n).length = 16 from rfl)]
  exact if_neg (fun h => (Nat.not_le.mpr short) h.2)

end SingletonLive

structure Codec (Value : Type) where
  encode : Value → Bytes
  decode : Bytes → Option Value
  decode_encode : ∀ value, decode (encode value) = some value

theorem Codec.encode_binds (codec : Codec Value) {left right : Value}
    (same : codec.encode left = codec.encode right) : left = right := by
  have decoded := congrArg codec.decode same
  simpa only [codec.decode_encode, Option.some.injEq] using decoded

structure Entry (Key Name Value : Type) where
  key : Key
  name : Name
  value : Value
  deriving DecidableEq

def Entry.map (entry : Entry Key Name Value) (f : Value → Other) : Entry Key Name Other :=
  ⟨entry.key, entry.name, f entry.value⟩

abbrev Table (Part Name Leaf : Type) := List (Entry Part Name Leaf)

structure Catalog (Meta Tab Scalars Part Name Leaf : Type) where
  metadata : Meta
  tables : List (Entry (Tab × Scalars) Name (Table Part Name Leaf))

abbrev Top (Meta Tab Scalars Name Digest : Type) := Meta × List (Entry (Tab × Scalars) Name Digest)
abbrev Stored (Name : Type) := Name × Bytes
abbrev TablePages (Name : Type) := Stored Name × List (Stored Name)

structure CheckpointPages (Name : Type) where
  top : Bytes
  tables : List (TablePages Name)

variable {Meta Tab Scalars Part Name Leaf Digest : Type}

structure Codecs (Meta Tab Scalars Part Name Leaf Digest : Type) where
  top : Codec (Top Meta Tab Scalars Name Digest)
  table : Codec (Table Part Name Digest)
  leaf : Codec Leaf

def Table.refs (hash : Bytes → Digest) (codec : Codec Leaf) (table : Table Part Name Leaf) :
    Table Part Name Digest :=
  table.map (fun entry => entry.map (hash ∘ codec.encode))

def topOf (hash : Bytes → Digest) (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest)
    (catalog : Catalog Meta Tab Scalars Part Name Leaf) : Top Meta Tab Scalars Name Digest :=
  (catalog.metadata, catalog.tables.map (fun slot => slot.map (hash ∘ codecs.table.encode ∘ Table.refs hash codecs.leaf)))

def checkpointPages (hash : Bytes → Digest) (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest)
    (catalog : Catalog Meta Tab Scalars Part Name Leaf) : CheckpointPages Name :=
  ⟨codecs.top.encode (topOf hash codecs catalog), catalog.tables.map fun table =>
    ((table.name, codecs.table.encode (Table.refs hash codecs.leaf table.value)),
      table.value.map fun leaf => (leaf.name, codecs.leaf.encode leaf.value))⟩

def rootDigest (hash : Bytes → Digest) (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest)
    (catalog : Catalog Meta Tab Scalars Part Name Leaf) : Digest :=
  hash (checkpointPages hash codecs catalog).top

def read [DecidableEq Name] [DecidableEq Digest] (hash : Bytes → Digest) (codec : Codec Value)
    (reference : Entry Key Name Digest) (stored : Stored Name) : Option Value :=
  if stored.1 = reference.name ∧ hash stored.2 = reference.value then codec.decode stored.2 else none

theorem page_refuses_wrong_digest [DecidableEq Name] [DecidableEq Digest]
    (hash : Bytes → Digest) (codec : Codec Value) (reference : Entry Key Name Digest)
    (stored : Stored Name) (wrong : hash stored.2 ≠ reference.value) :
    read hash codec reference stored = none := by
  simp [read, wrong]

theorem page_refuses_wrong_name [DecidableEq Name] [DecidableEq Digest]
    (hash : Bytes → Digest) (codec : Codec Value) (reference : Entry Key Name Digest)
    (stored : Stored Name) (wrong : stored.1 ≠ reference.name) :
    read hash codec reference stored = none := by
  simp [read, wrong]

namespace SingletonLive

/- PageRef and WireLife share the same 40-byte ObjectName prefix.
The parent supplies the partition key outside the reference.
The sequence and vector lengths are bounded by the native u64 fields. -/
def nameBytes (name : Bytes × Nat) : Bytes := name.1 ++ little 8 name.2

def splitName (bytes : Bytes) : (Bytes × Nat) × Bytes :=
  let rest := bytes.drop 32
  ((bytes.take 32, number (rest.take 8)), rest.drop 8)

theorem split_name (name : Bytes × Nat) (tail : Bytes)
    (space : name.1.length = 32) (fits : name.2 < 256 ^ 8) :
    splitName (nameBytes name ++ tail) = (name, tail) := by
  have word : (little 8 name.2).length = 8 := rfl
  simp only [splitName, nameBytes, List.append_assoc, List.take_left' space,
    List.drop_left' space, List.take_left' word, List.drop_left' word, inverse 8 _ fits]

/-- Decode one isolated embedded PageRef, preserving its parent's key. -/
def reference (key : Key) (bytes : Bytes) : Option (Entry Key (Bytes × Nat) Bytes) :=
  let (name, digest) := splitName bytes
  if digest.length = 32 then some ⟨key, name, digest⟩ else none

/-- The same read as openLeaf, with the reference obtained from its bytes.
No digest or name is taken from the fetched child to decode its parent. -/
theorem read_reference (hash : Bytes → Bytes) (codec : Codec Value) (key : Key)
    (name : Bytes × Nat) (digest : Bytes) (stored : Stored (Bytes × Nat))
    (space : name.1.length = 32) (fits : name.2 < 256 ^ 8) (full : digest.length = 32) :
    (reference key (nameBytes name ++ digest)).bind (fun ref => read hash codec ref stored) =
      if stored.1 = name ∧ hash stored.2 = digest then codec.decode stored.2 else none := by
  unfold reference
  rw [split_name name digest space fits]
  change (if digest.length = 32 then some (Entry.mk key name digest) else none).bind
    (fun ref => read hash codec ref stored) = _
  rw [if_pos full] <;> rfl

theorem short_reference (key : Key) (name : Bytes × Nat) (digest : Bytes)
    (space : name.1.length = 32) (fits : name.2 < 256 ^ 8) (short : digest.length < 32) :
    reference key (nameBytes name ++ digest) = none := by
  simp only [reference, split_name name digest space fits, if_neg (Nat.ne_of_lt short)]

/-- Project the lifetime membership comparison from a singleton LeafPage.
The caller still decodes the canonical protobuf, validates its trie key,
data reference and held units, and deserializes the rest of WireLife.
The dependency walk additionally needs metadata and every object digest. -/
def admission (project : Bytes → Option (Bytes × Nat)) (leaf : Bytes) : Option Bool := do
  let (body, life) ← splitLive leaf
  let data ← project body
  if life.take 8 = little 8 1 ∧ 48 ≤ life.length then
    return decide (data = (splitName (life.drop 8)).1)
  else none

def singletonLife (name : Bytes × Nat) (fields : Bytes) : Bytes :=
  little 8 1 ++ (nameBytes name ++ fields)

/-- The name is obtained from the life vector even when it disagrees
with the descriptor. Admission, removal, first, producer and source catalog
follow this name and cannot change the comparison. -/
theorem admission_written (project : Bytes → Option (Bytes × Nat)) (body : Bytes)
    (name : Bytes × Nat) (fields : Bytes) (extent : body.length < 256 ^ 8)
    (space : name.1.length = 32) (fits : name.2 < 256 ^ 8) :
    admission project (encode body ++ singletonLife name fields) =
      (project body).map (fun data => decide (data = name)) := by
  have count : (little 8 1).length = 8 := rfl
  have width : (nameBytes name).length = 40 := by
    rw [nameBytes, List.length_append, space] <;> rfl
  have enough : 48 ≤ (little 8 1 ++ (nameBytes name ++ fields)).length := by
    rw [List.length_append, List.length_append, count, width]
    omega
  have valid : (singletonLife name fields).take 8 = little 8 1 ∧
      48 ≤ (singletonLife name fields).length := ⟨List.take_left' count, enough⟩
  have parsed : splitName ((singletonLife name fields).drop 8) = (name, fields) := by
    rw [singletonLife, List.drop_left' count, split_name name fields space fits]
  unfold admission
  rw [split_encode body _ extent]
  change ((project body).bind fun data =>
    if (singletonLife name fields).take 8 = little 8 1 ∧ 48 ≤ (singletonLife name fields).length
    then some (decide (data = (splitName ((singletonLife name fields).drop 8)).1))
    else none) = _
  simp only [if_pos valid, parsed] <;> cases project body <;> rfl

/-- Keeping the descriptor and every other field fixed, the page with a
different lifetime key fails the membership check that the original passes. -/
theorem admission_pair (project : Bytes → Option (Bytes × Nat)) (body fields : Bytes)
    (data other : Bytes × Nat) (extent : body.length < 256 ^ 8)
    (space : data.1.length = 32) (fits : data.2 < 256 ^ 8)
    (space' : other.1.length = 32) (fits' : other.2 < 256 ^ 8)
    (decoded : project body = some data) (different : data ≠ other) :
    admission project (encode body ++ singletonLife data fields) = some true ∧
    admission project (encode body ++ singletonLife other fields) = some false := by
  rw [admission_written project body data fields extent space fits,
    admission_written project body other fields extent space' fits', decoded]
  simp [different]

end SingletonLive

private def openChildren (openPage : Ref → StoredPage → Option Content) :
    List Ref → List StoredPage → Option (List Content)
  | [], [] => some []
  | reference :: refs, page :: pages => do
    let child ← openPage reference page
    let rest ← openChildren openPage refs pages
    pure (child :: rest)
  | _, _ => none

private theorem openChildren_roundtrip (openPage : Ref → StoredPage → Option Content)
    (reference : Content → Ref) (store : Content → StoredPage) (contents : List Content)
    (roundtrip : ∀ entry ∈ contents, openPage (reference entry) (store entry) = some entry) :
    openChildren openPage (contents.map reference) (contents.map store) = some contents := by
  induction contents with
  | nil => rfl
  | cons entry rest ih =>
    simp [openChildren, roundtrip entry (by simp), ih (fun child held => roundtrip child (by simp [held]))]

private def openLeaf [DecidableEq Name] [DecidableEq Digest] (hash : Bytes → Digest)
    (codec : Codec Leaf) (reference : Entry Part Name Digest) (stored : Stored Name) :
    Option (Entry Part Name Leaf) :=
  (read hash codec reference stored).map (fun leaf => ⟨reference.key, reference.name, leaf⟩)

private def openTable [DecidableEq Name] [DecidableEq Digest] (hash : Bytes → Digest)
    (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest) (reference : Entry (Tab × Scalars) Name Digest)
    (stored : TablePages Name) : Option (Entry (Tab × Scalars) Name (Table Part Name Leaf)) :=
  (read hash codecs.table reference stored.1).bind fun page =>
    (openChildren (openLeaf hash codecs.leaf) page stored.2).map fun leaves =>
      ⟨reference.key, reference.name, leaves⟩

def restore [DecidableEq Name] [DecidableEq Digest] (hash : Bytes → Digest)
    (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest) (root : Digest) (pages : CheckpointPages Name) :
    Option (Catalog Meta Tab Scalars Part Name Leaf) :=
  if hash pages.top ≠ root then none else
    (codecs.top.decode pages.top).bind fun (metadata, refs) =>
      (openChildren (openTable hash codecs) refs pages.tables).map fun tables => ⟨metadata, tables⟩

theorem pages_roundtrip [DecidableEq Name] [DecidableEq Digest] (hash : Bytes → Digest)
    (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest) (catalog : Catalog Meta Tab Scalars Part Name Leaf) :
    restore hash codecs (rootDigest hash codecs catalog) (checkpointPages hash codecs catalog) = some catalog := by
  rcases catalog with ⟨metadata, tables⟩
  simp only [restore, rootDigest, checkpointPages, topOf, ne_eq, not_true_eq_false, ite_false,
    codecs.top.decode_encode, Option.bind_some]
  rw [openChildren_roundtrip]
  · rfl
  · intro table _
    rcases table with ⟨key, name, leaves⟩
    simp [openTable, read, Entry.map, Function.comp_apply, codecs.table.decode_encode, Table.refs]
    rw [openChildren_roundtrip]
    intro leaf _
    rcases leaf with ⟨partition, name, contents⟩
    simp [openLeaf, read, codecs.leaf.decode_encode]

private theorem entries_bind (f : Value → Encoded) (left right : List (Entry Key Name Value))
    (equal : left.map (fun entry => entry.map f) = right.map (fun entry => entry.map f))
    (binds : ∀ entry ∈ left, ∀ other ∈ right, f entry.value = f other.value → entry.value = other.value) :
    left = right := by
  induction left generalizing right with
  | nil => simpa using equal.symm
  | cons entry rest ih =>
    cases right with
    | nil => simp at equal
    | cons other rest' =>
      obtain ⟨front, back⟩ := List.cons.inj (show _ :: _ = _ :: _ from equal)
      have value := binds entry (by simp) other (by simp) (congrArg Entry.value front)
      have head : entry = other := by
        cases entry
        cases other
        simp only [Entry.map, Entry.mk.injEq] at front ⊢
        exact ⟨front.1, front.2.1, value⟩
      have tails := ih rest' back (fun a ha b hb => binds a (by simp [ha]) b (by simp [hb]))
      simp [head, tails]

def DigestInjective (hash : Bytes → Digest) (checkpoint : CheckpointPages Name) (other : CheckpointPages Name) : Prop :=
  let encoded (image : CheckpointPages Name) := image.top :: image.tables.flatMap (fun table => table.1.2 :: table.2.map Prod.snd)
  ∀ a ∈ encoded checkpoint, ∀ b ∈ encoded other, hash a = hash b → a = b

theorem root_digest_binds (hash : Bytes → Digest) (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest)
    (left right : Catalog Meta Tab Scalars Part Name Leaf)
    (crypto : DigestInjective hash (checkpointPages hash codecs left) (checkpointPages hash codecs right))
    (equal : rootDigest hash codecs left = rootDigest hash codecs right) : left = right := by
  have top := codecs.top.encode_binds (crypto _ (by simp [checkpointPages]) _ (by simp [checkpointPages]) equal)
  have tables : left.tables = right.tables := by
    apply entries_bind (hash ∘ codecs.table.encode ∘ Table.refs hash codecs.leaf) left.tables right.tables
      (congrArg Prod.snd top)
    intro table held table' held' digest
    let bytes (catalog : Catalog Meta Tab Scalars Part Name Leaf) :=
      (checkpointPages hash codecs catalog).tables.flatMap (fun entry => entry.1.2 :: entry.2.map Prod.snd)
    have stored (catalog : Catalog Meta Tab Scalars Part Name Leaf) (entry) (member : entry ∈ catalog.tables) :
        (codecs.table.encode (Table.refs hash codecs.leaf entry.value)) ∈ bytes catalog := by
      simp only [bytes, checkpointPages, List.flatMap_map]
      exact List.mem_flatMap.mpr ⟨entry, member, by simp⟩
    have refs : Table.refs hash codecs.leaf table.value = Table.refs hash codecs.leaf table'.value :=
      codecs.table.encode_binds (crypto _ (List.mem_cons_of_mem _ (stored left table held))
        _ (List.mem_cons_of_mem _ (stored right table' held')) digest)
    apply entries_bind (hash ∘ codecs.leaf.encode) table.value table'.value refs
    intro leaf present leaf' present' leafDigest
    have storedLeaf (catalog : Catalog Meta Tab Scalars Part Name Leaf) (entry leaf)
        (member : entry ∈ catalog.tables) (present : leaf ∈ entry.value) : codecs.leaf.encode leaf.value ∈ bytes catalog := by
      simp only [bytes, checkpointPages, List.flatMap_map]
      exact List.mem_flatMap.mpr ⟨entry, member, List.mem_cons_of_mem _ (List.mem_map.mpr
        ⟨(leaf.name, codecs.leaf.encode leaf.value), List.mem_map.mpr ⟨leaf, present, rfl⟩, rfl⟩)⟩
    exact codecs.leaf.encode_binds (crypto _ (List.mem_cons_of_mem _ (storedLeaf left table leaf held present))
      _ (List.mem_cons_of_mem _ (storedLeaf right table' leaf' held' present')) leafDigest)
  have metadata : left.metadata = right.metadata := congrArg Prod.fst top
  cases left
  cases right
  simp_all

#print axioms Codec.encode_binds
#print axioms page_refuses_wrong_digest
#print axioms page_refuses_wrong_name
#print axioms pages_roundtrip
#print axioms root_digest_binds

inductive SketchReference (Name Digest : Type) where
  | bound (reference : Option (Name × Digest))
  | pending (name : Name)

def reconcileSketch [DecidableEq Name] (folded : SketchReference Name Digest)
    (announced : Option (Name × Digest)) : Option (Option (Name × Digest)) :=
  match folded, announced with
  | .bound reference, _ => some reference
  | .pending computed, some page => if computed = page.1 then some (some page) else none
  | .pending _, none => none

def acceptsSketchRoot [DecidableEq Name] (foldedMeta announcedMeta : Meta)
    (folded : Tab → SketchReference Name Digest) (announced : Tab → Option (Name × Digest)) : Prop :=
  foldedMeta = announcedMeta ∧ ∀ table, reconcileSketch (folded table) (announced table) = some (announced table)

theorem a_pending_sketch_adopts_the_locally_named_reference [DecidableEq Name]
    (page : Name × Digest) :
    reconcileSketch (.pending page.1) (some page) = some (some page) := by
  simp [reconcileSketch]

theorem substituting_a_different_sketch_name_refuses [DecidableEq Name] (computed : Name)
    (page : Name × Digest) (wrong : computed ≠ page.1) :
    reconcileSketch (.pending computed) (some page) = none := by
  simp [reconcileSketch, wrong]

theorem accepted_sketch_root_preserves_folded_fields [DecidableEq Name]
    (foldedMeta announcedMeta : Meta) (folded : Tab → SketchReference Name Digest)
    (announced : Tab → Option (Name × Digest))
    (accepted : acceptsSketchRoot foldedMeta announcedMeta folded announced) :
    foldedMeta = announcedMeta ∧
      ∀ table reference, folded table = .bound reference → announced table = reference := by
  refine ⟨accepted.1, ?_⟩
  intro table reference bound
  have same : some reference = some (announced table) := by
    simpa only [bound, reconcileSketch] using accepted.2 table
  exact (Option.some.inj same).symm

def reconcileUnsealedSketch {Content : Type} [DecidableEq Name] [DecidableEq Content]
    (computed : Name) (expected : Option Content) (page : Name × Digest) (opened : Option Content) :
    Option (Option (Name × Digest)) :=
  let reconcile := reconcileSketch (.pending computed) (some page)
  match expected, opened with
  | some held, some stored => if held = stored then reconcile else none
  | _, _ => reconcile

theorem a_matching_sketch_name_and_plaintext_adopt_the_sealed_reference
    {Content : Type} [DecidableEq Name] [DecidableEq Content] (page : Name × Digest) (bytes : Content) :
    reconcileUnsealedSketch page.1 (some bytes) page (some bytes) = some (some page) := by
  simp [reconcileUnsealedSketch, reconcileSketch]

theorem substituting_sketch_plaintext_refuses_at_the_same_name
    {Content : Type} [DecidableEq Name] [DecidableEq Content] (page : Name × Digest) (held stored : Content)
    (different : held ≠ stored) :
    reconcileUnsealedSketch page.1 (some held) page (some stored) = none := by
  simp [reconcileUnsealedSketch, different]

theorem an_unreadable_sketch_page_keeps_its_announced_sealed_reference
    {Content : Type} [DecidableEq Name] [DecidableEq Content] (page : Name × Digest) (held : Option Content) :
    reconcileUnsealedSketch page.1 held page none = some (some page) := by
  cases held <;> simp [reconcileUnsealedSketch, reconcileSketch]

#print axioms a_pending_sketch_adopts_the_locally_named_reference
#print axioms substituting_a_different_sketch_name_refuses
#print axioms accepted_sketch_root_preserves_folded_fields
#print axioms a_matching_sketch_name_and_plaintext_adopt_the_sealed_reference
#print axioms substituting_sketch_plaintext_refuses_at_the_same_name
#print axioms an_unreadable_sketch_page_keeps_its_announced_sealed_reference

private theorem children_unique (f : Ref → Obj → Option Val) (refs : List Ref)
    {xs ys : List Obj} {a b : List Val}
    (left : openChildren f refs xs = some a) (right : openChildren f refs ys = some b)
    (unique : ∀ x ∈ xs, ∀ y ∈ ys, ∀ r u v, f r x = some u → f r y = some v → u = v) :
    a = b := by
  induction refs generalizing xs ys a b with
  | nil =>
    cases xs <;> cases ys <;> simp [openChildren] at left right
    exact left.trans right.symm
  | cons r rs ih =>
    cases xs with
    | nil => simp [openChildren] at left
    | cons x xs =>
      cases ys with
      | nil => simp [openChildren] at right
      | cons y ys =>
        change ((f r x).bind fun u => (openChildren f rs xs).bind fun us =>
          some (u :: us)) = some a at left
        change ((f r y).bind fun v => (openChildren f rs ys).bind fun vs =>
          some (v :: vs)) = some b at right
        simp only [Option.bind_eq_some_iff, Option.some.injEq] at left right
        obtain ⟨u, hu, us, hus, rfl⟩ := left
        obtain ⟨v, hv, vs, hvs, rfl⟩ := right
        rw [unique x (by simp) y (by simp) r u v hu hv,
          ih hus hvs (fun p hp q hq => unique p (by simp [hp]) q (by simp [hq]))]

section
variable [DecidableEq Name] [DecidableEq Digest]

private theorem read_unique (hash : Bytes → Digest) (codec : Codec Value)
    (ref : Entry Key Name Digest) {x y : Stored Name} {u v : Value}
    (left : read hash codec ref x = some u) (right : read hash codec ref y = some v)
    (binds : hash x.2 = hash y.2 → x.2 = y.2) : u = v := by
  unfold read at left right
  split at left <;> try contradiction
  next hx =>
    split at right <;> try contradiction
    next hy =>
      rw [binds (hx.2.trans hy.2.symm)] at left
      exact Option.some.inj (left.symm.trans right)

/-- Arbitrary successful media, including noncanonical decoder inputs.
Only bytes on the two traversals need digest binding. -/
theorem restore_bound (hash : Bytes → Digest)
    (codecs : Codecs Meta Tab Scalars Part Name Leaf Digest)
    (published : Catalog Meta Tab Scalars Part Name Leaf)
    (fetched : CheckpointPages Name) {opened : Catalog Meta Tab Scalars Part Name Leaf}
    (binding : DigestInjective hash (checkpointPages hash codecs published) fetched)
    (success : restore hash codecs (rootDigest hash codecs published) fetched = some opened) :
    opened = published := by
  have original := pages_roundtrip hash codecs published
  generalize rootDigest hash codecs published = root at original success
  generalize checkpointPages hash codecs published = written at binding original
  unfold restore at original success
  split at original
  · contradiction
  next hw =>
    split at success
    · contradiction
    next hf =>
      have same := binding written.top (by simp) fetched.top (by simp)
        ((Classical.byContradiction hw).trans (Classical.byContradiction hf).symm)
      rw [same] at original
      obtain ⟨top, h, ha⟩ := Option.bind_eq_some_iff.mp original
      obtain ⟨other, k, hb⟩ := Option.bind_eq_some_iff.mp success
      have eq := Option.some.inj (k.symm.trans h)
      subst other
      cases top with
      | mk coordinates refs =>
        obtain ⟨a, la, rfl⟩ := Option.map_eq_some_iff.mp ha
        obtain ⟨b, lb, rfl⟩ := Option.map_eq_some_iff.mp hb
        suffices a = b by rw [this]
        apply children_unique _ _ la lb
        intro x hx y hy ref u v hu hv
        obtain ⟨p, hp, up⟩ := Option.bind_eq_some_iff.mp hu
        obtain ⟨q, hq, vq⟩ := Option.bind_eq_some_iff.mp hv
        have tables := read_unique hash codecs.table ref hp hq
          (binding _ (List.mem_cons_of_mem _ (List.mem_flatMap.mpr ⟨x, hx, by simp⟩))
            _ (List.mem_cons_of_mem _ (List.mem_flatMap.mpr ⟨y, hy, by simp⟩)))
        subst q
        obtain ⟨us, lus, rfl⟩ := Option.map_eq_some_iff.mp up
        obtain ⟨vs, lvs, rfl⟩ := Option.map_eq_some_iff.mp vq
        suffices us = vs by rw [this]
        apply children_unique _ _ lus lvs
        intro i hi j hj leaf m n hm hn
        obtain ⟨s, hs, rfl⟩ := Option.map_eq_some_iff.mp hm
        obtain ⟨t, ht, rfl⟩ := Option.map_eq_some_iff.mp hn
        have leaves := read_unique hash codecs.leaf leaf hs ht
          (binding _ (List.mem_cons_of_mem _ (List.mem_flatMap.mpr
            ⟨x, hx, List.mem_cons_of_mem _ (List.mem_map.mpr ⟨i, hi, rfl⟩)⟩))
            _ (List.mem_cons_of_mem _ (List.mem_flatMap.mpr
            ⟨y, hy, List.mem_cons_of_mem _ (List.mem_map.mpr ⟨j, hj, rfl⟩)⟩)))
        rw [leaves]

end

#print axioms restore_bound

end RTDB.Repr.Catalog.Pages
