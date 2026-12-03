import Std

namespace RTDB.Repr.Catalog.Pages

abbrev Bytes := List UInt8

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

end RTDB.Repr.Catalog.Pages
