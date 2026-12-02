import Std

/-!
| Port source | Theorem mapping |
| --- | --- |
| `verification/lean/TrieWirePaths.lean` | `RTDB.TrieWirePaths.<name>` → `RTDB.Repr.Layout.WirePaths.<name>` for theorems shared with the port source. |
-/

namespace RTDB.Repr.Layout.WirePaths

inductive Bucket where
  | zero | one | two | three
  deriving DecidableEq, Repr

abbrev Path := List Bucket

def Bucket.code : Bucket → Nat
  | .zero => 0
  | .one => 1
  | .two => 2
  | .three => 3

def boundedEncodedPath (bytes : List Nat) : Prop :=
  ∃ path : Path, path.length ≤ 64 ∧ path.map Bucket.code = bytes

def nibble (byte lane : Nat) : Nat :=
  if lane = 0 then byte / 16 else byte % 16

def byteDepth (depth : Nat) : Prop := depth < 16

theorem nibbles_reconstruct_a_byte (byte : Nat) (bounded : byte < 256) :
    nibble byte 0 < 16 ∧ nibble byte 1 < 16 ∧ 16 * nibble byte 0 + nibble byte 1 = byte := by
  simp [nibble] <;> omega

theorem nibble_depth_matches_byte_depth (depth : Nat) :
    depth < 32 ↔ byteDepth (depth / 2) := by
  unfold byteDepth
  omega

private theorem all_bucket_codes (bytes : List Nat) (valid : ∀ digit ∈ bytes, digit < 4) :
    ∃ path : Path, path.map Bucket.code = bytes := by
  induction bytes with
  | nil => exact ⟨[], rfl⟩
  | cons first rest smaller =>
    have legal := valid first (by simp)
    have head : ∃ bucket, Bucket.code bucket = first := by
      match first with
      | 0 => exact ⟨.zero, rfl⟩
      | 1 => exact ⟨.one, rfl⟩
      | 2 => exact ⟨.two, rfl⟩
      | 3 => exact ⟨.three, rfl⟩
      | _ + 4 => omega
    obtain ⟨bucket, code⟩ := head
    obtain ⟨tail, codes⟩ := smaller fun digit held => valid digit (List.mem_cons_of_mem _ held)
    exact ⟨bucket :: tail, by rw [List.map_cons, code, codes]⟩

theorem bounded_encoded_path_iff (bytes : List Nat) :
    boundedEncodedPath bytes ↔ bytes.length ≤ 64 ∧ ∀ digit ∈ bytes, digit < 4 := by
  constructor
  · rintro ⟨path, width, rfl⟩
    refine ⟨by simpa using width, ?_⟩
    intro digit held
    obtain ⟨bucket, _, rfl⟩ := List.mem_map.mp held
    cases bucket <;> decide
  · rintro ⟨width, valid⟩
    obtain ⟨path, encoded⟩ := all_bucket_codes bytes valid
    exact ⟨path, by simpa [← encoded] using width, encoded⟩

inductive Node (Row : Type) where
  | absent
  | leaf (path : Path) (rows : List Row)
  | branch (path : Path) (zero one two three : Node Row)

inductive WireNode (Row : Type) where
  | absent
  | leaf (rows : List Row)
  | branch (zero one two three : WireNode Row)

def encode : Node Row → WireNode Row
  | .absent => .absent
  | .leaf _ rows => .leaf rows
  | .branch _ zero one two three => .branch (encode zero) (encode one) (encode two) (encode three)

def decode (path : Path) : WireNode Row → Node Row
  | .absent => .absent
  | .leaf rows => .leaf path rows
  | .branch zero one two three =>
      .branch path (decode (path ++ [.zero]) zero) (decode (path ++ [.one]) one)
        (decode (path ++ [.two]) two) (decode (path ++ [.three]) three)

inductive WellPlaced : Path → Node Row → Prop where
  | absent (path : Path) : WellPlaced path .absent
  | leaf (path : Path) (rows : List Row) : WellPlaced path (.leaf path rows)
  | branch (path : Path) {zero one two three : Node Row} :
      WellPlaced (path ++ [.zero]) zero → WellPlaced (path ++ [.one]) one →
      WellPlaced (path ++ [.two]) two → WellPlaced (path ++ [.three]) three →
      WellPlaced path (.branch path zero one two three)

theorem decoded_nodes_recover_every_path_and_row {path : Path} {node : Node Row}
    (placed : WellPlaced path node) : decode path (encode node) = node := by
  induction placed <;> simp_all [encode, decode]

theorem canonical_wire_round_trip (path : Path) (wire : WireNode Row) :
    encode (decode path wire) = wire := by
  induction wire generalizing path <;> simp_all [encode, decode]

theorem decoding_reconstructs_a_well_placed_tree (path : Path) (wire : WireNode Row) :
    WellPlaced path (decode path wire) := by
  induction wire generalizing path with
  | absent => exact .absent path
  | leaf rows => exact .leaf path rows
  | branch zero one two three hz ho ht hth =>
      exact .branch path (hz _) (ho _) (ht _) (hth _)

structure WireTrie (Row : Type) where
  rootPath : Option Path
  root : WireNode Row

def toWire (rootPath : Path) (root : Node Row) : WireTrie Row :=
  ⟨if rootPath.isEmpty then none else some rootPath, encode root⟩

def fromWire (trie : WireTrie Row) : Node Row :=
  decode (trie.rootPath.getD []) trie.root

theorem restored_wire_recovers_the_root_and_every_bucket {root : Path} {node : Node Row}
    (placed : WellPlaced root node) : fromWire (toWire root node) = node := by
  cases root <;> simpa [fromWire, toWire] using decoded_nodes_recover_every_path_and_row placed

theorem legacy_rootless_wire_uses_the_empty_path (root : WireNode Row) :
    fromWire ⟨none, root⟩ = decode [] root := rfl

def leafRanges : Node Row → List (Path × List Row)
  | .absent => []
  | .leaf path rows => [(path, rows)]
  | .branch _ zero one two three => leafRanges zero ++ leafRanges one ++ leafRanges two ++ leafRanges three

def select (query : Path) (node : Node Row) : List Row :=
  ((leafRanges node).filter fun (path, _) =>
    query.isPrefixOf path || path.isPrefixOf query).flatMap Prod.snd

theorem serialized_selection_preserves_order_and_multiplicity {root : Path} {node : Node Row}
    (placed : WellPlaced root node) (query : Path) :
    select query (fromWire (toWire root node)) = select query node := by
  rw [restored_wire_recovers_the_root_and_every_bucket placed]

#print axioms decoded_nodes_recover_every_path_and_row
#print axioms bounded_encoded_path_iff
#print axioms nibbles_reconstruct_a_byte
#print axioms nibble_depth_matches_byte_depth
#print axioms canonical_wire_round_trip
#print axioms decoding_reconstructs_a_well_placed_tree
#print axioms restored_wire_recovers_the_root_and_every_bucket
#print axioms legacy_rootless_wire_uses_the_empty_path
#print axioms serialized_selection_preserves_order_and_multiplicity



end RTDB.Repr.Layout.WirePaths
