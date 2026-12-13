import Std

/-!
SHARD-v1 F3: a frame's payload opens only at its version-line address (SHARD-v1 §3 step 4, §11 F3).

Source, bound in `shells/frame-address.json`:
- `log/src/frame_header.rs`: `FrameCoordinates::version(at)` is `at + offset` (signed, refused below zero);
  `FrameCoordinates::address(at)` is `FrameAddress { stream: stream.ordinal(), version, ordinal }`;
  `FrameHeader::address(at)` is its coordinates' address; `FrameHeader::coordinates` returns the coordinates either
  header kind was built with; `FrameAddress::birth(at)` is the default coordinates' address (home, offset 0,
  ordinal 0).
- `unit-store/src/record_payload.rs`: `record_object(database, address)` is
  `log-records/{database}/{stream:08x}/{version:016x}/{ordinal:08x}`, fixed-width fields, never the log position;
  `RecordKeys::{seal, open, puncture, stage_fork_filter, open_staged_fork_filter, seal_fork_birth}` each name the unit
  `record_object(self.database, address)` of the address they are given. The name is the unit's associated data.
- `writer/src/record_protection.rs`: `LogRecordProtection::seal` takes `coordinates.address(at)` and builds the
  header with those `coordinates`; `open_payload` and `puncture` take `opening.header.address(at)`.
- `writer/src/opener.rs`: a fork's filter is staged and opened at `FrameAddress::birth(at)`; `tx/src/log_entry.rs`
  seals the genesis frame under `stream.require_aligned()` coordinates.

The fixed-width hex formatting of `record_object` is bound in the shell; here a name is its fields. The 64-bit upper
bound of `checked_add_signed` is not modeled.
-/

namespace RTDB.Log.FrameAddress

/-- `FrameCoordinates`: the stream's ordinal, `version − lsn`, and the frame's ordinal at its version. -/
structure Coordinates where
  stream : Nat
  offset : Int
  ordinal : Nat
  deriving DecidableEq

/-- `FrameCoordinates::default()`: home's stream, offset 0, ordinal 0. -/
def Coordinates.home : Coordinates := ⟨0, 0, 0⟩

/-- `FrameAddress`. -/
structure Address where
  stream : Nat
  version : Nat
  ordinal : Nat
  deriving DecidableEq

/-- `FrameCoordinates::version`: `lsn + offset`, refused below zero. -/
def version (coordinates : Coordinates) (lsn : Nat) : Option Nat :=
  if 0 ≤ (lsn : Int) + coordinates.offset then some ((lsn : Int) + coordinates.offset).toNat else none

/-- `FrameCoordinates::address`. -/
def address (coordinates : Coordinates) (lsn : Nat) : Option Address :=
  (version coordinates lsn).map fun at_version => ⟨coordinates.stream, at_version, coordinates.ordinal⟩

/-- `FrameAddress::birth`: home's frame at the version of its log position. -/
def birth (lsn : Nat) : Address := ⟨0, lsn, 0⟩

/-- The keyring unit's name, `record_object(database, address)`: its database and its address fields. -/
structure UnitName (Database : Type) where
  database : Database
  stream : Nat
  version : Nat
  ordinal : Nat
  deriving DecidableEq

def recordObject {Database : Type} (database : Database) (frame : Address) : UnitName Database :=
  ⟨database, frame.stream, frame.version, frame.ordinal⟩

/-- A frame header, as far as naming reads it: the coordinates it was built with (`FrameHeader::coordinates`). -/
structure Header where
  coordinates : Coordinates
  genesis : Bool

/-- `FrameHeader::address`. -/
def Header.address (header : Header) (lsn : Nat) : Option Address := FrameAddress.address header.coordinates lsn

variable {Database : Type}

/-- The unit `LogRecordProtection::seal` names, and the header it builds. -/
def sealName (database : Database) (coordinates : Coordinates) (lsn : Nat) : Option (UnitName Database) :=
  (address coordinates lsn).map (recordObject database)

def sealHeader (coordinates : Coordinates) (genesis : Bool) : Header := ⟨coordinates, genesis⟩

/-- The unit `open_payload` and `puncture` name: the header's address at the frame's log position. -/
def openName (database : Database) (header : Header) (lsn : Nat) : Option (UnitName Database) :=
  (header.address lsn).map (recordObject database)

/-- The unit name is injective over `(database, stream, version, ordinal)`. -/
theorem the_unit_name_is_injective {first second : Database} {one other : Address}
    (same : recordObject first one = recordObject second other) : first = second ∧ one = other := by
  cases one
  cases other
  simp only [recordObject, UnitName.mk.injEq] at same
  obtain ⟨databases, streams, versions, ordinals⟩ := same
  subst databases streams versions ordinals
  exact ⟨rfl, rfl⟩

/-- The version of a frame is its log position plus its stream's offset. -/
theorem an_address_is_at_its_position_plus_the_offset {coordinates : Coordinates} {lsn : Nat} {frame : Address}
    (addressed : address coordinates lsn = some frame) :
    (frame.version : Int) = lsn + coordinates.offset ∧ frame.stream = coordinates.stream ∧
      frame.ordinal = coordinates.ordinal := by
  unfold address version at addressed
  by_cases fits : 0 ≤ (lsn : Int) + coordinates.offset
  · rw [ite_eq_left fits] at addressed
    simp only [Option.map_some, Option.some.injEq] at addressed
    subst addressed
    exact ⟨Int.toNat_of_nonneg fits, rfl, rfl⟩
  · rw [ite_eq_right fits] at addressed
    cases addressed

/-- The name does not depend on the log position: two frames of one stream and ordinal at one version, whatever their
log positions and offsets, name one unit. -/
theorem the_name_does_not_depend_on_the_log_position (database : Database) {first second : Coordinates}
    {lsn lsn' : Nat} {one other : Address}
    (sameStream : first.stream = second.stream) (sameOrdinal : first.ordinal = second.ordinal)
    (oneAt : address first lsn = some one) (otherAt : address second lsn' = some other)
    (sameVersion : one.version = other.version) :
    sealName database first lsn = sealName database second lsn' := by
  have oneFields := an_address_is_at_its_position_plus_the_offset oneAt
  have otherFields := an_address_is_at_its_position_plus_the_offset otherAt
  have frames : one = other := by
    cases one
    cases other
    simp only at oneFields otherFields sameVersion
    rw [oneFields.2.1, oneFields.2.2, otherFields.2.1, otherFields.2.2, sameStream, sameOrdinal, sameVersion]
  unfold sealName
  rw [oneAt, otherAt, frames]

/-- Seal, open and puncture of one frame name one unit: seal names its coordinates' address at the frame's log
position, and open and puncture name the address of the header seal built from those coordinates. -/
theorem seal_open_and_puncture_name_one_unit (database : Database) (coordinates : Coordinates) (genesis : Bool)
    (lsn : Nat) : openName database (sealHeader coordinates genesis) lsn = sealName database coordinates lsn :=
  rfl

/-- A fork birth's staged filter, named at `FrameAddress::birth(at)`, and its birth record, sealed at `at` under the
genesis frame's home coordinates, share one unit, so puncturing the record erases both. -/
theorem a_fork_birth_s_filter_and_record_share_a_unit (database : Database) (lsn : Nat) :
    sealName database Coordinates.home lsn = some (recordObject database (birth lsn)) := by
  simp [sealName, address, version, Coordinates.home, birth, recordObject]

/-- Control: naming the unit by the log position, as before F3, names another unit than the address does whenever
the offset is not zero, so a frame sealed at its address does not open under the position's name. -/
theorem a_position_name_misses_the_address_under_an_offset (database : Database) {coordinates : Coordinates}
    {lsn : Nat} {frame : Address} (offset : coordinates.offset ≠ 0)
    (addressed : address coordinates lsn = some frame) :
    recordObject database ⟨coordinates.stream, lsn, coordinates.ordinal⟩ ≠ recordObject database frame := by
  intro same
  have fields := an_address_is_at_its_position_plus_the_offset addressed
  have versions := (the_unit_name_is_injective same).2
  have atVersion : lsn = frame.version := congrArg Address.version versions
  omega

/-- Control: opening at an address that ignores the offset (`FrameAddress::birth(at)` for a frame whose offset is
not zero) names another unit than the one the frame was sealed as, so the open is refused. -/
theorem an_open_ignoring_the_offset_names_another_unit (database : Database) {coordinates : Coordinates}
    {lsn : Nat} {frame : Address} (offset : coordinates.offset ≠ 0)
    (addressed : address coordinates lsn = some frame) :
    recordObject database (birth lsn) ≠ recordObject database frame := by
  intro same
  have fields := an_address_is_at_its_position_plus_the_offset addressed
  have versions := (the_unit_name_is_injective same).2
  have atVersion : lsn = frame.version := congrArg Address.version versions
  omega

/-- Control: a name without the stream gives two frames of different streams at one version one unit. -/
theorem a_name_without_the_stream_is_not_injective :
    let streamless : Address → Nat × Nat := fun frame => (frame.version, frame.ordinal)
    streamless ⟨1, 7, 0⟩ = streamless ⟨2, 7, 0⟩ ∧ (⟨1, 7, 0⟩ : Address) ≠ ⟨2, 7, 0⟩ := by
  refine ⟨rfl, ?_⟩
  decide

/-- Control: a name without the ordinal gives two frames of one stream at one version one unit. -/
theorem a_name_without_the_ordinal_is_not_injective :
    let ordinalless : Address → Nat × Nat := fun frame => (frame.stream, frame.version)
    ordinalless ⟨1, 7, 0⟩ = ordinalless ⟨1, 7, 1⟩ ∧ (⟨1, 7, 0⟩ : Address) ≠ ⟨1, 7, 1⟩ := by
  refine ⟨rfl, ?_⟩
  decide

/-! Every genesis is sealed at offset 0 (`tx/src/log_entry.rs` `encode_genesis`, bound in `shells/frame-address.json`):
the genesis is sealed under `stream.require_aligned()`, home's stream at ordinal 0 with a nonnegative offset, and is
refused unless `coordinates.version(lsn) == lsn`, whatever its kind. The other genesis checks only refuse more. -/

/-- `FrameCoordinates::aligned(offset)`: home's stream at ordinal 0. -/
def aligned (offset : Int) : Coordinates := ⟨0, offset, 0⟩

/-- `FrameCoordinates::require_aligned`. -/
def requireAligned (coordinates : Coordinates) : Option Coordinates :=
  if 0 ≤ coordinates.offset ∧ coordinates = aligned coordinates.offset then some coordinates else none

/-- `GenesisAppend`. -/
inductive Genesis where
  | created
  | forked
  | emptyLoss

/-- The coordinates `encode_genesis` seals a genesis of any kind under, `none` where it refuses it. -/
def acceptsGenesis (_kind : Genesis) (stream : Coordinates) (lsn : Nat) : Option Coordinates :=
  match requireAligned stream with
  | some coordinates => if version coordinates lsn = some lsn then some coordinates else none
  | none => none

theorem a_version_at_its_position_has_offset_zero {coordinates : Coordinates} {lsn : Nat}
    (at_position : version coordinates lsn = some lsn) : coordinates.offset = 0 := by
  unfold version at at_position
  by_cases fits : 0 ≤ (lsn : Int) + coordinates.offset
  · rw [ite_eq_left fits, Option.some.injEq] at at_position
    have cast := Int.toNat_of_nonneg fits
    rw [at_position] at cast
    omega
  · rw [ite_eq_right fits] at at_position
    cases at_position

/-- Every genesis `encode_genesis` accepts, created, forked or empty-loss, is sealed under home's coordinates. -/
theorem every_accepted_genesis_is_sealed_at_home {kind : Genesis} {stream coordinates : Coordinates} {lsn : Nat}
    (accepted : acceptsGenesis kind stream lsn = some coordinates) : coordinates = Coordinates.home := by
  unfold acceptsGenesis at accepted
  cases required : requireAligned stream with
  | none =>
    rw [required] at accepted
    cases accepted
  | some held =>
    rw [required] at accepted
    change (if version held lsn = some lsn then some held else none) = some coordinates at accepted
    by_cases at_position : version held lsn = some lsn
    · rw [ite_eq_left at_position, Option.some.injEq] at accepted
      subst accepted
      unfold requireAligned at required
      by_cases shaped : 0 ≤ stream.offset ∧ stream = aligned stream.offset
      · rw [ite_eq_left shaped, Option.some.injEq] at required
        subst required
        have zero := a_version_at_its_position_has_offset_zero at_position
        have home := shaped.2
        rw [zero] at home
        exact home
      · rw [ite_eq_right shaped] at required
        cases required
    · rw [ite_eq_right at_position] at accepted
      cases accepted

/-- The fork-birth law for every genesis the encoder accepts: the filter staged at `FrameAddress::birth(lsn)` and the
genesis record share one unit, from the offset-0 invariant alone. -/
theorem every_genesis_s_filter_and_record_share_a_unit (database : Database) {kind : Genesis}
    {stream coordinates : Coordinates} {lsn : Nat} (accepted : acceptsGenesis kind stream lsn = some coordinates) :
    sealName database coordinates lsn = some (recordObject database (birth lsn)) := by
  rw [every_accepted_genesis_is_sealed_at_home accepted]
  exact a_fork_birth_s_filter_and_record_share_a_unit database lsn

/-- Control: an encoder that exempts `Forked` from the offset check. -/
def acceptsGenesisExemptingForked : Genesis → Coordinates → Nat → Option Coordinates
  | .forked, stream, _ => requireAligned stream
  | kind, stream, lsn => acceptsGenesis kind stream lsn

/-- Control: exempting `Forked` seals a fork genesis at offset 1, whose record unit is not the unit its filter is
staged at. -/
theorem exempting_forked_seals_a_fork_away_from_its_filter :
    acceptsGenesisExemptingForked .forked (aligned 1) 5 = some (aligned 1) ∧
    sealName () (aligned 1) 5 ≠ some (recordObject () (birth 5)) := by
  constructor <;> decide

end RTDB.Log.FrameAddress
