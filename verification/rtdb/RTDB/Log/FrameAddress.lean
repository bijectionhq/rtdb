import Std

/-!
SHARD-v1 F3: a frame's payload opens only at its version-line address (SHARD-v1 §3 step 4, §11 F3).

Source, bound in `shells/frame-address.json`:
- `history/src/frame_header/{coordinates,header,version_line}.rs` implement checked signed translation.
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
- `writer/src/record_protection.rs` (`birth_address`): a fork's filter is staged and opened at the address of the first
  frame on the line of its root (`ForkRoot::line`); `tx/src/log_entry.rs` seals the genesis frame under
  `stream.require_aligned()` coordinates, which replay fixes from the same root.

The shell binds the fixed-width hex formatting of `record_object`. Here a name is its fields.
-/

namespace RTDB

/-- `FrameCoordinates`: the stream's ordinal, `version − lsn`, and the frame's ordinal at its version. -/
structure FrameCoordinates where
  stream : Nat
  offset : Int
  ordinal : Nat
  deriving DecidableEq

/-- `FrameCoordinates::default()`: home's stream, offset 0, ordinal 0. -/
def FrameCoordinates.home : FrameCoordinates := ⟨0, 0, 0⟩

end RTDB

namespace RTDB.Log.FrameAddress

/-- `FrameAddress`. -/
structure Address where
  stream : Nat
  version : Nat
  ordinal : Nat
  deriving DecidableEq

abbrev fits (offset : Int) : Prop := -(2^63) ≤ offset ∧ offset ≤ (2^63 - 1)

private def checked (n : Int) : Option Nat :=
  if 0 ≤ n ∧ n < UInt64.size then some n.toNat else none

private theorem checked_iff {n : Int} {i : Nat} :
    checked n = some i ↔ i < UInt64.size ∧ (i : Int) = n := by
  unfold checked
  split
  · rw [Option.some.injEq]; omega
  · simp; omega

/-- Reject unrepresentable inputs and both directions of overflow. -/
def version (coordinates : FrameCoordinates) (lsn : Nat) : Option Nat :=
  if lsn < UInt64.size ∧ fits coordinates.offset then checked (lsn + coordinates.offset)
  else none

def position (coordinates : FrameCoordinates) (v : Nat) : Option Nat :=
  if v < UInt64.size ∧ fits coordinates.offset then checked (v - coordinates.offset)
  else none

theorem version_iff {c : FrameCoordinates} {lsn v : Nat} :
    version c lsn = some v ↔ lsn < UInt64.size ∧ fits c.offset ∧
      v < UInt64.size ∧ (v : Int) = lsn + c.offset := by
  unfold version
  split <;> rename_i bound
  · rw [checked_iff]
    exact ⟨fun h => ⟨bound.1, bound.2, h⟩, fun h => h.2.2⟩
  · exact ⟨(fun h => nomatch h), fun h => False.elim (bound ⟨h.1, h.2.1⟩)⟩

theorem inverse {c : FrameCoordinates} {lsn v : Nat} :
    version c lsn = some v ↔ position c v = some lsn := by
  rw [version_iff]
  unfold position
  split <;> rename_i bound
  · rw [checked_iff]
    exact ⟨fun h => ⟨h.1, by omega⟩, fun h => ⟨h.1, bound.2, bound.1, by omega⟩⟩
  · exact ⟨fun h => False.elim (bound ⟨h.2.2.1, h.2.1⟩), fun h => nomatch h⟩

/-- Physical path membership before any version translation. Identity and
signature checks are separate. The upper bound is the segment's cutoff. -/
def member (base allowed previous last index : Nat) (genesis : Bool) : Option Nat :=
  if 0 < base ∧ base ≤ previous + 1 ∧ last ≤ allowed ∧ allowed < UInt64.size ∧
      index < last - previous ∧ (genesis = true → last = base) then
    some (previous + 1 + index)
  else none

section
variable {base allowed previous last index point : Nat}

/-- On every selected member, the point-read index is the inverse of the
packet's position. No arithmetic above the last signed member is needed. -/
theorem member_iff :
    member base allowed previous last index false = some point ↔
      0 < base ∧ base ≤ previous + 1 ∧ previous < point ∧ point ≤ last ∧
      last ≤ allowed ∧ allowed < UInt64.size ∧ index = point - previous - 1 := by
  simp [member]
  omega

/-- Address checks for a stale nomination and the first page of a fork. -/
def closedOver (point stop allowed : Nat) : Prop := point ≤ stop ∧ stop ≤ allowed

def sealedCut (sealed sameHeader : Bool) (through cut : Nat) : Prop :=
  sealed = true ∧ sameHeader = true ∧ through = cut

def birthPage (page start segment base : Nat) : Prop := page = segment ∧ start = base

/-- A sealed answer for this header cannot move the cut or cover an out-of-range position. -/
theorem sealed_answer_iff (sealed sameHeader : Bool) (through cut point allowed : Nat) :
    (sealedCut sealed sameHeader through cut ∧ closedOver point through allowed) ↔
      sealed = true ∧ sameHeader = true ∧ through = cut ∧ point ≤ cut ∧ cut ≤ allowed := by
  constructor
  · rintro ⟨⟨signed, same, rfl⟩, inRange⟩
    exact ⟨signed, same, rfl, inRange⟩
  · rintro ⟨signed, same, rfl, inRange⟩
    exact ⟨⟨signed, same, rfl⟩, inRange⟩

/-- A single page cannot supply births at different segment addresses. -/
theorem birth_page_unique {page start first base second other : Nat}
    (one : birthPage page start first base) (two : birthPage page start second other) :
    first = second ∧ base = other :=
  ⟨one.1.symm.trans two.1, one.2.symm.trans two.2⟩

#print axioms sealed_answer_iff
#print axioms birth_page_unique

def tailBasis (sameDb dropped : Bool) (cut sealed : Nat) (samePool : Bool) : Prop :=
  sameDb = true ∧ dropped = true ∧ cut = sealed ∧ samePool = true

def fullSpan (prior stop count : Nat) : Prop := prior < stop ∧ prior + count = stop

def tailComplete (through cut : Nat) (selected : Bool) : Prop :=
  through = cut ∧ selected = true

/-- Every enumerated slot of the final packet opens at the corresponding physical position.
The terminal cut is the signed upper bound, even for the last position in the word. -/
theorem certified_tail_member {sameDb dropped samePool selected : Bool} {through cut count : Nat}
    (start : tailBasis sameDb dropped cut last samePool)
    (finish : tailComplete through cut selected)
    (span : fullSpan previous last count)
    (word : cut < UInt64.size) (slot : index < count)
    (positive : 0 < base) (initial : base ≤ previous + 1) :
    sameDb = true ∧ dropped = true ∧ samePool = true ∧ through = last ∧ selected = true ∧
      member base cut previous last index false = some (previous + 1 + index) := by
  obtain ⟨db, drop, hcut, pool⟩ := start
  obtain ⟨_, hcount⟩ := span
  exact ⟨db, drop, pool, finish.1.trans hcut, finish.2, member_iff.mpr
    ⟨positive, initial, by omega, by omega, by omega, word, by omega⟩⟩

#print axioms certified_tail_member

def completeExport (linked : Bool) (count asked : Nat) (endsHere : Bool) : Prop :=
  linked = true ∧ 0 < count ∧ count = asked ∧ endsHere = true

def exportSlot (first offset point : Nat) : Prop :=
  0 < first ∧ first + offset = point

/-- Each position named by retirement corresponds to exactly one ordinal in the shipped chunk.
The final position itself can be the largest word. -/
theorem recovery_slot_iff {first count : Nat} {linked endsHere : Bool}
    (span : completeExport linked count (last - first + 1) endsHere)
    (low : 0 < first) (ordered : first ≤ last) :
    first ≤ point ∧ point ≤ last ↔
      ∃ i, i < count ∧ exportSlot first i point ∧ ∀ j, exportSlot first j point → j = i := by
  obtain ⟨_, _, length, _⟩ := span
  unfold exportSlot
  constructor
  · intro inside
    exact ⟨point - first, by omega, ⟨low, by omega⟩, fun j h => by omega⟩
  · rintro ⟨i, slot, ⟨_, pos⟩, _⟩
    omega

#print axioms recovery_slot_iff

theorem singleton_iff :
    member base allowed previous last index true = some point ↔
      previous + 1 = base ∧ last = base ∧ point = base ∧ index = 0 ∧
      base ≤ allowed ∧ allowed < UInt64.size := by
  simp [member]
  omega

/-- Reading a packet by index and opening a logical version agree even
when the stream offset is negative. The inverse point is uniquely bound. -/
theorem packet_version_iff {c : FrameCoordinates} {v : Nat} :
    (member base allowed previous last index false).bind (version c) = some v ↔
      ∃ p, position c v = some p ∧ 0 < base ∧ base ≤ previous + 1 ∧
        previous < p ∧ p ≤ last ∧ last ≤ allowed ∧ allowed < UInt64.size ∧
        index = p - previous - 1 := by
  simp only [Option.bind_eq_some_iff, member_iff, inverse]
  exact exists_congr fun _ => and_comm

theorem packet_slot_unique {c : FrameCoordinates} {v i j : Nat}
    (a : (member base allowed previous last i false).bind (version c) = some v)
    (b : (member base allowed previous last j false).bind (version c) = some v) : i = j := by
  obtain ⟨p, hp, _, _, _, _, _, _, hi⟩ := packet_version_iff.mp a
  obtain ⟨q, hq, _, _, _, _, _, _, hj⟩ := packet_version_iff.mp b
  have same := Option.some.inj (hp.symm.trans hq)
  rw [hi, hj, same]

end

def earlierCut (c : FrameCoordinates) (publication through frontier : Nat) : Option Bool :=
  if through < publication then (version c through).map (· == frontier) else some false

theorem earlier_cut_iff {c : FrameCoordinates} {publication through frontier : Nat} :
    earlierCut c publication through frontier = some true ↔
      through < publication ∧ position c frontier = some through := by
  rw [← inverse]
  unfold earlierCut
  split <;> rename_i h <;> simp [h]

/-- `FrameCoordinates::address`. -/
def address (coordinates : FrameCoordinates) (lsn : Nat) : Option Address :=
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
  coordinates : FrameCoordinates
  genesis : Bool

/-- `FrameHeader::address`. -/
def Header.address (header : Header) (lsn : Nat) : Option Address := FrameAddress.address header.coordinates lsn

variable {Database : Type}

/-- The unit `LogRecordProtection::seal` names, and the header it builds. -/
def sealName (database : Database) (coordinates : FrameCoordinates) (lsn : Nat) : Option (UnitName Database) :=
  (address coordinates lsn).map (recordObject database)

def sealHeader (coordinates : FrameCoordinates) (genesis : Bool) : Header := ⟨coordinates, genesis⟩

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
theorem an_address_is_at_its_position_plus_the_offset {coordinates : FrameCoordinates} {lsn : Nat} {frame : Address}
    (addressed : address coordinates lsn = some frame) :
    (frame.version : Int) = lsn + coordinates.offset ∧ frame.stream = coordinates.stream ∧
      frame.ordinal = coordinates.ordinal := by
  obtain ⟨v, atVersion, rfl⟩ := Option.map_eq_some_iff.mp addressed
  exact ⟨(version_iff.mp atVersion).2.2.2, rfl, rfl⟩

/-- The name does not depend on the log position: two frames of one stream and ordinal at one version, whatever their
log positions and offsets, name one unit. -/
theorem the_name_does_not_depend_on_the_log_position (database : Database) {first second : FrameCoordinates}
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
theorem seal_open_and_puncture_name_one_unit (database : Database) (coordinates : FrameCoordinates) (genesis : Bool)
    (lsn : Nat) : openName database (sealHeader coordinates genesis) lsn = sealName database coordinates lsn :=
  rfl

/-- On a line whose versions are its log positions, a fork birth's staged filter and its birth record share the unit
`FrameAddress::birth(at)`, so puncturing the record erases both. `filtered_fork_names_staged_unit` has every line. -/
theorem a_fork_birth_s_filter_and_record_share_a_unit (database : Database) (lsn : Nat)
    (valid : lsn < UInt64.size) :
    sealName database FrameCoordinates.home lsn = some (recordObject database (birth lsn)) := by
  have zero : version FrameCoordinates.home lsn = some lsn :=
    version_iff.mpr ⟨valid, by decide, valid, by simp [FrameCoordinates.home]⟩
  unfold sealName address
  rw [zero]
  rfl

/-- Control: naming the unit by the log position, as before F3, names another unit than the address does whenever
the offset is not zero, so a frame sealed at its address does not open under the position's name. -/
theorem a_position_name_misses_the_address_under_an_offset (database : Database) {coordinates : FrameCoordinates}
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
theorem an_open_ignoring_the_offset_names_another_unit (database : Database) {coordinates : FrameCoordinates}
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

/-- Home at ordinal zero. The offset is measured in versions. -/
def aligned (offset : Int) : FrameCoordinates := ⟨0, offset, 0⟩

def requireAligned (coordinates : FrameCoordinates) : Option FrameCoordinates :=
  if 0 ≤ coordinates.offset ∧ coordinates = aligned coordinates.offset then some coordinates else none

/-- Coordinate inputs after checking the birth, fork catalog and optional filter.
An imported root already attests a nonempty predecessor. -/
inductive Genesis where
  | created
  | forked
  | emptyLoss
  | imported (predecessor : Nat)

def Genesis.placed : Genesis → Bool
  | .forked | .imported _ => true
  | _ => false

def Genesis.starts : Genesis → Nat → Int → Bool
  | .created, p, _ | .emptyLoss, p, _ => p == 1
  | .forked, _, _ => true
  | .imported basis, p, offset => p == 1 && basis > 0 && offset == (basis : Int)

/-- The coordinate checks of `encode_genesis` and `open_import`.
A fork at a point, filtered or not, and an import can be placed above the physical position. -/
def acceptsGenesis (kind : Genesis) (stream : FrameCoordinates) (lsn : Nat) : Option FrameCoordinates := do
  let c ← requireAligned stream
  let v ← version c lsn
  if kind.starts lsn c.offset && (v == lsn || (kind.placed && v > lsn)) then some c else none

theorem genesis_coordinates {kind : Genesis} {stream c : FrameCoordinates} {lsn : Nat}
    (accepted : acceptsGenesis kind stream lsn = some c) :
    stream = c ∧ c = aligned c.offset ∧ 0 ≤ c.offset ∧ kind.starts lsn c.offset = true ∧
      ∃ v, version c lsn = some v ∧ (v = lsn ∨ (kind.placed = true ∧ lsn < v)) := by
  obtain ⟨held, required, rest⟩ := Option.bind_eq_some_iff.mp accepted
  obtain ⟨v, atVersion, check⟩ := Option.bind_eq_some_iff.mp rest
  split at check
  · rename_i ok
    simp only [Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq, decide_eq_true_eq] at ok
    cases check
    unfold requireAligned at required
    split at required
    · rename_i form
      cases required
      exact ⟨rfl, form.2, form.1, ok.1, v, atVersion, ok.2⟩
    · contradiction
  · contradiction

/-- Every ordinary creation and empty loss starts at zero offset. -/
theorem unplaced_home {kind : Genesis} {stream c : FrameCoordinates} {lsn : Nat}
    (accepted : acceptsGenesis kind stream lsn = some c) (unplaced : kind.placed = false) :
    c = FrameCoordinates.home ∧ lsn < UInt64.size := by
  obtain ⟨_, shape, _, _, v, atVersion, equal | ⟨placed, _⟩⟩ := genesis_coordinates accepted
  · have bound := version_iff.mp atVersion
    have zero : c.offset = 0 := by omega
    rw [zero] at shape
    exact ⟨shape, bound.1⟩
  · simp [unplaced] at placed

/-- `ForkRoot::line`: the line of a child born on a root at log position `at` that covers version `frontier`. -/
def rootLine (at_ frontier : Nat) : FrameCoordinates := aligned ((frontier : Int) - at_)

/-- The filter is staged at the first frame of the root's line. A genesis right after the root in the log, whose
version is right after the root's, seals its record under that same unit, whatever the offset of the line. So the
puncture of the record erases both. -/
theorem filtered_fork_names_staged_unit (database : Database) {stream c : FrameCoordinates} {at_ frontier : Nat}
    (accepted : acceptsGenesis .forked stream (at_ + 1) = some c) (follows : version c (at_ + 1) = some (frontier + 1)) :
    sealName database c (at_ + 1) = sealName database (rootLine at_ frontier) (at_ + 1) ∧
      sealName database c (at_ + 1) = some (recordObject database (birth (frontier + 1))) := by
  obtain ⟨_, shape, _⟩ := genesis_coordinates accepted
  have bound := version_iff.mp follows
  have offset : c.offset = (frontier : Int) - at_ := by omega
  have line : c = rootLine at_ frontier := by rw [shape, offset]; rfl
  refine ⟨by rw [line], ?_⟩
  unfold sealName address
  rw [follows, shape]
  rfl

/-- Import uses physical position one and preserves the surviving line. -/
theorem imported_successor {basis lsn : Nat} {stream c : FrameCoordinates}
    (accepted : acceptsGenesis (.imported basis) stream lsn = some c) :
    lsn = 1 ∧ 0 < basis ∧ c = aligned basis ∧ version c lsn = some (basis + 1) := by
  obtain ⟨_, shape, _, start, v, atVersion, _⟩ := genesis_coordinates accepted
  simp [Genesis.starts] at start
  have bound := version_iff.mp atVersion
  have same : v = basis + 1 := by omega
  rw [start.2] at shape
  exact ⟨start.1.1, start.1.2, shape, same ▸ atVersion⟩

theorem import_iff (basis : Nat) :
    acceptsGenesis (.imported basis) (aligned basis) 1 = some (aligned basis) ↔
      0 < basis ∧ basis < 2^63 := by
  constructor
  · intro accepted
    obtain ⟨_, positive, _, next⟩ := imported_successor accepted
    have bound := (version_iff.mp next).2.1
    simp only [aligned, fits] at bound
    exact ⟨positive, by omega⟩
  · rintro ⟨positive, room⟩
    have next : version (aligned basis) 1 = some (basis + 1) := by
      rw [version_iff]
      simp only [fits, aligned, UInt64.size]
      omega
    have home : requireAligned (aligned basis) = some (aligned basis) := by
      simp [requireAligned, aligned]
    refine Option.bind_eq_some_iff.mpr ⟨_, home, Option.bind_eq_some_iff.mpr ⟨_, next, ?_⟩⟩
    simp [Genesis.starts, Genesis.placed, positive, aligned]

/-- An arbitrary observed first frame opens exactly at the one admissible
position, offset, Home stream and ordinal. The typed result retains that
same address, including at the largest representable signed offset. -/
theorem imported_at_iff {basis lsn : Nat} {stream c : FrameCoordinates} :
    acceptsGenesis (.imported basis) stream lsn = some c ↔
      0 < basis ∧ basis < 2^63 ∧ lsn = 1 ∧ stream = aligned basis ∧ c = stream := by
  constructor
  · intro hit
    have same := (genesis_coordinates hit).1
    obtain ⟨first, positive, placed, _⟩ := imported_successor hit
    have address := same.trans placed
    rw [first, placed, address] at hit
    exact ⟨positive, ((import_iff basis).mp hit).2, first, address, same.symm⟩
  · rintro ⟨positive, bound, rfl, rfl, rfl⟩
    exact (import_iff basis).mpr ⟨positive, bound⟩

/-- Control: a filter staged at the log position names another unit than the record of a child whose root is ahead of
its log, so a puncture of the record would leave the filter. The root's line names the record's unit. -/
theorem staging_at_the_log_position_misses_the_record :
    acceptsGenesis .forked (aligned 1) 5 = some (aligned 1) ∧
    sealName () (aligned 1) 5 ≠ some (recordObject () (birth 5)) ∧
    sealName () (aligned 1) 5 = sealName () (rootLine 4 5) 5 := by
  decide

theorem translation_boundaries :
    version (aligned (-(2^63))) (2^63) = some 0 ∧
    version (aligned (-(2^63))) (2^63 - 1) = none ∧
    version (aligned 1) (UInt64.size - 1) = none ∧
    earlierCut (aligned 1) (UInt64.size - 1) (UInt64.size - 1) 0 = some false := by
  decide

end RTDB.Log.FrameAddress
