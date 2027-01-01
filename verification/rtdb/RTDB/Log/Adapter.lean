import Std

namespace RTDB.Log.Adapter

def maxPosition : Nat := 18446744073709551615

def cursorDatabase (identity number : Nat) : Prop := number = identity

def cursorThrough (position through : Nat) : Prop := through = position

def cursorNext (position : Nat) (next : Option Nat) : Prop :=
  next = if position < maxPosition then some (position + 1) else none

def servesScope (cluster owner : Bool) : Prop := cluster = true ∧ owner = true

def readable (start stop : Nat) : Prop := 0 < start ∧ start ≤ stop

def usableProof (kind empty : Bool) : Prop := kind = true ∧ empty = false

def frameHeld (bytes header : Nat) (tagged : Bool) : Prop := header ≤ bytes ∧ tagged = true

def frameStands (database : Bool) (named position : Nat) : Prop :=
  database = true ∧ named = position

def joinsBatch (database epoch : Bool) : Prop := database = true ∧ epoch = true

def batchPosition (start index : Nat) (result : Option Nat) : Prop :=
  result = if 0 < start ∧ start + index ≤ maxPosition then some (start + index) else none

def parkable (missing : Bool) (cut : Nat) : Prop := missing = false ∧ cut < maxPosition

inductive Decision where
  | refused
  | rolled
  | sent
  deriving DecidableEq

def admission (database epoch generation : Bool) : Decision :=
  if database && epoch then
    if generation then .sent else .rolled
  else .refused

/-- What the holder of a log port is to the keepers behind it. A log in the process itself has no keeper. -/
inductive Standing where
  | inProcess
  | member
  | reader
  deriving DecidableEq

def standingOf (statesWriter : Bool) : Standing :=
  if statesWriter then .member else .reader

def mayChange : Standing → Bool
  | .inProcess | .member => true
  | .reader => false

/-- The roles that a certificate of a cell can state, as `PoolRole` of `rtdb-identity-records`. -/
inductive Role where
  | member
  | follower
  | analyticalReader
  | control
  | ingress
  deriving DecidableEq

/-- Whether the certificate issued for a role states the writer's access. The Verus area `pool_role` proves it of
`pool_role::access`. No link joins that function to this definition. -/
def statesWriter : Role → Bool
  | .member => true
  | .follower | .analyticalReader | .control | .ingress => false

/-- One request at a hosted port: the role of the process's certificate, and whether the request changes a log. -/
structure PortRequest where
  holder : Role
  changes : Bool

/-- The port sends what only reads, and a change only under the standing that the certificate gives. -/
def sends (request : PortRequest) : Bool :=
  !request.changes || mayChange (standingOf (statesWriter request.holder))

def packetLast (start count : Nat) (single : Bool) (result : Option Nat) : Prop :=
  if single = true ∧ count > 0 then batchPosition start (count - 1) result
  else result = none

def packetCursor (last through : Nat) (database : Bool) : Prop :=
  database = true ∧ through = last

def packetOffset (start last position : Nat) (result : Option Nat) : Prop :=
  result = if start ≤ position ∧ position ≤ last then some (position - start) else none

def packetSize (bytes : Nat) (result : Option Nat) : Prop :=
  result = if bytes < 4294967296 then some bytes else none

def payloadFits (bytes remaining : Nat) : Prop := bytes ≤ remaining

theorem cursor_preserves_coordinates {identity number position through : Nat}
    (db : cursorDatabase identity number) (cut : cursorThrough position through) :
    (number, through) = (identity, position) := by
  exact Prod.ext db cut

theorem resume_iff (position n : Nat) :
    cursorNext position (some n) ↔ parkable false position ∧ n = position + 1 := by
  unfold cursorNext parkable
  split <;> simp <;> omega

theorem exhausted (position : Nat) : cursorNext position none ↔ maxPosition ≤ position := by
  unfold cursorNext
  split <;> simp <;> omega

theorem sent_iff (database epoch generation : Bool) :
    admission database epoch generation = .sent ↔ joinsBatch database epoch ∧ generation = true := by
  cases database <;> cases epoch <;> cases generation <;> simp [admission, joinsBatch]

theorem rolled_iff (database epoch generation : Bool) :
    admission database epoch generation = .rolled ↔ joinsBatch database epoch ∧ generation = false := by
  cases database <;> cases epoch <;> cases generation <;> simp [admission, joinsBatch]

theorem hosted_change_iff (writer : Bool) : mayChange (standingOf writer) = true ↔ writer = true := by
  cases writer <;> simp [mayChange, standingOf]

/-- X-23 at the port: a change that leaves it is a member's. -/
theorem sent_change_is_a_members {request : PortRequest}
    (sent : sends request = true) (change : request.changes = true) : request.holder = .member := by
  obtain ⟨holder, changes⟩ := request
  cases holder <;> simp_all [sends, mayChange, standingOf, statesWriter]

/-- No member is refused, and nobody is refused a read. -/
theorem refused_iff (request : PortRequest) :
    sends request = false ↔ request.changes = true ∧ request.holder ≠ .member := by
  obtain ⟨holder, changes⟩ := request
  cases holder <;> cases changes <;> simp [sends, mayChange, standingOf, statesWriter]

/-- Every change among the requests that a hosted port sent, in any order and from any processes, is a member's. -/
theorem sent_changes_are_members (requests : List PortRequest) :
    ∀ request ∈ requests.filter sends, request.changes = true → request.holder = .member := by
  intro request held change
  exact sent_change_is_a_members (List.mem_filter.mp held).2 change

theorem packet_last_slot {start count last : Nat} {single : Bool}
    (packet : packetLast start count single (some last)) :
    single = true ∧ readable start last ∧ packetOffset start last last (some (count - 1)) := by
  unfold packetLast at packet
  split at packet
  · rename_i valid
    unfold batchPosition at packet
    split at packet
    · rename_i bounds
      have tail := Option.some.inj packet
      have ordered : start ≤ last := by omega
      refine ⟨valid.1, ⟨bounds.1, ordered⟩, ?_⟩
      unfold packetOffset
      rw [ite_eq_left (And.intro ordered (Nat.le_refl last))]
      exact congrArg some (by omega)
    · contradiction
  · contradiction

theorem confirmed_frame (last through : Nat) (database : Bool) :
    packetCursor last through database ↔ frameStands database last through := by
  simp [packetCursor, frameStands, eq_comm]

theorem header_and_payload {bytes header payload : Nat} {tagged : Bool}
    (held : frameHeld bytes header tagged) (fits : payloadFits payload (bytes - header)) :
    tagged = true ∧ header + payload ≤ bytes := by
  unfold frameHeld at held
  unfold payloadFits at fits
  exact ⟨held.2, by omega⟩

theorem wire_count_exact {bytes count : Nat} (size : packetSize bytes (some count)) :
    count = bytes ∧ bytes < 4294967296 := by
  unfold packetSize at size
  split at size <;> simp_all

theorem scoped_evidence {cluster owner kind empty : Bool}
    (scope : servesScope cluster owner) (proof : usableProof kind empty) :
    owner = true ∧ cluster = true ∧ empty = false ∧ kind = true :=
  ⟨scope.2, scope.1, proof.2, proof.1⟩

end RTDB.Log.Adapter
