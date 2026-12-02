import RTDB.Reclaim.Interval

namespace RTDB.Reclaim.LinkReference

def mayGrant (born reached closed : Bool) : Prop :=
  born = true ∧ reached = false ∧ closed = false

def installed (current : Option Epoch) (requested : Epoch) : Prop :=
  current = some requested

def mayInstall (current : Option Epoch) (requested : Epoch) : Prop :=
  ∀ old, current = some old → old ≤ requested

def intervalLive (born : Position) (retired : Option Position) (first last : Position) : Prop :=
  RTDB.Reclaim.intervalLive ⟨born, retired⟩ first last

def uncoveredBeside (first last coveredFirst coveredLast : Nat) : Option Nat × Option Nat :=
  (if first < coveredFirst then some (coveredFirst - 1) else none,
   if coveredLast < last then some (coveredLast + 1) else none)

def mayAdmit (cut published : Position) (publishedExact : Bool)
    (pending : Option Position) (pendingExact : Bool) : Prop :=
  (published ≤ cut ∨ publishedExact = true) ∧
    ∀ first, pending = some first → first ≤ cut ∨ pendingExact = true

def missingIsFault (live covers : Bool) : Prop := live = true ∧ covers = true

def clipFirst (old rotation : Position) : Position := max old rotation

end RTDB.Reclaim.LinkReference
