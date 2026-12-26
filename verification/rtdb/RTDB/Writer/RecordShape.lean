import Std

namespace RTDB.Writer.RecordShape

def textSection (sameCut admitted : Bool) : Prop :=
  sameCut = true ∧ admitted = true

def correction (erases sameCut admitted covered : Bool) : Prop :=
  textSection sameCut admitted ∧ erases = true ∧ covered = true

def addresses (position version database owner : Nat) : Prop :=
  position = version ∧ database = owner

/-- Even an empty correction needs a real erase and a schema admitted at the same cut.
    Any address evidence accompanying it fixes both coordinates of that record. -/
theorem correction_bound {erases sameCut admitted covered : Bool}
    {position version database owner : Nat}
    (ok : correction erases sameCut admitted covered)
    (localAddress : addresses position version database owner) :
    erases = true ∧ sameCut = true ∧ admitted = true ∧ covered = true ∧
      (version, owner) = (position, database) :=
  ⟨ok.2.1, ok.1.1, ok.1.2, ok.2.2, Prod.ext localAddress.1.symm localAddress.2.symm⟩

end RTDB.Writer.RecordShape
