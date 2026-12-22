/-! Executable model of `reconstruct_from_deltas` and of the CNES_LOCAL identity guard. -/

namespace CdcDelta

inductive Op where
  | I
  | U
  | D
  deriving DecidableEq, Repr

abbrev Delta (α : Type) := List (Op × α)

variable {α κ ι : Type} [DecidableEq κ] [DecidableEq ι]

def keepLast (key : α → κ) : List α → List α
  | [] => []
  | x :: xs => if key x ∈ xs.map key then keepLast key xs else x :: keepLast key xs

def touched (key : α → κ) (d : Delta α) : List κ := d.map (fun e => key e.2)

def deleted (key : α → κ) (d : Delta α) : List κ :=
  touched key (d.filter (fun e => decide (e.1 = .D)))

def lastWrites (key : α → κ) (d : Delta α) : List α :=
  (keepLast (fun e => key e.2) (d.filter (fun e => decide (e.1 ≠ .D)))).map Prod.snd

def upserts (key : α → κ) (d : Delta α) : List α :=
  (lastWrites key d).filter (fun a => decide (key a ∉ deleted key d))

def applyDelta (key : α → κ) (s : List α) (d : Delta α) : List α :=
  s.filter (fun a => decide (key a ∉ touched key d)) ++ upserts key d

def reconstruct (key : α → κ) (s : List α) (ds : List (Delta α)) : List α :=
  ds.foldl (applyDelta key) s

def compact (key : α → κ) (d1 d2 : Delta α) : Delta α :=
  d1.filter (fun e => decide (key e.2 ∉ touched key d2)) ++ d2

def deltaRows (identity : α → ι) (d : Delta α) : Nat :=
  (touched identity d).countP (fun i => decide (1 < (touched identity d).count i))

def stateRows (identity : α → ι) (s : List α) (d : Delta α) : Nat :=
  let state := s.map identity
  let inserted := touched identity (d.filter (fun e => decide (e.1 = .I)))
  state.countP (fun i =>
    decide ((1 < state.count i ∧ i ∈ touched identity d) ∨ i ∈ inserted))

def guarded (identity : α → ι) (key : α → κ) (s : List α) (d : Delta α) :
    Except (Nat × Nat) (List α) :=
  if deltaRows identity d = 0 ∧ stateRows identity s d = 0 then
    .ok (applyDelta key s d)
  else
    .error (deltaRows identity d, stateRows identity s d)

/-- The error carries the 1-based position of the refused delta. -/
def guardedReplay (identity : α → ι) (key : α → κ) (position : Nat) (s : List α) :
    List (Delta α) → Except (Nat × Nat × Nat) (List α)
  | [] => .ok s
  | d :: ds =>
    match guarded identity key s d with
    | .ok next => guardedReplay identity key (position + 1) next ds
    | .error (inDelta, inState) => .error (position, inDelta, inState)

end CdcDelta
