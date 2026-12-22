import Lean.Data.Json
import CdcDelta.Model

/-! Prints the JSON vectors that `tests/formal/test_lean_vectors.py` replays in Python. -/

open Lean CdcDelta

structure Row where
  k1 : Option String
  k2 : Option String
  v : Nat

def joinKey (r : Row) : String := String.intercalate "\x1f" [r.k1.getD "", r.k2.getD ""]

def identity (r : Row) : String := r.k1.getD ""

def text : Option String → Json
  | none => .null
  | some s => .str s

def opName : Op → Json
  | .I => "I"
  | .U => "U"
  | .D => "D"

/-- Sequences of length `n` over `items`. -/
def words {α : Type} (items : List α) : Nat → List (List α)
  | 0 => [[]]
  | n + 1 => items.flatMap (fun x => (words items n).map (x :: ·))

def entries (keys : List (Option String × Option String)) : List (Op × Row) :=
  [Op.I, .U, .D].flatMap (fun op => keys.map (fun k => (op, ⟨k.1, k.2, 0⟩)))

def number (from_ : Nat) (d : Delta Row) : Delta Row :=
  d.mapIdx (fun i e => (e.1, { e.2 with v := from_ + i }))

def numberChain (ds : List (Delta Row)) : List (Delta Row) :=
  ds.mapIdx (fun i d => number (10 * (i + 1)) d)

def rows (cells : Row → List Json) (s : List Row) : Json :=
  .arr (s.map (fun r => Json.arr (cells r).toArray)).toArray

def deltas (cells : Row → List Json) (ds : List (Delta Row)) : Json :=
  .arr (ds.map (fun d =>
    Json.arr (d.map (fun e => Json.arr (opName e.1 :: cells e.2).toArray)).toArray)).toArray

def pairCells (r : Row) : List Json := [text r.k1, text r.k2, toJson r.v]

def cpfCells (r : Row) : List Json := [text r.k1, toJson r.v]

def reconstructVector (base : List Row) (ds : List (Delta Row)) : Json :=
  let chain := numberChain ds
  Json.mkObj [("base", rows pairCells base), ("deltas", deltas pairCells chain),
    ("expected", rows pairCells (reconstruct joinKey base chain))]

def guardedVector (base : List Row) (ds : List (Delta Row)) : Json :=
  let chain := numberChain ds
  let outcome := match guardedReplay identity identity 1 base chain with
    | .ok state => ("expected", rows cpfCells state)
    | .error (position, inDelta, inState) =>
      ("error", Json.str (s!"delta_identity_repeated snapshot_id=delta-{position} " ++
        s!"delta_rows={inDelta} state_rows={inState}"))
  Json.mkObj [("base", rows cpfCells base), ("deltas", deltas cpfCells chain), outcome]

def row (k1 k2 : Option String) (v : Nat) : Row := ⟨k1, k2, v⟩

def reconstructVectors : List Json :=
  let a := (some "a", some "x")
  let b := (some "b", some "x")
  let bases : List (List Row) :=
    [[], [row "a" "x" 1, row none "x" 2], [row "a" "x" 1, row "a" "x" 2, row "b" "x" 3]]
  let nulls := entries [a, (none, some "x"), (some "", some "x")]
  let single := [0, 1, 2].flatMap (words nulls ·)
  let collision := (Op.U, row "a\x1f" "b" 0)
  bases.flatMap (fun base => single.map (fun d => reconstructVector base [d])) ++
    (words (entries [a]) 3).map (fun d => reconstructVector (bases.getD 2 []) [d]) ++
    (words (entries [a, b]) 2).map (fun w =>
      reconstructVector (bases.getD 2 []) (w.map ([·]))) ++
    [reconstructVector [row "a" "\x1fb" 1] [[collision]],
      reconstructVector [row "ab" "" 1] [[(Op.U, row "a" "b" 0)]],
      reconstructVector (bases.getD 1 []) []]

def guardedVectors : List Json :=
  let p1 := some "11111111111"
  let p2 := some "22222222222"
  let bases : List (List Row) :=
    [[], [row p1 none 1, row none none 2], [row p1 none 1, row p1 none 2, row p2 none 3]]
  let items := entries [(p1, none), (none, none), (some "", none)]
  let single := [0, 1, 2].flatMap (words items ·)
  bases.flatMap (fun base => single.map (fun d => guardedVector base [d])) ++
    (words items 2).map (fun w => guardedVector (bases.getD 1 []) (w.map ([·])))

def block (name : String) (vectors : List Json) : String :=
  s!"\"{name}\": [\n" ++ ",\n".intercalate (vectors.map Json.compress) ++ "\n]"

def main : IO Unit :=
  IO.println ("{\n" ++ block "guarded" guardedVectors ++ ",\n" ++
    block "reconstruct" reconstructVectors ++ "\n}")
