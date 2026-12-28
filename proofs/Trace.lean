/-
Prints what the models of RDMC do, for comparison with what the C++ does. See
compare/compare.sh. No theorem depends on this file.
-/
import Rdmc
open Rdmc

def show_ : Option Transfer → String
  | none => "-"
  | some t => s!"{t.target}:{t.block}"

/-- The binomial schedule for all groups of up to `members` and all messages of up to `blocks`. -/
def schedules (members blocks : Nat) : IO Unit := do
  let out ← IO.getStdout
  for n in [2:members + 1] do
    let S := Binomial.schedule n
    for i in [0:n] do
      out.putStrLn s!"first {n} {i} {show_ (S.firstBlock i)} {" ".intercalate ((S.connections i).map toString)}"
    for B in [1:blocks + 1] do
      for s in [0:S.totalSteps B + 1] do
        for i in [0:n] do
          out.putStrLn s!"{n} {B} {s} {i} {show_ (S.outgoing B i s)} {show_ (S.incoming B i s)}"

/-- One run of the engine, with events in an order that depends on `seed`. -/
def run (n messages seed : Nat) : IO Unit := do
  let out ← IO.getStdout
  let S := Binomial.schedule n
  let size m := (seed + 3 * m) % 6 + 1
  let mut st : Engine.State Nat := Engine.initial S
  let mut random := seed
  out.putStrLn s!"run {n} {messages} {seed}"
  repeat
    let nodes := ((List.range n).map st.node).toArray
    st := { st with node := fun i => nodes[i]?.getD {} }
    let idle := (st.node 0).active = false ∧ (st.node 0).messageNumber < messages
    let choices := st.net.length + if idle then 1 else 0
    if choices = 0 then break
    random := (random * 1103515245 + 12345) % 2147483648
    let k := random / 65536 % choices
    match st.net[k]? with
    | none =>
        let m := (st.node 0).messageNumber
        out.putStrLn s!"start {size m}"
        st := Engine.start S (size m) (fun b => 1000 * m + b) st
    | some p =>
        out.putStrLn <| match p with
          | .ready j i => s!"ready {j} {i}"
          | .data i j total b x => s!"data {i} {j} {total} {b} {x.getD 0}"
          | .sent i => s!"sent {i}"
        st := Engine.handle S p { st with net := st.net.eraseIdx k }
    for i in [0:n] do
      if (st.node i).delivered.length > ((nodes[i]?.map (·.delivered.length)).getD 0) then
        let last := (st.node i).delivered.getLast?.getD []
        out.putStrLn s!"deliver {i} {" ".intercalate (last.map fun x => toString (x.getD 0))}"

def main (args : List String) : IO Unit := do
  match args with
  | ["schedules", members, blocks] => schedules members.toNat! blocks.toNat!
  | ["runs", members, messages, seeds] =>
      for n in [2:members.toNat! + 1] do
        for seed in [1:seeds.toNat! + 1] do run n messages.toNat! seed
  | _ => throw (IO.userError "usage: trace schedules MEMBERS BLOCKS | trace runs MEMBERS MESSAGES SEEDS")
