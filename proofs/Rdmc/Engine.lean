/-
RDMC's engine: how the members of a group carry out a schedule. Lean 4, no
libraries.

The first part transcribes the event handlers of `polling_group` in
src/rdmc/group_send.cpp, as built for libfabric. The rest proves, for every
schedule that is `Valid`:

* `integrity`: each member delivers exactly the messages that the root sent, in
  order, each once and with the right contents. This holds even if packets are
  lost, that is, if members or connections fail.
* `checks_hold`: each block finds a receive buffer that was posted for it, and has
  the number that `receive_block` asserts.
* `progress` and `terminates`: if nothing is lost, every message that the root has
  started reaches every member. No wake-up is missed, and nothing deadlocks.

Modelling choices:
* A handler runs to its end before the next one at the same member starts. The
  code holds `monitor`.
* The network may deliver packets in any order. The code uses connections that
  keep the order, which it does not need. What it does need is that receive
  buffers are used in the order in which they were posted for one connection.
* A lost packet stands for a failure of its sender, its receiver or the
  connection. A failed member is one that no longer takes part.
* The root starts a message only when it has no other in progress. `send_message`
  refuses otherwise, once pull request #291 is applied. Before, it did not notice a
  second message while the first still waited for its first receiver.
* Memory is a sequence of blocks. The length of the last block is not modelled.
-/
import Rdmc.Schedule
namespace Rdmc.Engine

variable {D : Type}

def upd {A : Type} (f : Nat → A) (i : Nat) (a : A) : Nat → A := fun k => if k = i then a else f k

/-- The first step from `s` on that satisfies `p`, or `s + fuel` if none does before. -/
def seek (p : Nat → Bool) : (fuel s : Nat) → Nat
  | 0, s => s
  | k + 1, s => if p s then s else seek p k (s + 1)

/-- A receive buffer posted for the connection to `source`. The slot is the number of a
block in the message, or `none` for the separate buffer for the first block. -/
structure Post where
  source : Nat
  slot   : Option Nat

inductive Packet (D : Type) where
  /-- ready_for_block -/
  | ready (sender receiver : Nat)
  /-- data_block, with the two numbers in its immediate value -/
  | data (sender receiver total block : Nat) (contents : Option D)
  /-- The completion of a data_block at its sender. -/
  | sent (sender : Nat)

/-- The members of the C++ class. -/
structure Node (D : Type) where
  messageNumber : Nat := 0
  /-- `mr` is set -/
  active        : Bool := false
  numBlocks     : Nat := 0
  sending       : Bool := false
  sendStep      : Nat := 0
  receiveStep   : Nat := 0
  incomingBlock : Nat := 0
  numReceived   : Nat := 0
  receivedBlocks : Nat → Bool := fun _ => false
  receiversReady : Nat → Bool := fun _ => false
  firstBlockNumber : Option Nat := none
  firstBlockBuffer : Option D := none
  buffer        : Nat → Option D := fun _ => none
  posted        : List Post := []
  /-- What `completion_callback` has been given so far. -/
  delivered     : List (List (Option D)) := []

structure State (D : Type) where
  node : Nat → Node D
  net  : List (Packet D)
  /-- Something was lost. -/
  lost : Bool

def State.set (st : State D) (i : Nat) (nd : Node D) : State D := { st with node := upd st.node i nd }
def State.put (st : State D) (ps : List (Packet D)) : State D := { st with net := st.net ++ ps }

section handlers
variable (S : Schedule)

/-- What a member sends as block `b`. -/
def Node.block (nd : Node D) (b : Nat) : Option D :=
  if nd.firstBlockNumber = some b then nd.firstBlockBuffer else nd.buffer b

def isOut (B i s : Nat) : Bool := (S.outgoing B i s).isSome
def isIn (B j s : Nat) : Bool := (S.incoming B j s).isSome

/-- send_next_block -/
def sendNext (i : Nat) (st : State D) : State D :=
  let nd := { st.node i with sending := false }
  let total := S.totalSteps nd.numBlocks
  let s := seek (isOut S nd.numBlocks i) (total - nd.sendStep) nd.sendStep
  let nd := { nd with sendStep := s }
  match S.outgoing nd.numBlocks i s with
  | none => st.set i nd
  | some t =>
    if i > 0 ∧ nd.receivedBlocks t.block = false then st.set i nd
    else if nd.receiversReady t.target = false then st.set i nd
    else
      (st.set i { nd with receiversReady := upd nd.receiversReady t.target false, sending := true, sendStep := s + 1 }).put
        [.data i t.target nd.numBlocks t.block (nd.block t.block), .sent i]

/-- post_recv -/
def Node.post (nd : Node D) (t : Transfer) : Node D :=
  { nd with posted := nd.posted ++ [⟨t.target, if nd.firstBlockNumber = some t.block then none else some t.block⟩] }

/-- The loops that post a buffer for the transfer after step `r`. -/
def Node.postAfter (nd : Node D) (j r : Nat) : Node D :=
  let u := seek (isIn S nd.numBlocks j) (S.totalSteps nd.numBlocks - (r + 1)) (r + 1)
  match S.incoming nd.numBlocks j u with
  | some t => nd.post t
  | none => nd

/-- The network puts a block from `source` into the oldest buffer posted for it. -/
def takePost (source : Nat) : List Post → Option (Option Nat × List Post)
  | [] => none
  | p :: ps => if p.source = source then some (p.slot, ps) else (takePost source ps).map fun x => (x.1, p :: x.2)

def Node.store (nd : Node D) (slot : Option Nat) (contents : Option D) : Node D :=
  match slot with
  | none => { nd with firstBlockBuffer := contents }
  | some b => { nd with buffer := upd nd.buffer b contents }

/-- receive_block, up to the call of send_next_block -/
def arrive (j source total : Nat) (contents : Option D) (st : State D) : State D :=
  match takePost source (st.node j).posted with
  | none => st
  | some (slot, posted) =>
    let nd := { st.node j with posted := posted }.store slot contents
    if nd.receiveStep = 0 then
      let first := match S.firstBlock j with | some f => min f.block (total - 1) | none => 0
      let r := seek (fun s => match S.incoming total j s with | some t => t.block != first | none => false) (S.totalSteps total) 0
      let nd := { nd with numBlocks := total, firstBlockNumber := some first, active := true, numReceived := 1,
                          receivedBlocks := fun b => b == first, receiveStep := r }
      match S.incoming total j r with
      | none => st.set j nd
      | some t => (st.set j ({ nd.post t with incomingBlock := t.block }.postAfter S j r)).put [.ready j t.target]
    else
      let nd := { nd with receivedBlocks := upd nd.receivedBlocks nd.incomingBlock true, numReceived := nd.numReceived + 1 }
      let steps := S.totalSteps nd.numBlocks
      let r := seek (isIn S nd.numBlocks j) (steps - (nd.receiveStep + 1)) (nd.receiveStep + 1)
      match S.incoming nd.numBlocks j r with
      | none => st.set j { nd with receiveStep := steps - 1 }
      | some t => (st.set j ({ nd with receiveStep := r, incomingBlock := t.block }.postAfter S j r)).put [.ready j t.target]

/-- complete_message -/
def complete (i : Nat) (st : State D) : State D :=
  let nd := st.node i
  let done := { nd with messageNumber := nd.messageNumber + 1, sending := false, sendStep := 0, receiveStep := 0, active := false,
                        firstBlockNumber := none,
                        delivered := nd.delivered ++ [(List.range nd.numBlocks).map nd.block] }
  match (if i = 0 then none else S.firstBlock i) with
  | none => st.set i done
  | some f =>
    (st.set i ({ done with numReceived := 0, receivedBlocks := fun _ => false, firstBlockNumber := some f.block,
                           incomingBlock := f.block }.post f)).put [.ready i f.target]

/-- The test that precedes each call of complete_message. -/
def finish (i : Nat) (st : State D) : State D :=
  let nd := st.node i
  if nd.sending = false ∧ nd.sendStep = S.totalSteps nd.numBlocks ∧ (i = 0 ∨ nd.numReceived = nd.numBlocks) then complete S i st
  else st

def onData (j source total : Nat) (contents : Option D) (st : State D) : State D :=
  let first := (st.node j).receiveStep = 0
  let st := arrive S j source total contents st
  finish S j (if first ∨ (st.node j).sending = false then sendNext S j st else st)

/-- receive_ready_for_block -/
def onReady (i source : Nat) (st : State D) : State D :=
  let nd := st.node i
  let st := st.set i { nd with receiversReady := upd nd.receiversReady source true }
  if nd.sending = false ∧ nd.active = true then sendNext S i st else st

/-- complete_block_send -/
def onSent (i : Nat) (st : State D) : State D := finish S i (sendNext S i st)

def handle : Packet D → State D → State D
  | .ready j i => onReady S i j
  | .data i j total _ contents => onData S j i total contents
  | .sent i => onSent S i

/-- send_message, for a message of `B` blocks -/
def start (B : Nat) (contents : Nat → D) (st : State D) : State D :=
  sendNext S 0 (st.set 0 { st.node 0 with active := true, numBlocks := B, buffer := fun b => some (contents b) })

/-- The constructor of the group, at all members. -/
def initial : State D where
  node i := match (if i = 0 then none else S.firstBlock i) with
    | none => {}
    | some f => { firstBlockNumber := some f.block, incomingBlock := f.block, posted := [⟨f.target, none⟩] }
  net := (List.range S.members).filterMap fun i =>
    (if i = 0 then none else S.firstBlock i).map fun f => .ready i f.target
  lost := false

end handlers

/-- The messages: message `m` has `size m` blocks, and `text m b` is block `b` of it. -/
structure Messages (D : Type) where
  size : Nat → Nat
  text : Nat → Nat → D
  pos  : ∀ m, 0 < size m

inductive Step (S : Schedule) (M : Messages D) : State D → State D → Prop
  | start (st) : (st.node 0).active = false →
      Step S M st (start S (M.size (st.node 0).messageNumber) (M.text (st.node 0).messageNumber) st)
  | handle (st) (p : Packet D) (a b) : st.net = a ++ p :: b → Step S M st (handle S p { st with net := a ++ b })
  | lose (st) (p : Packet D) (a b) : st.net = a ++ p :: b → Step S M st { st with net := a ++ b, lost := true }

inductive Reachable (S : Schedule) (M : Messages D) : State D → Prop
  | init : Reachable S M (initial S)
  | step {st st'} : Reachable S M st → Step S M st st' → Reachable S M st'

/-! ### Loops -/

theorem seek_spec (p : Nat → Bool) (k s : Nat) :
    s ≤ seek p k s ∧ seek p k s ≤ s + k ∧ (∀ u, s ≤ u → u < seek p k s → p u = false) ∧
      (seek p k s < s + k → p (seek p k s) = true) := by
  induction k generalizing s with
  | zero => simp [seek]; intro u a b; omega
  | succ k ih =>
      unfold seek
      by_cases h : p s = true
      · simp [h]; intro u a b; omega
      · obtain ⟨a, b, c, d⟩ := ih (s + 1)
        simp only [h]
        refine ⟨by simp; omega, by simp; omega, fun u x y => ?_, fun x => by simp at x ⊢; exact d (by omega)⟩
        by_cases e : u = s
        · subst e; simpa using h
        · exact c u (by omega) (by simpa using y)

theorem seek_eq {p : Nat → Bool} {k s r : Nat} (h1 : s ≤ r) (h2 : r < s + k) (h3 : p r = true)
    (h4 : ∀ u, s ≤ u → u < r → p u = false) : seek p k s = r := by
  obtain ⟨a, b, c, d⟩ := seek_spec p k s
  apply Classical.byContradiction; intro e
  by_cases l : seek p k s < r
  · have := d (by omega); rw [h4 _ a l] at this; cases this
  · have := c r h1 (by omega); rw [h3] at this; cases this

@[simp] theorem upd_same {A : Type} (f : Nat → A) (i : Nat) (a : A) : upd f i a i = a := by simp [upd]
theorem upd_other {A : Type} (f : Nat → A) {i k : Nat} (a : A) (h : k ≠ i) : upd f i a k = f k := by simp [upd, h]

def count (p : Nat → Bool) : Nat → Nat
  | 0 => 0
  | n + 1 => count p n + if p n then 1 else 0

theorem count_le (p : Nat → Bool) (n : Nat) : count p n ≤ n := by
  induction n with
  | zero => exact Nat.le_refl _
  | succ n ih => unfold count; split <;> omega

theorem count_full (p : Nat → Bool) (n : Nat) : count p n = n ↔ ∀ b, b < n → p b = true := by
  induction n with
  | zero => simp [count]
  | succ n ih =>
      have := count_le p n
      unfold count
      constructor
      · intro h b hb
        split at h
        · next q =>
            by_cases e : b = n
            · rw [e, q]
            · exact ih.1 (by omega) b (by omega)
        · omega
      · intro h
        rw [ih.2 fun b hb => h b (by omega), h n (by omega)]; simp

theorem count_upd (p : Nat → Bool) (n b : Nat) (h : b < n) (hb : p b = false) :
    count (upd p b true) n = count p n + 1 := by
  induction n with
  | zero => omega
  | succ n ih =>
      unfold count
      by_cases e : b = n
      · have same : ∀ k, k ≤ n → count (upd p b true) k = count p k := by
          intro k hk
          induction k with
          | zero => rfl
          | succ k ik => unfold count; rw [ik (by omega), upd_other _ _ (by omega)]
        rw [same n (by omega), ← e, upd_same, hb]; simp
      · rw [ih (by omega), upd_other _ _ (fun x => e x.symm)]; omega

theorem count_false (n : Nat) : count (fun _ => false) n = 0 := by
  induction n with
  | zero => rfl
  | succ n ih => simp [count, ih]

/-! ### The invariant -/

section invariant
variable (S : Schedule) (M : Messages D)

/-- Member `j` has block `b` of message `m`, or had it. -/
def Arrived (st : State D) (j m b : Nat) : Prop :=
  m < (st.node j).messageNumber ∨ (m = (st.node j).messageNumber ∧ (st.node j).receivedBlocks b = true)

/-- Member `i` has carried out step `s` of message `m` as a sender. -/
def Started (st : State D) (i m s : Nat) : Prop :=
  m < (st.node i).messageNumber ∨ (m = (st.node i).messageNumber ∧ s < (st.node i).sendStep)

/-- The next block that `j` expects: block `b` from `k` in step `s`. -/
def Awaited (nd : Node D) (j s k b : Nat) : Prop :=
  S.incoming (M.size nd.messageNumber) j s = some ⟨k, b⟩ ∧ nd.receivedBlocks b = false ∧
    ∀ t i c, t < s → S.incoming (M.size nd.messageNumber) j t = some ⟨i, c⟩ → nd.receivedBlocks c = true

/-- The buffer posted for the first transfer from step `r` on. -/
def upcoming (B j r : Nat) : List Post :=
  match S.incoming B j (seek (isIn S B j) (S.totalSteps B - r) r) with
  | some t => [⟨t.target, some t.block⟩]
  | none => []

/-- The receiving side of member `j`. -/
inductive Receiving (j : Nat) (nd : Node D) : Prop
  | idle (f : Transfer) : nd.active = false → nd.receiveStep = 0 → S.firstBlock j = some f →
      nd.posted = [⟨f.target, none⟩] → nd.firstBlockNumber = some f.block → (∀ b, nd.receivedBlocks b = false) →
      Receiving j nd
  | waiting (k : Nat) : nd.active = true → 0 < nd.receiveStep →
      Awaited S M nd j nd.receiveStep k nd.incomingBlock →
      (∀ t i c, nd.receiveStep ≤ t → S.incoming (M.size nd.messageNumber) j t = some ⟨i, c⟩ → nd.receivedBlocks c = false) →
      nd.posted = ⟨k, some nd.incomingBlock⟩ :: upcoming S (M.size nd.messageNumber) j (nd.receiveStep + 1) →
      Receiving j nd
  | finished : nd.active = true → 0 < nd.receiveStep → (∀ b, b < M.size nd.messageNumber → nd.receivedBlocks b = true) →
      nd.posted = [] → Receiving j nd

structure NodeOk (i : Nat) (nd : Node D) : Prop where
  quiet  : nd.active = false → nd.sendStep = 0 ∧ nd.sending = false
  size   : nd.active = true → nd.numBlocks = M.size nd.messageNumber ∧ nd.sendStep ≤ S.totalSteps (M.size nd.messageNumber)
  recv   : 0 < i → Receiving S M i nd
  num    : 0 < i → nd.active = true → nd.numReceived = count nd.receivedBlocks (M.size nd.messageNumber) ∧
             ∃ b, nd.firstBlockNumber = some b ∧ nd.receivedBlocks b = true
  bound  : ∀ b, nd.receivedBlocks b = true → 0 < i ∧ b < M.size nd.messageNumber
  mem    : ∀ b, (i = 0 ∧ nd.active = true ∧ b < M.size nd.messageNumber) ∨ nd.receivedBlocks b = true →
             nd.block b = some (M.text nd.messageNumber b)
  root   : i = 0 → nd.firstBlockNumber = none
  out    : nd.delivered = (List.range nd.messageNumber).map fun m => (List.range (M.size m)).map fun b => some (M.text m b)

/-- Packets that carry member `j`'s right to receive its next block. -/
def about (j : Nat) : Packet D → Bool
  | .ready k _ => k == j
  | .data _ k _ _ _ => k == j
  | .sent _ => false
def isSent (i : Nat) : Packet D → Bool
  | .sent k => k == i
  | _ => false

/-- That right is in one place only: on its way to the sender, held there, or used, with
the block on its way back. -/
inductive Token (st : State D) (j : Nat) : Prop
  | granting (s k b) : Awaited S M (st.node j) j s k b → st.net.filter (about j) = [.ready j k] →
      (∀ i, (st.node i).receiversReady j = false) → ¬ Started st k (st.node j).messageNumber s → Token st j
  | held (s k b) : Awaited S M (st.node j) j s k b → st.net.filter (about j) = [] →
      (∀ i, (st.node i).receiversReady j = true ↔ i = k) → ¬ Started st k (st.node j).messageNumber s → Token st j
  | flying (s k b) : Awaited S M (st.node j) j s k b →
      st.net.filter (about j) = [.data k j (M.size (st.node j).messageNumber) b (some (M.text (st.node j).messageNumber b))] →
      (∀ i, (st.node i).receiversReady j = false) → Started st k (st.node j).messageNumber s → Token st j
  | complete : (st.node j).active = true → (∀ b, b < M.size (st.node j).messageNumber → (st.node j).receivedBlocks b = true) →
      st.net.filter (about j) = [] → (∀ i, (st.node i).receiversReady j = false) → Token st j
  | lost : st.lost = true → st.net.filter (about j) = [] → (∀ i, (st.node i).receiversReady j = false) → Token st j

inductive SendToken (st : State D) (i : Nat) : Prop
  | idle : (st.node i).sending = false → st.net.filter (isSent i) = [] → SendToken st i
  | busy : (st.node i).sending = true → (st.node i).active = true → st.net.filter (isSent i) = [.sent i] → SendToken st i
  | lost : st.lost = true → st.net.filter (isSent i) = [] → SendToken st i

def Packet.Ok (p : Packet D) : Prop :=
  match p with
  | .ready j i => 0 < j ∧ j < S.members ∧ i < S.members
  | .data i j _ _ _ => 0 < j ∧ j < S.members ∧ i < S.members
  | .sent i => i < S.members

/-- The number of messages that the root has started. -/
def begun (st : State D) : Nat := (st.node 0).messageNumber + if (st.node 0).active then 1 else 0

structure Core (st : State D) : Prop where
  node   : ∀ i, i < S.members → NodeOk S M i (st.node i)
  token  : ∀ j, 0 < j → j < S.members → Token S M st j
  send   : ∀ i, i < S.members → SendToken st i
  packet : ∀ p, p ∈ st.net → p.Ok S
  /-- What has arrived was sent. -/
  before : ∀ {m i s j b}, i < S.members → S.outgoing (M.size m) i s = some ⟨j, b⟩ → Arrived st j m b → Started st i m s
  /-- What was sent has arrived, or the receiver waits for it. -/
  after  : ∀ {m i s j b}, i < S.members → S.outgoing (M.size m) i s = some ⟨j, b⟩ → Started st i m s →
    Arrived st j m b ∨ (m = (st.node j).messageNumber ∧ Awaited S M (st.node j) j s i b ∧
      (st.lost = true ∨ ∃ t c x, Packet.data i j t c x ∈ st.net))
  root   : ∀ i, i < S.members → (st.node i).messageNumber ≤ begun st ∧
    ((st.node i).active = true → (st.node i).messageNumber < begun st)

/-- Member `i` has nothing to do until something arrives. -/
def Asleep (i : Nat) (nd : Node D) : Prop :=
  nd.active = true → nd.sending = false →
    (nd.sendStep = S.totalSteps nd.numBlocks ∧ 0 < i ∧ nd.numReceived ≠ nd.numBlocks) ∨
    ∃ t, S.outgoing nd.numBlocks i nd.sendStep = some t ∧
      ((0 < i ∧ nd.receivedBlocks t.block = false) ∨ nd.receiversReady t.target = false)

structure Inv (st : State D) : Prop where
  core   : Core S M st
  asleep : ∀ i, i < S.members → Asleep S i (st.node i)
end invariant

variable {S : Schedule} {M : Messages D}

@[simp] theorem set_same (st : State D) (i : Nat) (nd : Node D) : (st.set i nd).node i = nd := by simp [State.set]
theorem set_other (st : State D) {i k : Nat} (nd : Node D) (h : k ≠ i) : (st.set i nd).node k = st.node k := by
  simp [State.set, upd_other _ _ h]
@[simp] theorem set_net (st : State D) (i : Nat) (nd : Node D) : (st.set i nd).net = st.net := rfl
@[simp] theorem set_lost (st : State D) (i : Nat) (nd : Node D) : (st.set i nd).lost = st.lost := rfl
@[simp] theorem put_node (st : State D) (ps : List (Packet D)) : (st.put ps).node = st.node := rfl
@[simp] theorem put_net (st : State D) (ps : List (Packet D)) : (st.put ps).net = st.net ++ ps := rfl
@[simp] theorem put_lost (st : State D) (ps : List (Packet D)) : (st.put ps).lost = st.lost := rfl
@[simp] theorem set_set (st : State D) (i : Nat) (x y : Node D) : (st.set i x).set i y = st.set i y := by
  simp only [State.set]; congr 1; funext k; simp only [upd]; split <;> rfl
@[simp] theorem set_self (st : State D) (i : Nat) : st.set i (st.node i) = st := by
  have : upd st.node i (st.node i) = st.node := by funext k; simp only [upd]; split <;> simp_all
  simp only [State.set, this]

theorem Token.frame {st st' : State D} {j : Nat} (h : Token S M st j)
    (hm : (st'.node j).messageNumber = (st.node j).messageNumber)
    (hr : (st'.node j).receivedBlocks = (st.node j).receivedBlocks)
    (ha : (st'.node j).active = (st.node j).active)
    (hf : st'.net.filter (about j) = st.net.filter (about j))
    (hq : ∀ i, (st'.node i).receiversReady j = (st.node i).receiversReady j)
    (hs : ∀ s k b, S.incoming (M.size (st.node j).messageNumber) j s = some ⟨k, b⟩ →
      (Started st' k (st.node j).messageNumber s ↔ Started st k (st.node j).messageNumber s))
    (hl : st.lost = true → st'.lost = true) : Token S M st' j := by
  have aw : ∀ {s k b}, Awaited S M (st.node j) j s k b → Awaited S M (st'.node j) j s k b := by
    intro s k b; unfold Awaited; rw [hm, hr]; exact id
  cases h with
  | granting s k b h1 h2 h3 h4 =>
      exact .granting s k b (aw h1) (hf.trans h2) (fun i => (hq i).trans (h3 i)) (by rw [hm, hs s k b h1.1]; exact h4)
  | held s k b h1 h2 h3 h4 =>
      exact .held s k b (aw h1) (hf.trans h2) (fun i => by rw [hq i]; exact h3 i) (by rw [hm, hs s k b h1.1]; exact h4)
  | flying s k b h1 h2 h3 h4 =>
      exact .flying s k b (aw h1) (by rw [hf, h2, hm]) (fun i => (hq i).trans (h3 i)) (by rw [hm, hs s k b h1.1]; exact h4)
  | complete h1 h2 h3 h4 =>
      exact .complete (ha.trans h1) (by rw [hm, hr]; exact h2) (hf.trans h3) (fun i => (hq i).trans (h4 i))
  | lost h1 h2 h3 => exact .lost (hl h1) (hf.trans h2) (fun i => (hq i).trans (h3 i))

theorem SendToken.frame {st st' : State D} {i : Nat} (h : SendToken st i)
    (hn : (st'.node i).sending = (st.node i).sending) (ha : (st.node i).active = true → (st'.node i).active = true)
    (hf : st'.net.filter (isSent i) = st.net.filter (isSent i)) (hl : st.lost = true → st'.lost = true) : SendToken st' i := by
  cases h with
  | idle h1 h2 => exact .idle (hn.trans h1) (hf.trans h2)
  | busy h1 h2 h3 => exact .busy (hn.trans h1) (ha h2) (hf.trans h3)
  | lost h1 h2 => exact .lost (hl h1) (hf.trans h2)

/-- The sending side may change without affecting the receiving side. -/
theorem NodeOk.sendSide {i : Nat} {nd : Node D} (h : NodeOk S M i nd) (a : nd.active = true) (r : Nat → Bool) (b : Bool) {s : Nat}
    (hs : s ≤ S.totalSteps (M.size nd.messageNumber)) :
    NodeOk S M i { nd with sending := b, sendStep := s, receiversReady := r } where
  quiet := fun x => by rw [a] at x; cases x
  size := fun x => ⟨(h.size a).1, hs⟩
  recv := fun i0 => by
    cases h.recv i0 with
    | idle f h1 => rw [a] at h1; cases h1
    | waiting k h1 h2 h3 h4 h5 => exact .waiting k h1 h2 h3 h4 h5
    | finished h1 h2 h3 h4 => exact .finished h1 h2 h3 h4
  num := h.num
  bound := h.bound
  mem := h.mem
  root := h.root
  out := h.out

/-! ### send_next_block -/

/-- It first passes over steps in which the member sends nothing. -/
theorem pass_core (V : S.Valid) {st : State D} {i s : Nat} (C : Core S M st) (hi : i < S.members) (a : (st.node i).active = true)
    (q : st.net.filter (isSent i) = []) (lo : (st.node i).sendStep ≤ s) (hs : s ≤ S.totalSteps (M.size (st.node i).messageNumber))
    (skip : ∀ u, (st.node i).sendStep ≤ u → u < s → S.outgoing (M.size (st.node i).messageNumber) i u = none) :
    Core S M (st.set i { st.node i with sending := false, sendStep := s }) := by
  generalize e : st.set i { st.node i with sending := false, sendStep := s } = st'
  have same : ∀ k, (st'.node k).messageNumber = (st.node k).messageNumber ∧ (st'.node k).receivedBlocks = (st.node k).receivedBlocks ∧
      (st'.node k).active = (st.node k).active ∧ (st'.node k).receiversReady = (st.node k).receiversReady := by
    intro k; subst e
    by_cases h : k = i
    · subst h; simp
    · simp [set_other _ _ h]
  have started : ∀ {m k u t}, S.outgoing (M.size m) k u = some t → (Started st' k m u ↔ Started st k m u) := by
    intro m k u t h
    unfold Started; rw [(same k).1]
    by_cases hk : k = i
    · subst hk; subst e
      simp only [set_same]
      constructor
      · rintro (x | ⟨x, y⟩)
        · exact .inl x
        · refine .inr ⟨x, ?_⟩
          apply Classical.byContradiction; intro z
          rw [x, skip u (by omega) y] at h; cases h
      · rintro (x | ⟨x, y⟩)
        · exact .inl x
        · exact .inr ⟨x, by omega⟩
    · subst e; rw [set_other _ _ hk]
  have net : st'.net = st.net ∧ st'.lost = st.lost := by subst e; exact ⟨rfl, rfl⟩
  have aw : ∀ {j s k b}, Awaited S M (st'.node j) j s k b ↔ Awaited S M (st.node j) j s k b := by
    intro j s k b; unfold Awaited; rw [(same j).1, (same j).2.1]
  constructor
  · intro k hk
    by_cases h : k = i
    · subst h; subst e; rw [set_same]
      exact (C.node k hk).sendSide a _ _ hs
    · subst e; rw [set_other _ _ h]; exact C.node k hk
  · intro j j0 hj
    refine (C.token j j0 hj).frame (same j).1 (same j).2.1 (same j).2.2.1 (by rw [net.1]) (fun k => by rw [(same k).2.2.2]) ?_ (by rw [net.2]; exact id)
    intro s k b h
    exact started (V.expected (M.pos _) hj h).2.2.2.2.2
  · intro k hk
    by_cases h : k = i
    · subst h; subst e; exact .idle (by simp) (by simpa using q)
    · refine (C.send k hk).frame ?_ (by rw [(same k).2.2.1]; exact id) (by rw [net.1]) (by rw [net.2]; exact id)
      subst e; rw [set_other _ _ h]
  · intro p hp; rw [net.1] at hp; exact C.packet p hp
  · intro m k s j b hk h ar
    rw [started h]
    refine C.before hk h ?_
    unfold Arrived at *; rwa [(same j).1, (same j).2.1] at ar
  · intro m k s j b hk h sd
    rw [started h] at sd
    have := C.after hk h sd
    unfold Arrived at *
    rwa [(same j).1, (same j).2.1, aw, net.1, net.2]
  · intro k hk
    have := C.root k hk
    unfold begun at *
    rwa [(same k).1, (same k).2.2.1, (same 0).1, (same 0).2.2.1]

/-- Then it sends the next block, if it has the block and the receiver is ready. -/
theorem emit_core (V : S.Valid) {st : State D} {i : Nat} {t : Transfer} (C : Core S M st) (hi : i < S.members)
    (a : (st.node i).active = true) (q : st.net.filter (isSent i) = [])
    (ht : S.outgoing (M.size (st.node i).messageNumber) i (st.node i).sendStep = some t)
    (has : i = 0 ∨ (st.node i).receivedBlocks t.block = true) (rdy : (st.node i).receiversReady t.target = true) :
    Core S M ((st.set i { st.node i with receiversReady := upd (st.node i).receiversReady t.target false, sending := true,
                                         sendStep := (st.node i).sendStep + 1 }).put
      [.data i t.target (st.node i).numBlocks t.block ((st.node i).block t.block), .sent i]) := by
  obtain ⟨j, b⟩ := t
  simp only at has rdy ⊢
  generalize e : State.put _ _ = st'
  have hB := M.pos (st.node i).messageNumber
  obtain ⟨hj, hb, hT, _, hin⟩ := V.sent hB hi ht
  have j0 := (V.expected hB hj hin).1
  have mem : (st.node i).block b = some (M.text (st.node i).messageNumber b) := by
    apply (C.node i hi).mem
    rcases has with h | h
    · exact .inl ⟨h, a, hb⟩
    · exact .inr h
  have nb := ((C.node i hi).size a).1
  have same : ∀ k, (st'.node k).messageNumber = (st.node k).messageNumber ∧ (st'.node k).receivedBlocks = (st.node k).receivedBlocks ∧
      (st'.node k).active = (st.node k).active := by
    intro k; subst e
    by_cases h : k = i
    · subst h; simp
    · simp [set_other _ _ h]
  have ready : ∀ k l, (k = i ∧ l = j) ∨ (st'.node k).receiversReady l = (st.node k).receiversReady l := by
    intro k l; subst e
    by_cases h : k = i
    · subst h
      by_cases h' : l = j
      · exact .inl ⟨rfl, h'⟩
      · right; simp [upd_other _ _ h']
    · right; simp [set_other _ _ h]
  have net : st'.net = st.net ++ [.data i j (M.size (st.node i).messageNumber) b (some (M.text (st.node i).messageNumber b)), .sent i] ∧
      st'.lost = st.lost := by subst e; simp [mem, nb]
  have started : ∀ {m k u}, Started st' k m u ↔ Started st k m u ∨ (k = i ∧ m = (st.node i).messageNumber ∧ u = (st.node i).sendStep) := by
    intro m k u
    unfold Started; rw [(same k).1]
    by_cases hk : k = i
    · subst hk; subst e; simp only [put_node, set_same, true_and]; omega
    · subst e; simp only [put_node, set_other _ _ hk, hk, false_and, or_false]
  have aw : ∀ {j s k b}, Awaited S M (st'.node j) j s k b ↔ Awaited S M (st.node j) j s k b := by
    intro j s k b; unfold Awaited; rw [(same j).1, (same j).2.1]
  -- The receiver waits for exactly this block.
  have key : (st.node j).messageNumber = (st.node i).messageNumber ∧ Awaited S M (st.node j) j (st.node i).sendStep i b ∧
      st.net.filter (about j) = [] ∧ ∀ k, (st.node k).receiversReady j = true ↔ k = i := by
    have un : ¬ Started st i (st.node i).messageNumber (st.node i).sendStep := by unfold Started; omega
    have nar : ¬ Arrived st j (st.node i).messageNumber b := fun h => un (C.before hi ht h)
    cases C.token j j0 hj with
    | granting s k c h1 h2 h3 h4 => rw [h3 i] at rdy; cases rdy
    | flying s k c h1 h2 h3 h4 => rw [h3 i] at rdy; cases rdy
    | complete h1 h2 h3 h4 => rw [h4 i] at rdy; cases rdy
    | lost h1 h2 h3 => rw [h3 i] at rdy; cases rdy
    | held s k c h1 h2 h3 h4 =>
        obtain rfl := (h3 i).1 rdy
        have out := (V.expected (M.pos _) hj h1.1).2.2.2.2.2
        unfold Started at h4; unfold Arrived at nar
        have mm : (st.node j).messageNumber = (st.node i).messageNumber := by omega
        have ns : (st.node j).receivedBlocks b = false := by
          apply Classical.byContradiction; intro x; exact nar (.inr ⟨mm.symm, by simpa using x⟩)
        have le : ¬ (st.node i).sendStep < s := by
          intro l
          have := h1.2.2 _ i b l (by rw [mm]; exact hin)
          rw [ns] at this; cases this
        have se : s = (st.node i).sendStep := by omega
        subst se
        have := h1.1; rw [mm, hin] at this
        simp only [Option.some.injEq, Transfer.mk.injEq, true_and] at this
        subst this
        exact ⟨mm, h1, h2, h3⟩
  obtain ⟨mm, wait, empty, only⟩ := key
  have filt : ∀ k, st'.net.filter (about k) = st.net.filter (about k) ++
      (if k = j then [.data i j (M.size (st.node i).messageNumber) b (some (M.text (st.node i).messageNumber b))] else []) := by
    intro k; rw [net.1, List.filter_append]
    by_cases h : k = j
    · subst h; simp [about]
    · have : ¬ j = k := fun x => h x.symm
      simp [about, h, this]
  constructor
  · intro k hk
    by_cases h : k = i
    · subst h; subst e; rw [put_node, set_same]
      exact (C.node k hk).sendSide a _ _ (by omega)
    · subst e; rw [put_node, set_other _ _ h]; exact C.node k hk
  · intro l l0 hl
    by_cases h : l = j
    · subst h
      refine .flying _ i b (aw.2 wait) (by rw [filt, empty, (same l).1, mm]; simp) (fun k => ?_) (started.2 (.inr ⟨rfl, ?_, rfl⟩))
      · by_cases hk : k = i
        · subst hk; subst e; simp
        · rcases ready k l with x | x
          · exact absurd x.1 hk
          · rw [x]
            apply Classical.byContradiction; intro y
            exact hk ((only k).1 (by simpa using y))
      · rw [(same l).1, mm]
    · refine (C.token l l0 hl).frame (same l).1 (same l).2.1 (same l).2.2 (by rw [filt]; simp [h]) (fun k => ?_) ?_ (by rw [net.2]; exact id)
      · rcases ready k l with x | x
        · exact absurd x.2 h
        · exact x
      · intro s k c hs
        rw [started]
        constructor
        · rintro (x | ⟨rfl, x, rfl⟩)
          · exact x
          · have := (V.expected (M.pos _) hl hs).2.2.2.2.2
            rw [x, ht] at this
            simp only [Option.some.injEq, Transfer.mk.injEq] at this
            exact absurd this.1.symm h
        · exact .inl
  · intro k hk
    by_cases h : k = i
    · subst h
      refine .busy (by subst e; simp) (by rw [(same k).2.2]; exact a) ?_
      rw [net.1, List.filter_append, q]; simp [isSent]
    · refine (C.send k hk).frame (by subst e; simp [set_other _ _ h]) (by rw [(same k).2.2]; exact id) ?_ (by rw [net.2]; exact id)
      have : ¬ i = k := fun x => h x.symm
      rw [net.1, List.filter_append]; simp [isSent, this]
  · intro p hp
    rw [net.1] at hp
    simp only [List.mem_append, List.mem_cons, List.not_mem_nil, or_false] at hp
    rcases hp with h | h | h
    · exact C.packet p h
    · subst h; exact ⟨j0, hj, hi⟩
    · subst h; exact hi
  · intro m k s l c hk h ar
    rw [started]; left
    refine C.before hk h ?_
    unfold Arrived at *; rwa [(same l).1, (same l).2.1] at ar
  · intro m k s l c hk h sd
    rw [started] at sd
    unfold Arrived
    rw [(same l).1, (same l).2.1, aw, net.1, net.2]
    rcases sd with sd | ⟨rfl, rfl, rfl⟩
    · rcases C.after hk h sd with x | ⟨x, y, z⟩
      · exact .inl x
      · refine .inr ⟨x, y, z.imp id ?_⟩
        rintro ⟨t, c, x, hx⟩; exact ⟨t, c, x, List.mem_append_left _ hx⟩
    · rw [ht] at h
      simp only [Option.some.injEq, Transfer.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      exact .inr ⟨mm.symm, wait, .inr ⟨_, _, _, List.mem_append_right _ (List.mem_cons_self ..)⟩⟩
  · intro k hk
    have := C.root k hk
    unfold begun at *
    rwa [(same k).1, (same k).2.2, (same 0).1, (same 0).2.2]

/-- After `send_next_block`: the member is sending, or has sent everything, or waits. -/
def Tried (S : Schedule) (i : Nat) (nd : Node D) : Prop :=
  nd.sending = false → nd.sendStep = S.totalSteps nd.numBlocks ∨
    ∃ t, S.outgoing nd.numBlocks i nd.sendStep = some t ∧
      ((0 < i ∧ nd.receivedBlocks t.block = false) ∨ nd.receiversReady t.target = false)

theorem sendNext_core (V : S.Valid) {st : State D} {i : Nat} (C : Core S M (st.set i { st.node i with sending := false }))
    (hi : i < S.members) (a : (st.node i).active = true) (q : st.net.filter (isSent i) = []) :
    Core S M (sendNext S i st) ∧ Tried S i ((sendNext S i st).node i) ∧ (∀ k, k ≠ i → (sendNext S i st).node k = st.node k) ∧
      ((sendNext S i st).node i).active = true ∧ (sendNext S i st).lost = st.lost ∧
      ((sendNext S i st).node i).messageNumber = (st.node i).messageNumber ∧
      ((sendNext S i st).node i).numReceived = (st.node i).numReceived ∧
      ((sendNext S i st).node i).numBlocks = (st.node i).numBlocks ∧
      (((sendNext S i st).node i).sending = false → ((sendNext S i st).node i).sendStep = S.totalSteps (st.node i).numBlocks →
        ∀ u, (st.node i).sendStep ≤ u → u < S.totalSteps (st.node i).numBlocks → S.outgoing (st.node i).numBlocks i u = none) := by
  have ok := C.node i hi
  rw [set_same] at ok
  obtain ⟨nb, le⟩ := ok.size a
  simp only at nb le
  obtain ⟨s1, s2, s3, s4⟩ := seek_spec (isOut S (st.node i).numBlocks i) (S.totalSteps (st.node i).numBlocks - (st.node i).sendStep) (st.node i).sendStep
  unfold sendNext
  simp only []
  generalize seek (isOut S (st.node i).numBlocks i) (S.totalSteps (st.node i).numBlocks - (st.node i).sendStep) (st.node i).sendStep = s at *
  have skipped : s = S.totalSteps (st.node i).numBlocks →
      ∀ u, (st.node i).sendStep ≤ u → u < S.totalSteps (st.node i).numBlocks → S.outgoing (st.node i).numBlocks i u = none := by
    intro e u h1 h2
    have := s3 u h1 (by omega)
    unfold isOut at this; simpa using this
  rw [nb] at s2 s3 s4
  have P := pass_core (s := s) V C hi (by simpa using a) (by simpa using q) (by simpa using s1) (by simp; omega) (by
    intro u h1 h2
    simp only [set_same] at h1 h2 ⊢
    have := s3 u h1 h2
    unfold isOut at this; simpa using this)
  simp only [set_same, set_set] at P
  split
  · next h =>
      refine ⟨P, ?_, fun k hk => set_other _ _ hk, by simpa using a, rfl, by simp, by simp, by simp, by simpa using skipped⟩
      intro _; left
      simp only [set_same]
      apply Classical.byContradiction; intro x
      have := s4 (by rw [nb] at x; omega)
      unfold isOut at this; rw [← nb, h] at this; cases this
  · next t h =>
      split
      · next c =>
          refine ⟨P, ?_, fun k hk => set_other _ _ hk, by simpa using a, rfl, by simp, by simp, by simp, by simpa using skipped⟩
          intro _; right; simp only [set_same]; exact ⟨t, h, .inl c⟩
      · next c =>
          split
          · next c' =>
              refine ⟨P, ?_, fun k hk => set_other _ _ hk, by simpa using a, rfl, by simp, by simp, by simp, by simpa using skipped⟩
              intro _; right; simp only [set_same]; exact ⟨t, h, .inr c'⟩
          · next c' =>
              have E := emit_core (t := t) V P hi (by simpa using a) (by simpa using q) (by simpa [← nb] using h)
                (by simp only [set_same]
                    by_cases i0 : i = 0
                    · exact .inl i0
                    · right; apply Classical.byContradiction; intro x; exact c ⟨by omega, by simpa using x⟩)
                (by simpa using c')
              simp only [set_same, set_set] at E
              refine ⟨E, ?_, fun k hk => by simp [set_other _ _ hk], by simpa using a, rfl, by simp, by simp, by simp, by simp⟩
              intro x; simp at x

theorem Awaited.unique {nd : Node D} {j s k b t i c : Nat} (h : Awaited S M nd j s k b) (h' : Awaited S M nd j t i c) :
    s = t ∧ k = i ∧ b = c := by
  have : s = t := by
    apply Classical.byContradiction; intro e
    by_cases l : s < t
    · have := h'.2.2 s k b l h.1; rw [h.2.1] at this; cases this
    · have := h.2.2 t i c (by omega) h'.1; rw [h'.2.1] at this; cases this
  subst this
  have := h.1; rw [h'.1] at this
  simp only [Option.some.injEq, Transfer.mk.injEq] at this
  exact ⟨rfl, this.1.symm, this.2.symm⟩

theorem filter_split {A : Type} {p : A → Bool} {a b l : List A} {x : A} (h : (a ++ x :: b).filter p = l) :
    (p x = false → (a ++ b).filter p = l) ∧
    (∀ y, l = [y] → p x = true → x = y ∧ (a ++ b).filter p = []) ∧ (l = [] → p x = false) := by
  rw [List.filter_append, List.filter_cons] at h
  refine ⟨fun q => ?_, fun y e q => ?_, fun e => ?_⟩
  · rw [List.filter_append, ← h]; simp [q]
  · subst e
    simp only [q, ite_true] at h
    cases ha : a.filter p with
    | nil => rw [ha] at h; simp at h; rw [List.filter_append, ha]; exact ⟨h.1, by simpa using h.2⟩
    | cons z zs => rw [ha] at h; simp at h
  · subst e
    cases hx : p x with
    | false => rfl
    | true => simp [hx] at h

/-- A block that is on its way is the one that its receiver waits for. -/
theorem arrival {st : State D} {i j total c : Nat} {x : Option D} {a b : List (Packet D)} (C : Core S M st)
    (hn : st.net = a ++ .data i j total c x :: b) :
    0 < j ∧ j < S.members ∧ total = M.size (st.node j).messageNumber ∧ x = some (M.text (st.node j).messageNumber c) ∧
      (a ++ b).filter (about j) = [] ∧ (∀ k, (st.node k).receiversReady j = false) ∧
      ∃ s, Awaited S M (st.node j) j s i c ∧ Started st i (st.node j).messageNumber s := by
  obtain ⟨j0, hj, hi⟩ := C.packet _ (by rw [hn]; simp : Packet.data i j total c x ∈ st.net)
  refine ⟨j0, hj, ?_⟩
  have me : about j (Packet.data i j total c x) = true := by simp [about]
  cases C.token j j0 hj with
  | granting s k d h1 h2 h3 h4 =>
      rw [hn] at h2; have := (filter_split h2).2.1 _ rfl me; cases this.1
  | held s k d h1 h2 h3 h4 => rw [hn] at h2; have := (filter_split h2).2.2 rfl; rw [me] at this; cases this
  | complete h1 h2 h3 h4 => rw [hn] at h3; have := (filter_split h3).2.2 rfl; rw [me] at this; cases this
  | lost h1 h2 h3 => rw [hn] at h2; have := (filter_split h2).2.2 rfl; rw [me] at this; cases this
  | flying s k d h1 h2 h3 h4 =>
      rw [hn] at h2
      obtain ⟨e, f⟩ := (filter_split h2).2.1 _ rfl me
      cases e
      exact ⟨rfl, rfl, f, h3, s, h1, h4⟩

/-- The effect of a block's arrival on everyone, given its effect on the receiver. -/
theorem receive_core (V : S.Valid) {st st' : State D} {i j total c : Nat} {x : Option D} {a b : List (Packet D)}
    {nd : Node D} (C : Core S M st) (hn : st.net = a ++ .data i j total c x :: b) (node : st'.node = upd st.node j nd)
    (hm : nd.messageNumber = (st.node j).messageNumber) (ha : nd.active = true) (hs : nd.sending = (st.node j).sending)
    (hp : nd.sendStep = (st.node j).sendStep) (hq : nd.receiversReady = (st.node j).receiversReady)
    (hr : nd.receivedBlocks = upd (st.node j).receivedBlocks c true)
    (hl : st'.lost = st.lost)
    (next : (∃ s k d, Awaited S M nd j s k d ∧ st'.net = a ++ b ++ [.ready j k]) ∨
            ((∀ d, d < M.size nd.messageNumber → nd.receivedBlocks d = true) ∧ st'.net = a ++ b))
    (ok : NodeOk S M j nd) :
    Core S M st' := by
  obtain ⟨j0, hj, _, _, f1, f2, s, aw, sd⟩ := arrival C hn
  have hi : i < S.members := (V.expected (M.pos _) hj aw.1).2.1
  have me : st'.node j = nd := by rw [node]; simp
  have other : ∀ k, k ≠ j → st'.node k = st.node k := fun k h => by rw [node, upd_other _ _ h]
  have num : ∀ k, (st'.node k).messageNumber = (st.node k).messageNumber := by
    intro k; by_cases h : k = j
    · subst h; rw [me, hm]
    · rw [other k h]
  have started : ∀ {k m u}, Started st' k m u ↔ Started st k m u := by
    intro k m u; unfold Started; rw [num]
    by_cases h : k = j
    · subst h; rw [me, hp]
    · rw [other k h]
  have ready : ∀ k, (st'.node k).receiversReady = (st.node k).receiversReady := by
    intro k; by_cases h : k = j
    · subst h; rw [me, hq]
    · rw [other k h]
  have old : ∀ l, l ≠ j → (a ++ b).filter (about l) = st.net.filter (about l) := by
    intro l h
    have ne : ¬ j = l := fun e => h e.symm
    rw [hn]; exact (filter_split rfl).1 (by simp [about, ne])
  have filt : ∀ l, l ≠ j → st'.net.filter (about l) = st.net.filter (about l) := by
    intro l h
    have ne : ¬ j = l := fun e => h e.symm
    rcases next with ⟨_, k, _, _, e⟩ | ⟨_, e⟩
    · rw [e, List.filter_append, old l h]; simp [about, ne]
    · rw [e, old l h]
  have sents : ∀ l, st'.net.filter (isSent l) = st.net.filter (isSent l) := by
    intro l
    have : (a ++ b).filter (isSent l) = st.net.filter (isSent l) := by rw [hn]; exact (filter_split rfl).1 rfl
    rcases next with ⟨_, k, _, _, e⟩ | ⟨_, e⟩
    · rw [e, List.filter_append, this]; simp [isSent]
    · rw [e, this]
  have arr : ∀ {l m d}, Arrived st' l m d ↔ Arrived st l m d ∨ (l = j ∧ m = (st.node j).messageNumber ∧ d = c) := by
    intro l m d; unfold Arrived; rw [num]
    by_cases h : l = j
    · subst h; rw [me, hr]
      by_cases e : d = c
      · subst e; simp; omega
      · rw [upd_other _ _ e]; simp [e]
    · rw [other l h]; simp [h]
  constructor
  · intro k hk
    by_cases h : k = j
    · subst h; rw [me]; exact ok
    · rw [other k h]; exact C.node k hk
  · intro l l0 hl'
    by_cases h : l = j
    · subst h
      have rd : ∀ k, (st'.node k).receiversReady l = false := fun k => by rw [ready]; exact f2 k
      rcases next with ⟨s', k, d, aw', e⟩ | ⟨full, e⟩
      · refine .granting s' k d (by rw [me]; exact aw') (by rw [e, List.filter_append, f1]; simp [about]) rd ?_
        rw [started, num]
        have ex := V.expected (M.pos _) hl' aw'.1
        intro g
        have nr := aw'.2.1; rw [hr] at nr
        have dc : d ≠ c := by intro z; rw [z, upd_same] at nr; cases nr
        rw [upd_other _ _ dc] at nr
        have out := ex.2.2.2.2.2; rw [hm] at out
        rcases C.after ex.2.1 out g with y | ⟨_, y, _⟩
        · unfold Arrived at y; rw [nr] at y; simp at y
        · exact dc (y.unique aw).2.2
      · exact .complete (by rw [me]; exact ha) (by rw [me]; exact full) (by rw [e]; exact f1) rd
    · refine (C.token l l0 hl').frame (num l) (by rw [other l h]) (by rw [other l h]) (filt l h) (fun k => by rw [ready]) ?_ (by rw [hl]; exact id)
      intro _ _ _ _; exact started
  · intro k hk
    refine (C.send k hk).frame ?_ ?_ (sents k) (by rw [hl]; exact id)
    · by_cases h : k = j
      · subst h; rw [me, hs]
      · rw [other k h]
    · by_cases h : k = j
      · subst h; rw [me]; exact fun _ => ha
      · rw [other k h]; exact id
  · intro p hp'
    have sub : ∀ p, p ∈ a ++ b → p ∈ st.net := by
      intro p h; rw [hn]; simp only [List.mem_append, List.mem_cons] at h ⊢
      rcases h with h | h
      · exact .inl h
      · exact .inr (.inr h)
    rcases next with ⟨s', k, d, aw', e⟩ | ⟨_, e⟩
    · rw [e] at hp'
      rcases List.mem_append.1 hp' with h | h
      · exact C.packet p (sub p h)
      · simp only [List.mem_cons, List.not_mem_nil, or_false] at h; subst h
        exact ⟨j0, hj, (V.expected (M.pos _) hj aw'.1).2.1⟩
    · rw [e] at hp'; exact C.packet p (sub p hp')
  · intro m k u l d hk h ar
    rw [started]
    rcases arr.1 ar with y | ⟨rfl, rfl, rfl⟩
    · exact C.before hk h y
    · have g := (V.sent (M.pos _) hk h).2.2.2.2
      obtain rfl := V.once (M.pos _) hj g aw.1
      have := aw.1; rw [g] at this
      simp only [Option.some.injEq, Transfer.mk.injEq, and_true] at this
      subst this; exact sd
  · intro m k u l d hk h g
    rw [started] at g
    rw [arr]
    rcases C.after hk h g with y | ⟨y, y', y''⟩
    · exact .inl (.inl y)
    · by_cases e : l = j
      · subst e; exact .inl (.inr ⟨rfl, y, (y'.unique aw).2.2⟩)
      · right
        rw [num, other l e, hl]
        refine ⟨y, y', y''.imp id ?_⟩
        rintro ⟨t, c', x', hx⟩
        have hx : Packet.data k l t c' x' ∈ a ++ b := by
          rw [hn] at hx; simp only [List.mem_append, List.mem_cons] at hx ⊢
          rcases hx with hx | hx | hx
          · exact .inl hx
          · simp only [Packet.data.injEq] at hx; exact absurd hx.2.1 e
          · exact .inr hx
        refine ⟨t, c', x', ?_⟩
        rcases next with ⟨_, _, _, _, e⟩ | ⟨_, e⟩ <;> rw [e]
        · exact List.mem_append_left _ hx
        · exact hx
  · intro k hk
    have beg : begun st' = begun st := by unfold begun; rw [other 0 (by omega)]
    rw [beg, num]
    refine ⟨(C.root k hk).1, fun h => ?_⟩
    by_cases e : k = j
    · subst e
      have r := C.root i hi
      rcases sd with y | ⟨y, y'⟩
      · omega
      · rw [y]; apply r.2
        apply Classical.byContradiction; intro z
        have := ((C.node i hi).quiet (by simpa using z)).1; omega
    · rw [other k e] at h; exact (C.root k hk).2 h

theorem upcoming_post (_V : S.Valid) {B j r : Nat} {nd : Node D} (hB : 0 < B) (_hj : j < S.members) (nb : nd.numBlocks = B)
    (h : ∀ u k d, r < u → S.incoming B j u = some ⟨k, d⟩ → nd.firstBlockNumber ≠ some d) :
    nd.postAfter S j r = { nd with posted := nd.posted ++ upcoming S B j (r + 1) } := by
  subst nb
  obtain ⟨s1, _, _, _⟩ := seek_spec (isIn S nd.numBlocks j) (S.totalSteps nd.numBlocks - (r + 1)) (r + 1)
  unfold Node.postAfter upcoming
  simp only []
  split
  · next t e =>
      unfold Node.post
      rw [ite_eq_right (h _ t.target t.block (by omega) e)]
  · next e => simp

/-- What receive_block does before it calls send_next_block. -/
theorem arrive_core (V : S.Valid) {st : State D} {i j total c : Nat} {x : Option D} {a b : List (Packet D)} (C : Core S M st)
    (hn : st.net = a ++ .data i j total c x :: b) :
    Core S M (arrive S j i total x { st with net := a ++ b }) ∧
    (∀ k, k ≠ j → (arrive S j i total x { st with net := a ++ b }).node k = st.node k) ∧
    ((arrive S j i total x { st with net := a ++ b }).node j).active = true ∧
    ((arrive S j i total x { st with net := a ++ b }).node j).sending = (st.node j).sending ∧
    ((arrive S j i total x { st with net := a ++ b }).node j).messageNumber = (st.node j).messageNumber ∧
    (arrive S j i total x { st with net := a ++ b }).lost = st.lost ∧
    -- the assertions
    (takePost i (st.node j).posted).isSome = true ∧
    ((st.node j).receiveStep = 0 → ∃ f, S.firstBlock j = some f ∧ min f.block (total - 1) = c) ∧
    ((st.node j).receiveStep ≠ 0 → (st.node j).incomingBlock = c) := by
  obtain ⟨j0, hj, ht, hx, f1, f2, s, aw, sd⟩ := arrival C hn
  have ok := C.node j hj
  have hB := M.pos (st.node j).messageNumber
  obtain ⟨_, hi, hc, hT, _, _⟩ := V.expected hB hj aw.1

  subst ht
  generalize hBB : M.size (st.node j).messageNumber = B at *
  cases ok.recv j0 with
  | finished h1 h2 h3 h4 => have := h3 c (by rw [hBB]; exact hc); rw [aw.2.1] at this; cases this
  | idle f h1 h2 h3 h4 h5 h6 =>
      obtain ⟨f', e, h⟩ := V.first j0 hj
      rw [h3] at e; cases e
      obtain ⟨s0, before, at0⟩ := h B hB
      have : s0 = s := by
        apply Classical.byContradiction; intro e
        have aw1 := aw.1; rw [hBB] at aw1
        by_cases l : s < s0
        · rw [before s l] at aw1; cases aw1
        · have := aw.2.2 s0 _ _ (by omega) (by rw [hBB]; exact at0); rw [h6] at this; cases this
      subst this
      have aw1 := aw.1; rw [hBB, at0] at aw1
      simp only [Option.some.injEq, Transfer.mk.injEq] at aw1
      obtain ⟨rfl, hcc⟩ := aw1
      rw [hcc] at at0
      have tp : takePost f.target (st.node j).posted = some (none, []) := by rw [h4]; simp [takePost]
      obtain ⟨r1, r2, r3, r4⟩ := seek_spec (fun u => match S.incoming B j u with | some t => t.block != c | none => false) (S.totalSteps B) 0
      have rcv : (fun d => d == c) = upd (st.node j).receivedBlocks c true := by
        funext d; unfold upd; split
        · next e => simp [e]
        · next e => simp [e, h6]
      have cnt : 1 = count (fun d => d == c) B := by
        have z : (st.node j).receivedBlocks = fun _ => false := by funext d; exact h6 d
        rw [rcv, z, count_upd _ _ _ hc rfl, count_false]
      have quiet := ok.quiet h1
      unfold arrive
      simp only [tp, Node.store, h2, ite_true, h3, hcc]
      generalize seek (fun u => match S.incoming B j u with | some t => t.block != c | none => false) (S.totalSteps B) 0 = r at *
      have before' : ∀ u k d, u < r → S.incoming B j u = some ⟨k, d⟩ → d = c := by
        intro u k d hu e
        have := r3 u (by omega) hu
        simp only [e] at this; simpa using this
      have pos : 0 < r := by
        apply Classical.byContradiction; intro z
        have z : r = 0 := by omega
        have := r4 (by omega)
        rw [z] at this
        by_cases y : s0 = 0
        · rw [← y, at0] at this; simp at this
        · rw [before 0 (by omega)] at this; simp at this
      split
      · next e =>
          have full : ∀ d, d < B → (d == c) = true := by
            intro d hd
            obtain ⟨u, k, hu⟩ := V.every j0 hj hd
            have uT := (V.expected hB hj hu).2.2.2.1
            have : r = S.totalSteps B := by
              apply Classical.byContradiction; intro y
              have := r4 (by omega); rw [e] at this; cases this
            simp [before' u k d (by omega) hu]
          refine ⟨receive_core V C hn rfl rfl rfl rfl rfl rfl rcv rfl (.inr ⟨by simpa only [hBB] using full, rfl⟩) ?_,
            fun k hk => set_other _ _ hk, by simp, by simp, by simp, rfl, by simp, fun _ => ⟨f, rfl, hcc⟩, fun y => absurd rfl y⟩
          exact {
            quiet := fun y => by cases y
            size := fun _ => ⟨hBB.symm, by simp only []; omega⟩
            recv := fun _ => .finished rfl pos (by simpa only [hBB] using full) rfl
            num := fun _ _ => ⟨by simpa only [hBB] using cnt, c, rfl, by simp⟩
            bound := fun d hd => ⟨j0, by simp only [hBB]; simp at hd; omega⟩
            mem := fun d hd => by
              rcases hd with hd | hd
              · omega
              · simp at hd; subst hd; simp [Node.block, hx]
            root := fun y => by omega
            out := ok.out }
      · next t e =>
          have rT := (V.expected hB hj (b := t.block) (i := t.target) e).2.2.2.1
          have ne : t.block ≠ c := by have := r4 (by omega); rw [e] at this; simpa using this
          have sr : s0 < r := by
            apply Classical.byContradiction; intro y
            by_cases z : s0 = r
            · rw [← z, at0] at e; cases e; exact ne rfl
            · rw [before r (by omega)] at e; cases e
          have later : ∀ u k d, r ≤ u → S.incoming B j u = some ⟨k, d⟩ → d ≠ c := by
            intro u k d hu e' z
            rw [z] at e'
            have := V.once hB hj e' at0; omega
          have up := upcoming_post (D := D) V (B := B) (j := j) (r := r)
            (nd := { ({ st.node j with posted := [], firstBlockBuffer := x, numBlocks := B, firstBlockNumber := some c, active := true, numReceived := 1, receivedBlocks := fun d => d == c, receiveStep := r } : Node D).post t with incomingBlock := t.block })
            hB hj rfl (fun u k d hu e' y => later u k d (by omega) e' (Option.some.inj y).symm)
          rw [up]
          have np : some c ≠ some t.block := fun y => ne (Option.some.inj y).symm
          simp only [Node.post, ite_eq_right np, List.nil_append]
          have wait : ∀ nd : Node D, nd.messageNumber = (st.node j).messageNumber → nd.receivedBlocks = (fun d => d == c) →
              Awaited S M nd j r t.target t.block := by
            intro nd e1 e2
            unfold Awaited; rw [e1, e2, hBB]
            exact ⟨e, by simpa using ne, fun u k d hu e' => by simp [before' u k d hu e']⟩
          refine ⟨receive_core V C hn rfl rfl rfl rfl rfl rfl rcv rfl (.inl ⟨r, t.target, t.block, wait _ rfl rfl, rfl⟩) ?_,
            fun k hk => set_other _ _ hk, by simp, by simp, by simp, rfl, by simp, fun _ => ⟨f, rfl, hcc⟩, fun y => absurd rfl y⟩
          exact {
            quiet := fun y => by cases y
            size := fun _ => ⟨hBB.symm, by simp only []; omega⟩
            recv := fun _ => .waiting t.target rfl pos (wait _ rfl rfl)
              (fun u k d hu e' => by simp only [hBB] at e'; simpa using later u k d hu e') (by simp only [hBB]; rfl)
            num := fun _ _ => ⟨by simpa only [hBB] using cnt, c, rfl, by simp⟩
            bound := fun d hd => ⟨j0, by simp only [hBB]; simp at hd; omega⟩
            mem := fun d hd => by
              rcases hd with hd | hd
              · omega
              · simp at hd; subst hd; simp [Node.block, hx]
            root := fun y => by omega
            out := ok.out }
  | waiting k h1 h2 h3 h4 h5 =>
      obtain ⟨es, rfl, ec⟩ := h3.unique aw
      obtain ⟨num, b0, fb, rb⟩ := ok.num j0 h1
      obtain ⟨nb, le⟩ := ok.size h1
      rw [hBB] at nb num le
      have cb : some b0 ≠ some c := by
        intro y; have y := Option.some.inj y
        have := aw.2.1; rw [← y, rb] at this; cases this
      have tp : takePost k (st.node j).posted = some (some c, upcoming S B j ((st.node j).receiveStep + 1)) := by
        rw [h5, ec, hBB]; simp [takePost]
      have rs : (st.node j).receiveStep ≠ 0 := by omega
      obtain ⟨r1, r2, r3, r4⟩ := seek_spec (isIn S B j) (S.totalSteps B - ((st.node j).receiveStep + 1)) ((st.node j).receiveStep + 1)
      have cnt : (st.node j).numReceived + 1 = count (upd (st.node j).receivedBlocks c true) B := by
        rw [count_upd _ _ _ hc aw.2.1, num]
      have mem : ∀ nd : Node D, nd.firstBlockNumber = (st.node j).firstBlockNumber → nd.firstBlockBuffer = (st.node j).firstBlockBuffer →
          nd.buffer = upd (st.node j).buffer c x → nd.messageNumber = (st.node j).messageNumber →
          ∀ d, upd (st.node j).receivedBlocks c true d = true → nd.block d = some (M.text nd.messageNumber d) := by
        intro nd e1 e2 e3 e4 d hd
        unfold Node.block; rw [e1, e2, e3, e4, fb]
        by_cases y : d = c
        · subst y; rw [ite_eq_right cb, upd_same, hx]
        · rw [upd_other _ _ y] at hd ⊢
          have := ok.mem d (.inr hd)
          unfold Node.block at this; rwa [fb] at this
      have bnd : ∀ d, upd (st.node j).receivedBlocks c true d = true → 0 < j ∧ d < B := by
        intro d hd; refine ⟨j0, ?_⟩
        by_cases y : d = c
        · omega
        · rw [upd_other _ _ y] at hd; have := (ok.bound d hd).2; omega
      unfold arrive
      simp only [tp, Node.store, ite_eq_right rs, nb, ec]
      have upc : upcoming S B j ((st.node j).receiveStep + 1) =
          match S.incoming B j (seek (isIn S B j) (S.totalSteps B - ((st.node j).receiveStep + 1)) ((st.node j).receiveStep + 1)) with
          | some t => [⟨t.target, some t.block⟩] | none => [] := rfl
      generalize seek (isIn S B j) (S.totalSteps B - ((st.node j).receiveStep + 1)) ((st.node j).receiveStep + 1) = r at *
      have gap : ∀ u k d, u < r → S.incoming B j u = some ⟨k, d⟩ → upd (st.node j).receivedBlocks c true d = true := by
        intro u k' d hu e
        by_cases y : d = c
        · subst y; exact upd_same ..
        · rw [upd_other _ _ y]
          by_cases l : u < (st.node j).receiveStep
          · exact h3.2.2 u k' d l (by rw [hBB]; exact e)
          · by_cases l' : u = (st.node j).receiveStep
            · have := h3.1; rw [hBB, ← l', e] at this
              simp only [Option.some.injEq, Transfer.mk.injEq] at this; omega
            · have := r3 u (by omega) hu; unfold isIn at this; rw [e] at this; cases this
      split
      · next e =>
          rw [e] at upc
          have full : ∀ d, d < B → upd (st.node j).receivedBlocks c true d = true := by
            intro d hd
            obtain ⟨u, k', hu⟩ := V.every j0 hj hd
            have uT := (V.expected hB hj hu).2.2.2.1
            refine gap u k' d ?_ hu
            apply Classical.byContradiction; intro y
            have := r4 (by omega); unfold isIn at this; rw [e] at this; cases this
          refine ⟨receive_core V C hn rfl rfl h1 rfl rfl rfl rfl rfl (.inr ⟨by simpa only [hBB] using full, rfl⟩) ?_,
            fun k hk => set_other _ _ hk, by simpa using h1, by simp, by simp, rfl, by simp, fun y => absurd y rs, fun _ => by simp⟩
          exact {
            quiet := fun y => by simp only [h1] at y; cases y
            size := fun _ => ⟨by simp only [hBB], by simp only [hBB]; exact le⟩
            recv := fun _ => .finished h1 (by simp only []; omega) (by simpa only [hBB] using full) (by simp only [upc])
            num := fun _ _ => ⟨by simpa only [hBB] using cnt, b0, fb, by
              simp only []; rw [upd_other _ _ (fun y => cb (by rw [y]))]; exact rb⟩
            bound := fun d hd => by simp only [hBB]; exact bnd d hd
            mem := fun d hd => by
              rcases hd with hd | hd
              · omega
              · refine mem _ ?_ ?_ ?_ ?_ d hd <;> rfl
            root := fun y => by omega
            out := ok.out }
      · next t e =>
          rw [e] at upc
          have rT := (V.expected hB hj (b := t.block) (i := t.target) e).2.2.2.1
          have later : ∀ u k' d, r ≤ u → S.incoming B j u = some ⟨k', d⟩ → upd (st.node j).receivedBlocks c true d = false := by
            intro u k' d hu e'
            have old := h4 u k' d (by omega) (by rw [hBB]; exact e')
            rw [upd_other _ _]; exact old
            intro y; rw [y] at e'
            have g := aw.1; rw [hBB] at g
            have := V.once hB hj e' g; omega
          have fresh : ∀ u k' d, r ≤ u → S.incoming B j u = some ⟨k', d⟩ → some b0 ≠ some d := by
            intro u k' d hu e' y
            have := later u k' d hu e'
            rw [← Option.some.inj y, upd_other _ _ (fun y => cb (by rw [y])), rb] at this; cases this
          have up := upcoming_post (D := D) V (B := B) (j := j) (r := r)
            (nd := { st.node j with posted := upcoming S B j ((st.node j).receiveStep + 1), buffer := upd (st.node j).buffer c x,
                                    receivedBlocks := upd (st.node j).receivedBlocks c true, numReceived := (st.node j).numReceived + 1,
                                    receiveStep := r, incomingBlock := t.block, numBlocks := B })
            hB hj rfl (fun u k' d hu e' => by simp only [fb]; exact fresh u k' d (by omega) e')
          rw [up]
          have wait : ∀ nd : Node D, nd.messageNumber = (st.node j).messageNumber →
              nd.receivedBlocks = upd (st.node j).receivedBlocks c true → Awaited S M nd j r t.target t.block := by
            intro nd e1 e2
            unfold Awaited; rw [e1, e2, hBB]
            exact ⟨e, later r t.target t.block (Nat.le_refl _) e, fun u k' d hu e' => gap u k' d hu e'⟩
          refine ⟨receive_core V C hn rfl rfl h1 rfl rfl rfl rfl rfl (.inl ⟨r, t.target, t.block, wait _ rfl rfl, rfl⟩) ?_,
            fun k hk => set_other _ _ hk, by simpa using h1, by simp, by simp, rfl, by simp, fun y => absurd y rs, fun _ => by simp⟩
          exact {
            quiet := fun y => by simp only [h1] at y; cases y
            size := fun _ => ⟨by simp only [hBB], by simp only [hBB]; exact le⟩
            recv := fun _ => .waiting t.target h1 (by simp only []; omega) (wait _ rfl rfl)
              (fun u k' d hu e' => by simp only [hBB] at e'; exact later u k' d hu e') (by simp only [hBB, upc]; rfl)
            num := fun _ _ => ⟨by simpa only [hBB] using cnt, b0, fb, by
              simp only []; rw [upd_other _ _ (fun y => cb (by rw [y]))]; exact rb⟩
            bound := fun d hd => by simp only [hBB]; exact bnd d hd
            mem := fun d hd => by
              rcases hd with hd | hd
              · omega
              · refine mem _ ?_ ?_ ?_ ?_ d hd <;> rfl
            root := fun y => by omega
            out := ok.out }

theorem set_sending {st : State D} {i : Nat} (h : (st.node i).sending = false) : st.set i { st.node i with sending := false } = st := by
  have : ({ st.node i with sending := false } : Node D) = st.node i := by rw [← h]
  rw [this, set_self]

/-! ### complete_message -/

theorem complete_core (V : S.Valid) {st : State D} {i : Nat} (C : Core S M st) (hi : i < S.members) (a : (st.node i).active = true)
    (hs : (st.node i).sending = false) (hT : (st.node i).sendStep = S.totalSteps (st.node i).numBlocks)
    (hc : i = 0 ∨ (st.node i).numReceived = (st.node i).numBlocks) :
    Core S M (complete S i st) ∧ (∀ k, k ≠ i → (complete S i st).node k = st.node k) ∧
      ((complete S i st).node i).active = false ∧ (complete S i st).lost = st.lost ∧ begun (complete S i st) = begun st := by
  have ok := C.node i hi
  obtain ⟨nb, _⟩ := ok.size a
  have full : 0 < i → ∀ d, d < M.size (st.node i).messageNumber → (st.node i).receivedBlocks d = true := by
    intro i0
    apply (count_full _ _).1
    rw [← (ok.num i0 a).1, ← nb]
    rcases hc with h | h
    · omega
    · exact h
  have q : st.net.filter (isSent i) = [] := by
    cases C.send i hi with
    | idle _ h => exact h
    | busy h _ _ => rw [hs] at h; cases h
    | lost _ h => exact h
  -- what the new state looks like
  have spec : ∃ nd : Node D, (complete S i st).node = upd st.node i nd ∧ nd.active = false ∧ nd.messageNumber = (st.node i).messageNumber + 1 ∧
      nd.sendStep = 0 ∧ nd.sending = false ∧ (∀ d, nd.receivedBlocks d = false) ∧ nd.receiversReady = (st.node i).receiversReady ∧
      (complete S i st).lost = st.lost ∧ NodeOk S M i nd ∧
      (complete S i st).net = st.net ++ (match (if i = 0 then none else S.firstBlock i) with | none => [] | some f => [.ready i f.target]) := by
    have out : (st.node i).delivered ++ [(List.range (st.node i).numBlocks).map (st.node i).block] =
        (List.range ((st.node i).messageNumber + 1)).map fun m => (List.range (M.size m)).map fun b => some (M.text m b) := by
      rw [List.range_succ, List.map_append, ok.out, nb]
      congr 1
      simp only [List.map_cons, List.map_nil, List.cons.injEq, and_true]
      apply List.map_congr_left
      intro d hd
      have hd := List.mem_range.1 hd
      apply ok.mem
      by_cases i0 : i = 0
      · exact .inl ⟨i0, a, hd⟩
      · exact .inr (full (by omega) d hd)
    unfold complete
    simp only []
    by_cases i0 : i = 0
    · have none_ : ∀ d, (st.node i).receivedBlocks d = false := by
        intro d; apply Classical.byContradiction; intro y
        have := (ok.bound d (by simpa using y)).1; omega
      simp only [ite_eq_left i0]
      refine ⟨_, rfl, rfl, rfl, rfl, rfl, none_, rfl, rfl, ?_, by simp⟩
      exact {
        quiet := fun _ => ⟨rfl, rfl⟩
        size := fun y => by cases y
        recv := fun y => by omega
        num := fun y => by omega
        bound := fun d hd => by simp only [none_] at hd; cases hd
        mem := fun d hd => by simp only [none_] at hd; rcases hd with hd | hd; exact absurd hd.2.1 (by simp); cases hd
        root := fun _ => rfl
        out := out }
    · obtain ⟨f, hf, _⟩ := V.first (by omega) hi
      simp only [ite_eq_right i0, hf]
      have np : (st.node i).posted = [] := by
        cases ok.recv (by omega) with
        | idle f h => rw [a] at h; cases h
        | waiting k h1 h2 h3 h4 h5 =>
            have := full (by omega) _ (V.expected (M.pos _) hi h3.1).2.2.1
            rw [h3.2.1] at this; cases this
        | finished _ _ _ h => exact h
      refine ⟨_, rfl, rfl, rfl, rfl, rfl, fun _ => rfl, rfl, rfl, ?_, rfl⟩
      exact {
        quiet := fun _ => ⟨rfl, rfl⟩
        size := fun y => by cases y
        recv := fun _ => .idle f rfl rfl hf (by simp [Node.post, np]) rfl fun _ => rfl
        num := fun _ y => by cases y
        bound := fun d hd => by cases hd
        mem := fun d hd => by rcases hd with hd | hd; exact absurd hd.2.1 (by simp [Node.post]); cases hd
        root := fun y => absurd y i0
        out := out }
  obtain ⟨nd, node, h1, h2, h3, h4, h5, h6, h7, h8, h9⟩ := spec
  have e0 : (match (if i = 0 then none else S.firstBlock i) with | none => [] | some f => [Packet.ready (D := D) i f.target]) =
      if i = 0 then [] else (match S.firstBlock i with | none => [] | some f => [.ready i f.target]) := by split <;> simp_all
  rw [e0] at h9
  generalize complete S i st = st' at *
  have me : st'.node i = nd := by rw [node]; simp
  have other : ∀ k, k ≠ i → st'.node k = st.node k := fun k h => by rw [node, upd_other _ _ h]
  have beg : begun st' = begun st := by
    unfold begun
    by_cases e : 0 = i
    · subst e; rw [me, h1, h2, a]; simp
    · rw [other 0 e]
  refine ⟨?_, other, by rw [me]; exact h1, h7, beg⟩
  have started : ∀ {m k u t}, S.outgoing (M.size m) k u = some t → k < S.members → (Started st' k m u ↔ Started st k m u) := by
    intro m k u t h hk
    unfold Started
    by_cases e : k = i
    · subst e; rw [me, h2, h3]
      have := (V.sent (M.pos _) hk (j := t.target) (b := t.block) h).2.2.1
      constructor
      · intro y
        by_cases z : m = (st.node k).messageNumber
        · right; refine ⟨z, ?_⟩; rw [hT, nb, ← z]; exact this
        · left; omega
      · intro y; omega
    · rw [other k e]
  have arrived : ∀ {m l d}, 0 < l → d < M.size m → (Arrived st' l m d ↔ Arrived st l m d) := by
    intro m l d l0 hd
    unfold Arrived
    by_cases e : l = i
    · subst e; rw [me, h2, h5]
      constructor
      · intro y
        by_cases z : m = (st.node l).messageNumber
        · right; exact ⟨z, full l0 d (by rw [← z]; exact hd)⟩
        · left; simp at y; omega
      · intro y; left; omega
    · rw [other l e]
  have ready : ∀ k, (st'.node k).receiversReady = (st.node k).receiversReady := by
    intro k; by_cases e : k = i
    · subst e; rw [me, h6]
    · rw [other k e]
  constructor
  · intro k hk
    by_cases e : k = i
    · subst e; rw [me]; exact h8
    · rw [other k e]; exact C.node k hk
  · intro l l0 hl
    by_cases e : l = i
    · subst e
      have was : st.net.filter (about l) = [] ∧ ∀ k, (st.node k).receiversReady l = false := by
        have no : ∀ {s k d}, ¬ Awaited S M (st.node l) l s k d := by
          intro s k d y
          have := full l0 d (V.expected (M.pos _) hl y.1).2.2.1
          rw [y.2.1] at this; cases this
        cases C.token l l0 hl with
        | granting _ _ _ y => exact absurd y no
        | held _ _ _ y => exact absurd y no
        | flying _ _ _ y => exact absurd y no
        | complete _ _ y z => exact ⟨y, z⟩
        | lost _ y z => exact ⟨y, z⟩
      obtain ⟨f, hf, h⟩ := V.first l0 hl
      obtain ⟨s, before, at_⟩ := h (M.size ((st.node l).messageNumber + 1)) (M.pos _)
      have ex := V.expected (M.pos _) hl at_
      refine .granting s f.target (min f.block (M.size ((st.node l).messageNumber + 1) - 1)) ?_ ?_ (fun k => by rw [ready]; exact was.2 k) ?_
      · rw [me]; unfold Awaited; rw [h2]
        exact ⟨at_, h5 _, fun t k d ht e => by rw [before t ht] at e; cases e⟩
      · rw [h9, List.filter_append, was.1, ite_eq_right (by omega), hf]; simp [about]
      · rw [me, h2]
        intro y
        have y := (started ex.2.2.2.2.2 ex.2.1).1 y
        rcases C.after ex.2.1 ex.2.2.2.2.2 y with z | ⟨z, _⟩
        · unfold Arrived at z; omega
        · omega
    · refine (C.token l l0 hl).frame (by rw [other l e]) (by rw [other l e]) (by rw [other l e]) ?_ (fun k => by rw [ready]) ?_ (by rw [h7]; exact id)
      · have ne : ¬ i = l := fun x => e x.symm
        rw [h9, List.filter_append]
        split
        · simp
        · split <;> simp [about, ne]
      · intro s k d h
        have ex := V.expected (M.pos _) hl h
        exact started ex.2.2.2.2.2 ex.2.1
  · intro k hk
    have ss : st'.net.filter (isSent k) = st.net.filter (isSent k) := by
      rw [h9, List.filter_append]
      split
      · simp
      · split <;> simp [isSent]
    by_cases e : k = i
    · subst e; exact .idle (by rw [me]; exact h4) (ss.trans q)
    · exact (C.send k hk).frame (by rw [other k e]) (by rw [other k e]; exact id) ss (by rw [h7]; exact id)
  · intro p hp
    rw [h9] at hp
    rcases List.mem_append.1 hp with y | y
    · exact C.packet p y
    · split at y
      · cases y
      · next i0 =>
          obtain ⟨f, hf, h⟩ := V.first (by omega) hi
          obtain ⟨_, _, at_⟩ := h 1 (by omega)
          rw [hf] at y
          simp only [List.mem_cons, List.not_mem_nil, or_false] at y; subst y
          exact ⟨by omega, hi, (V.expected (by omega) hi at_).2.1⟩
  · intro m k u l d hk h ar
    have se := V.sent (M.pos _) hk h
    have l0 := (V.expected (M.pos _) se.1 se.2.2.2.2).1
    exact (started h hk).2 (C.before hk h ((arrived l0 se.2.1).1 ar))
  · intro m k u l d hk h g
    have se := V.sent (M.pos _) hk h
    have l0 := (V.expected (M.pos _) se.1 se.2.2.2.2).1
    rcases C.after hk h ((started h hk).1 g) with y | ⟨y, y', y''⟩
    · exact .inl ((arrived l0 se.2.1).2 y)
    · by_cases e : l = i
      · subst e
        have := full l0 d (by rw [← y]; exact se.2.1)
        rw [y'.2.1] at this; cases this
      · right; rw [other l e, h7]
        refine ⟨y, y', y''.imp id ?_⟩
        rintro ⟨t, c, x, hx⟩; exact ⟨t, c, x, by rw [h9]; exact List.mem_append_left _ hx⟩
  · intro k hk
    rw [beg]
    by_cases e : k = i
    · subst e; rw [me, h2, h1]
      exact ⟨(C.root k hk).2 a, fun y => by cases y⟩
    · rw [other k e]; exact C.root k hk

theorem finish_core (V : S.Valid) {st : State D} {i : Nat} (C : Core S M st) (hi : i < S.members) (a : (st.node i).active = true)
    (t : Tried S i (st.node i)) :
    Core S M (finish S i st) ∧ Asleep S i ((finish S i st).node i) ∧ (∀ k, k ≠ i → (finish S i st).node k = st.node k) ∧
      (finish S i st).lost = st.lost ∧ begun (finish S i st) = begun st := by
  unfold finish
  simp only []
  split
  · next h =>
      obtain ⟨c1, c2, c3, c4, c5⟩ := complete_core V C hi a h.1 h.2.1 h.2.2
      exact ⟨c1, (by intro y; rw [c3] at y; cases y), c2, c4, c5⟩
  · next h =>
      refine ⟨C, fun _ hs => ?_, fun _ _ => rfl, rfl, rfl⟩
      rcases t hs with e | e
      · left
        by_cases c : i = 0 ∨ (st.node i).numReceived = (st.node i).numBlocks
        · exact absurd ⟨hs, e, c⟩ h
        · exact ⟨e, by omega, fun y => c (.inr y)⟩
      · exact .inr e

/-! ### The handlers -/

/-- What a handler run by member `i` achieves. -/
def Handled (S : Schedule) (M : Messages D) (i : Nat) (st st' : State D) : Prop :=
  Core S M st' ∧ Asleep S i (st'.node i) ∧ (∀ k, k ≠ i → st'.node k = st.node k) ∧ st'.lost = st.lost

theorem begun_same {st st' : State D} {i : Nat} (h : ∀ k, k ≠ i → st'.node k = st.node k)
    (hm : (st'.node i).messageNumber = (st.node i).messageNumber) (ha : (st'.node i).active = (st.node i).active) :
    begun st' = begun st := by
  unfold begun
  by_cases e : 0 = i
  · subst e; rw [hm, ha]
  · rw [h 0 e]

theorem free {st : State D} {i : Nat} (C : Core S M st) (hi : i < S.members) (h : (st.node i).sending = false) :
    st.net.filter (isSent i) = [] := by
  cases C.send i hi with
  | idle _ h => exact h
  | busy h' _ _ => rw [h] at h'; cases h'
  | lost _ h => exact h

theorem onData_ok (V : S.Valid) {st : State D} {i j total c : Nat} {x : Option D} {a b : List (Packet D)} (C : Core S M st)
    (hn : st.net = a ++ .data i j total c x :: b) : Handled S M j st (onData S j i total x { st with net := a ++ b }) ∧
      begun (onData S j i total x { st with net := a ++ b }) = begun st := by
  obtain ⟨j0, hj, _⟩ := arrival C hn
  obtain ⟨c1, c2, c3, c4, c5, c6, _⟩ := arrive_core V C hn
  have first : (st.node j).receiveStep = 0 → (st.node j).sending = false := by
    intro z
    cases (C.node j hj).recv j0 with
    | idle _ h => exact ((C.node j hj).quiet h).2
    | waiting _ _ h => omega
    | finished _ h => omega
  have beg : begun (arrive S j i total x { st with net := a ++ b }) = begun st := by unfold begun; rw [c2 0 (by omega)]
  unfold onData
  simp only []
  generalize arrive S j i total x { st with net := a ++ b } = st1 at *
  split
  · next h =>
      have s0 : (st1.node j).sending = false := by
        rcases h with h | h
        · rw [c4]; exact first h
        · exact h
      obtain ⟨d1, d2, d3, d4, d5, d6, _⟩ := sendNext_core V (st := st1) (by rw [set_sending s0]; exact c1) hj c3 (free c1 hj s0)
      obtain ⟨e1, e2, e3, e4, e5⟩ := finish_core V d1 hj d4 d2
      exact ⟨⟨e1, e2, fun k hk => by rw [e3 k hk, d3 k hk, c2 k hk], by rw [e4, d5, c6]⟩, by
        rw [e5, begun_same d3 d6 (d4.trans c3.symm), beg]⟩
  · next h =>
      have t : Tried S j (st1.node j) := fun y => absurd (.inr y) h
      obtain ⟨e1, e2, e3, e4, e5⟩ := finish_core V c1 hj c3 t
      exact ⟨⟨e1, e2, fun k hk => by rw [e3 k hk, c2 k hk], by rw [e4, c6]⟩, by rw [e5, beg]⟩

/-- A member's grant reaches the sender. -/
theorem grant_core (_V : S.Valid) {st : State D} {i j : Nat} {a b : List (Packet D)} (C : Core S M st)
    (hn : st.net = a ++ .ready j i :: b) :
    Core S M (({ st with net := a ++ b } : State D).set i { st.node i with receiversReady := upd (st.node i).receiversReady j true }) := by
  obtain ⟨j0, hj, hi⟩ := C.packet _ (by rw [hn]; simp : Packet.ready j i ∈ st.net)
  generalize e : State.set _ _ _ = st'
  have same : ∀ k, st'.node k = st.node k ∨ (k = i ∧ st'.node k = { st.node i with receiversReady := upd (st.node i).receiversReady j true }) := by
    intro k; subst e
    by_cases h : k = i
    · subst h; right; simp
    · left; rw [set_other _ _ h]
  have num : ∀ k, (st'.node k).messageNumber = (st.node k).messageNumber := by
    intro k; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have rcv : ∀ k, (st'.node k).receivedBlocks = (st.node k).receivedBlocks := by
    intro k; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have act : ∀ k, (st'.node k).active = (st.node k).active := by
    intro k; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have sdg : ∀ k, (st'.node k).sending = (st.node k).sending := by
    intro k; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have started : ∀ {k m u}, Started st' k m u ↔ Started st k m u := by
    intro k m u; unfold Started; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have aw : ∀ {j s k b}, Awaited S M (st'.node j) j s k b ↔ Awaited S M (st.node j) j s k b := by
    intro j s k b; unfold Awaited; rw [num, rcv]
  have net : st'.net = a ++ b ∧ st'.lost = st.lost := by subst e; exact ⟨rfl, rfl⟩
  have me : about j (Packet.ready (D := D) j i) = true := by simp [about]
  constructor
  · intro k hk
    rcases same k with h | ⟨rfl, h⟩
    · rw [h]; exact C.node k hk
    · rw [h]
      have ok := C.node k hk
      by_cases ac : (st.node k).active = true
      · exact ok.sendSide ac _ _ (ok.size ac).2
      · refine ⟨ok.quiet, ok.size, fun i0 => ?_, ok.num, ok.bound, ok.mem, ok.root, ok.out⟩
        cases ok.recv i0 with
        | idle f h1 h2 h3 h4 h5 h6 => exact .idle f h1 h2 h3 h4 h5 h6
        | waiting k h1 => exact absurd h1 ac
        | finished h1 => exact absurd h1 ac
  · intro l l0 hl
    by_cases h : l = j
    · subst h
      cases C.token l l0 hl with
      | flying s k d h1 h2 => rw [hn] at h2; have := (filter_split h2).2.1 _ rfl me; cases this.1
      | held s k d h1 h2 => rw [hn] at h2; have := (filter_split h2).2.2 rfl; rw [me] at this; cases this
      | complete h1 h2 h3 => rw [hn] at h3; have := (filter_split h3).2.2 rfl; rw [me] at this; cases this
      | lost h1 h2 => rw [hn] at h2; have := (filter_split h2).2.2 rfl; rw [me] at this; cases this
      | granting s k d h1 h2 h3 h4 =>
          rw [hn] at h2
          obtain ⟨p, f⟩ := (filter_split h2).2.1 _ rfl me
          cases p
          refine .held s i d (aw.2 h1) (by rw [net.1]; exact f) (fun k => ?_) (by rw [started, num]; exact h4)
          subst e
          by_cases z : k = i
          · subst z; simp
          · rw [set_other _ _ z]
            show (st.node k).receiversReady l = true ↔ _
            rw [h3 k]; simp [z]
    · have ne : ¬ j = l := fun x => h x.symm
      refine (C.token l l0 hl).frame (num l) (rcv l) (act l) ?_ (fun k => ?_) (fun _ _ _ _ => started) (by rw [net.2]; exact id)
      · rw [net.1, hn]; exact (filter_split rfl).1 (by simp [about, ne])
      · rcases same k with g | ⟨rfl, g⟩ <;> rw [g]
        exact upd_other _ _ h
  · intro k hk
    exact (C.send k hk).frame (sdg k) (by rw [act]; exact id) (by rw [net.1, hn]; exact (filter_split rfl).1 rfl) (by rw [net.2]; exact id)
  · intro p hp
    apply C.packet; rw [net.1] at hp; rw [hn]
    simp only [List.mem_append, List.mem_cons] at hp ⊢
    exact hp.imp id .inr
  · intro m k u l d hk h ar
    rw [started]; refine C.before hk h ?_
    unfold Arrived at *; rwa [num, rcv] at ar
  · intro m k u l d hk h g
    rw [started] at g
    unfold Arrived; rw [num, rcv, aw, net.1, net.2]
    rcases C.after hk h g with y | ⟨y, y', y''⟩
    · exact .inl y
    · refine .inr ⟨y, y', y''.imp id ?_⟩
      rintro ⟨t, c, x, hx⟩; refine ⟨t, c, x, ?_⟩
      rw [hn] at hx; simpa using hx
  · intro k hk
    have := C.root k hk
    unfold begun at *; rwa [num, act, num, act]

theorem onReady_ok (V : S.Valid) {st : State D} {i j : Nat} {a b : List (Packet D)} (I : Inv S M st)
    (hn : st.net = a ++ .ready j i :: b) : Handled S M i st (onReady S i j { st with net := a ++ b }) ∧
      begun (onReady S i j { st with net := a ++ b }) = begun st := by
  obtain ⟨j0, hj, hi⟩ := I.core.packet _ (by rw [hn]; simp : Packet.ready j i ∈ st.net)
  have C := grant_core V I.core hn
  have old := I.asleep i hi
  unfold onReady
  simp only []
  have n1 : ({ st with net := a ++ b } : State D).node i = st.node i := rfl
  generalize e : State.set _ i _ = st1 at C ⊢
  have me : st1.node i = { st.node i with receiversReady := upd (st.node i).receiversReady j true } := by subst e; simp
  have other : ∀ k, k ≠ i → st1.node k = st.node k := fun k h => by subst e; rw [set_other _ _ h]
  have lst : st1.lost = st.lost := by subst e; rfl
  split
  · next h =>
      have s0 : (st1.node i).sending = false := by rw [me]; exact h.1
      have a0 : (st1.node i).active = true := by rw [me]; exact h.2
      obtain ⟨d1, d2, d3, d4, d5, d6, d7, d8, d9⟩ := sendNext_core V (st := st1) (by rw [set_sending s0]; exact C) hi a0 (free C hi s0)
      refine ⟨⟨d1, fun _ hs => ?_, fun k hk => by rw [d3 k hk, other k hk], by rw [d5, lst]⟩,
        begun_same (fun k hk => by rw [d3 k hk, other k hk]) (by rw [d6, me]) (by rw [d4, h.2])⟩
      rcases d2 hs with y | y
      · left
        rw [d8] at y
        rcases old h.2 h.1 with z | ⟨t, z, _⟩
        · rw [d7, d8, me]; exact ⟨by rw [y, me], z.2⟩
        · have nb := ((I.core.node i hi).size h.2).1
          have lt := (V.sent (by rw [nb]; exact M.pos _) hi (j := t.target) (b := t.block) z).2.2.1
          have := d9 hs y (st.node i).sendStep (by rw [me]; exact Nat.le_refl _) (by rw [me]; exact lt)
          rw [me] at this; rw [z] at this; cases this
      · exact .inr y
  · next h =>
      refine ⟨⟨C, fun a1 s1 => ?_, other, lst⟩, begun_same other (by rw [me]) (by rw [me])⟩
      rw [me] at a1 s1; exact absurd ⟨s1, a1⟩ h

/-- The completion of a send is taken from the network. -/
theorem settle_core {st : State D} {i : Nat} {a b : List (Packet D)} (C : Core S M st) (hn : st.net = a ++ .sent i :: b) :
    i < S.members ∧ (st.node i).active = true ∧ (a ++ b).filter (isSent i) = [] ∧
      Core S M (({ st with net := a ++ b } : State D).set i { st.node i with sending := false }) := by
  have hi : i < S.members := C.packet _ (by rw [hn]; simp : Packet.sent i ∈ st.net)
  have me : isSent i (Packet.sent (D := D) i) = true := by simp [isSent]
  have was : (st.node i).active = true ∧ (a ++ b).filter (isSent i) = [] := by
    cases C.send i hi with
    | idle _ h => rw [hn] at h; have := (filter_split h).2.2 rfl; rw [me] at this; cases this
    | lost _ h => rw [hn] at h; have := (filter_split h).2.2 rfl; rw [me] at this; cases this
    | busy _ h h' => rw [hn] at h'; exact ⟨h, ((filter_split h').2.1 _ rfl me).2⟩
  refine ⟨hi, was.1, was.2, ?_⟩
  generalize e : State.set _ _ _ = st'
  have same : ∀ k, st'.node k = st.node k ∨ (k = i ∧ st'.node k = { st.node i with sending := false }) := by
    intro k; subst e
    by_cases h : k = i
    · subst h; right; simp
    · left; rw [set_other _ _ h]
  have num : ∀ k, (st'.node k).messageNumber = (st.node k).messageNumber := by
    intro k; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have rcv : ∀ k, (st'.node k).receivedBlocks = (st.node k).receivedBlocks := by
    intro k; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have act : ∀ k, (st'.node k).active = (st.node k).active := by
    intro k; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have started : ∀ {k m u}, Started st' k m u ↔ Started st k m u := by
    intro k m u; unfold Started; rcases same k with h | ⟨rfl, h⟩ <;> rw [h]
  have aw : ∀ {j s k b}, Awaited S M (st'.node j) j s k b ↔ Awaited S M (st.node j) j s k b := by
    intro j s k b; unfold Awaited; rw [num, rcv]
  have net : st'.net = a ++ b ∧ st'.lost = st.lost := by subst e; exact ⟨rfl, rfl⟩
  constructor
  · intro k hk
    rcases same k with h | ⟨rfl, h⟩
    · rw [h]; exact C.node k hk
    · rw [h]; exact (C.node k hk).sendSide was.1 _ _ ((C.node k hk).size was.1).2
  · intro l l0 hl
    refine (C.token l l0 hl).frame (num l) (rcv l) (act l) (by rw [net.1, hn]; exact (filter_split rfl).1 rfl) (fun k => ?_) (fun _ _ _ _ => started) (by rw [net.2]; exact id)
    rcases same k with g | ⟨rfl, g⟩ <;> rw [g]
  · intro k hk
    by_cases h : k = i
    · subst h; exact .idle (by subst e; simp) (by rw [net.1]; exact was.2)
    · have ne : ¬ i = k := fun x => h x.symm
      refine (C.send k hk).frame ?_ (by rw [act]; exact id) (by rw [net.1, hn]; exact (filter_split rfl).1 (by simp [isSent, ne])) (by rw [net.2]; exact id)
      rcases same k with g | ⟨g, _⟩
      · rw [g]
      · exact absurd g h
  · intro p hp
    apply C.packet; rw [net.1] at hp; rw [hn]
    simp only [List.mem_append, List.mem_cons] at hp ⊢
    exact hp.imp id .inr
  · intro m k u l d hk h ar
    rw [started]; refine C.before hk h ?_
    unfold Arrived at *; rwa [num, rcv] at ar
  · intro m k u l d hk h g
    rw [started] at g
    unfold Arrived; rw [num, rcv, aw, net.1, net.2]
    rcases C.after hk h g with y | ⟨y, y', y''⟩
    · exact .inl y
    · refine .inr ⟨y, y', y''.imp id ?_⟩
      rintro ⟨t, c, x, hx⟩; refine ⟨t, c, x, ?_⟩
      rw [hn] at hx; simpa using hx
  · intro k hk
    have := C.root k hk
    unfold begun at *; rwa [num, act, num, act]

theorem onSent_ok (V : S.Valid) {st : State D} {i : Nat} {a b : List (Packet D)} (C : Core S M st)
    (hn : st.net = a ++ .sent i :: b) : Handled S M i st (onSent S i { st with net := a ++ b }) ∧
      begun (onSent S i { st with net := a ++ b }) = begun st := by
  obtain ⟨hi, ac, q, C'⟩ := settle_core C hn
  obtain ⟨d1, d2, d3, d4, d5, d6, _⟩ := sendNext_core V (st := { st with net := a ++ b }) C' hi ac q
  obtain ⟨e1, e2, e3, e4, e5⟩ := finish_core V d1 hi d4 d2
  unfold onSent
  exact ⟨⟨e1, e2, fun k hk => by rw [e3 k hk, d3 k hk], by rw [e4, d5]⟩, by
    rw [e5]; exact begun_same (st := st) d3 d6 (d4.trans ac.symm)⟩

/-- Something is sent by the root: follow any transfer back. -/
theorem root_sends (V : S.Valid) (two : 2 ≤ S.members) {B : Nat} (hB : 0 < B) : ∃ s t, S.outgoing B 0 s = some t := by
  have back : ∀ s i j b, i < S.members → S.outgoing B i s = some ⟨j, b⟩ → ∃ s t, S.outgoing B 0 s = some t := by
    intro s
    induction s using Nat.strongRecOn with
    | ind s ih =>
        intro i j b hi h
        by_cases i0 : i = 0
        · subst i0; exact ⟨s, _, h⟩
        · obtain ⟨t, k, ht, e⟩ := V.causal hB (by omega) hi h
          have ex := V.expected hB hi e
          exact ih t ht k i b ex.2.1 ex.2.2.2.2.2
  obtain ⟨s, i, h⟩ := V.every (B := B) (j := 1) (b := 0) (by omega) (by omega) hB
  have ex := V.expected hB (by omega) h
  exact back s i 1 0 ex.2.1 ex.2.2.2.2.2

theorem start_ok (V : S.Valid) (two : 2 ≤ S.members) {st : State D} (I : Inv S M st) (h : (st.node 0).active = false) :
    Handled S M 0 st (start S (M.size (st.node 0).messageNumber) (M.text (st.node 0).messageNumber) st) := by
  have C := I.core
  have hi : 0 < S.members := by omega
  have ok := C.node 0 hi
  have q := ok.quiet h
  have none_ : ∀ d, (st.node 0).receivedBlocks d = false := by
    intro d; apply Classical.byContradiction; intro y
    have := (ok.bound d (by simpa using y)).1; omega
  unfold start
  generalize e : State.set _ _ _ = st1
  have me : st1.node 0 = { st.node 0 with active := true, numBlocks := M.size (st.node 0).messageNumber, buffer := fun b => some (M.text (st.node 0).messageNumber b) } := by
    subst e; simp
  have other : ∀ k, k ≠ 0 → st1.node k = st.node k := fun k h => by subst e; rw [set_other _ _ h]
  have net : st1.net = st.net ∧ st1.lost = st.lost := by subst e; exact ⟨rfl, rfl⟩
  have num : ∀ k, (st1.node k).messageNumber = (st.node k).messageNumber := by
    intro k; by_cases z : k = 0
    · subst z; rw [me]
    · rw [other k z]
  have rcv : ∀ k, (st1.node k).receivedBlocks = (st.node k).receivedBlocks := by
    intro k; by_cases z : k = 0
    · subst z; rw [me]
    · rw [other k z]
  have started : ∀ {k m u}, Started st1 k m u ↔ Started st k m u := by
    intro k m u; unfold Started; by_cases z : k = 0
    · subst z; rw [me]
    · rw [other k z]
  have C1 : Core S M st1 := by
    constructor
    · intro k hk
      by_cases z : k = 0
      · subst z; rw [me]
        exact {
          quiet := fun y => by cases y
          size := fun _ => ⟨rfl, by simp only [q.1]; omega⟩
          recv := fun y => by omega
          num := fun y => by omega
          bound := ok.bound
          mem := fun d _ => by simp [Node.block, ok.root rfl]
          root := ok.root
          out := ok.out }
      · rw [other k z]; exact C.node k hk
    · intro l l0 hl
      refine (C.token l l0 hl).frame (num l) (rcv l) (by rw [other l (by omega)]) (by rw [net.1]) (fun k => ?_) (fun _ _ _ _ => started) (by rw [net.2]; exact id)
      by_cases z : k = 0
      · subst z; rw [me]
      · rw [other k z]
    · intro k hk
      refine (C.send k hk).frame ?_ ?_ (by rw [net.1]) (by rw [net.2]; exact id)
      · by_cases z : k = 0
        · subst z; rw [me]
        · rw [other k z]
      · by_cases z : k = 0
        · subst z; rw [me]; exact fun _ => rfl
        · rw [other k z]; exact id
    · intro p hp; rw [net.1] at hp; exact C.packet p hp
    · intro m k u l d hk h' ar
      rw [started]; refine C.before hk h' ?_
      unfold Arrived at *; rwa [num, rcv] at ar
    · intro m k u l d hk h' g
      rw [started] at g
      have := C.after hk h' g
      unfold Arrived Awaited at *; rwa [num, rcv, net.1, net.2]
    · intro k hk
      have r := C.root k hk
      unfold begun at *; rw [num, num, me]; rw [h] at r
      by_cases z : k = 0
      · subst z; simp
      · rw [other k z]
        simp at r ⊢; exact ⟨by omega, fun _ => by omega⟩
  have s0 : (st1.node 0).sending = false := by rw [me]; exact q.2
  obtain ⟨d1, d2, d3, d4, d5, d6, d7, d8, d9⟩ := sendNext_core V (st := st1) (by rw [set_sending s0]; exact C1) hi (by rw [me]) (free C1 hi s0)
  refine ⟨d1, fun _ hs => ?_, fun k hk => by rw [d3 k hk, other k hk], by rw [d5, net.2]⟩
  rcases d2 hs with y | y
  · exfalso
    obtain ⟨s, t, hst⟩ := root_sends V two (M.pos (st.node 0).messageNumber)
    have lt := (V.sent (M.pos _) hi (j := t.target) (b := t.block) hst).2.2.1
    rw [d8] at y
    have := d9 hs y s (by rw [me]; simp only [q.1]; omega) (by rw [me]; exact lt)
    rw [me] at this; simp only [] at this; rw [hst] at this; cases this
  · exact .inr y

/-- A packet is lost. -/
theorem lose_core {st : State D} {p : Packet D} {a b : List (Packet D)} (C : Core S M st) (hn : st.net = a ++ p :: b) :
    Core S M { st with net := a ++ b, lost := true } := by
  constructor
  · exact C.node
  · intro l l0 hl
    by_cases h : about l p = true
    · have bad : ∀ {A : Prop}, st.net.filter (about l) = [] → A := by
        intro A e; rw [hn] at e; have := (filter_split e).2.2 rfl; rw [h] at this; cases this
      cases C.token l l0 hl with
      | granting s k d h1 h2 h3 h4 => rw [hn] at h2; exact .lost rfl ((filter_split h2).2.1 _ rfl h).2 h3
      | flying s k d h1 h2 h3 h4 => rw [hn] at h2; exact .lost rfl ((filter_split h2).2.1 _ rfl h).2 h3
      | held _ _ _ _ e => exact bad e
      | complete _ _ e => exact bad e
      | lost _ e => exact bad e
    · exact (C.token l l0 hl).frame rfl rfl rfl (by rw [hn]; exact (filter_split rfl).1 (by simpa using h)) (fun _ => rfl) (fun _ _ _ _ => Iff.rfl) (fun _ => rfl)
  · intro k hk
    by_cases h : isSent k p = true
    · have bad : ∀ {A : Prop}, st.net.filter (isSent k) = [] → A := by
        intro A e; rw [hn] at e; have := (filter_split e).2.2 rfl; rw [h] at this; cases this
      cases C.send k hk with
      | idle _ e => exact bad e
      | lost _ e => exact bad e
      | busy _ _ e => rw [hn] at e; exact .lost rfl ((filter_split e).2.1 _ rfl h).2
    · exact (C.send k hk).frame rfl id (by rw [hn]; exact (filter_split rfl).1 (by simpa using h)) (fun _ => rfl)
  · intro q hq
    apply C.packet; rw [hn]
    simp only [List.mem_append, List.mem_cons] at hq ⊢
    exact hq.imp id .inr
  · exact C.before
  · intro m k u l d hk h g
    rcases C.after hk h g with y | ⟨y, y', _⟩
    · exact .inl y
    · exact .inr ⟨y, y', .inl rfl⟩
  · exact C.root

theorem initial_filter (g : Nat → Option Transfer) {j : Nat} {f : Transfer} (hj : g j = some f) (n : Nat) :
    ((List.range n).filterMap fun i => (g i).map fun f => Packet.ready (D := D) i f.target).filter (about j) =
      if j < n then [.ready j f.target] else [] := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filterMap_append, List.filter_append, ih]
      by_cases e : j = n
      · subst e; simp [hj, about]
      · have ne : ¬ n = j := fun x => e x.symm
        have : ([n].filterMap fun i => (g i).map fun f => Packet.ready (D := D) i f.target).filter (about j) = [] := by
          cases g n <;> simp [about, ne]
        rw [this, List.append_nil]
        by_cases c : j < n
        · rw [ite_eq_left c, ite_eq_left (by omega)]
        · rw [ite_eq_right c, ite_eq_right (by omega)]

theorem initial_core (V : S.Valid) : Core S M (initial S) := by
  have root : (initial (D := D) S).node 0 = {} := by simp [initial]
  have node : ∀ i f, 0 < i → S.firstBlock i = some f →
      (initial (D := D) S).node i = { firstBlockNumber := some f.block, incomingBlock := f.block, posted := [⟨f.target, none⟩] } := by
    intro i f h e; have : i ≠ 0 := by omega
    simp [initial, this, e]
  have plain : ∀ i, ((initial (D := D) S).node i).messageNumber = 0 ∧ ((initial (D := D) S).node i).sendStep = 0 ∧
      ((initial (D := D) S).node i).active = false ∧ ((initial (D := D) S).node i).sending = false ∧
      (∀ b, ((initial (D := D) S).node i).receivedBlocks b = false) ∧ (∀ b, ((initial (D := D) S).node i).receiversReady b = false) ∧
      ((initial (D := D) S).node i).delivered = [] := by
    intro i; simp only [initial]; split <;> simp
  constructor
  · intro i hi
    obtain ⟨p1, p2, p3, p4, p5, p6, p7⟩ := plain i
    refine {
      quiet := fun _ => ⟨p2, p4⟩
      size := fun y => by rw [p3] at y; cases y
      recv := fun i0 => ?_
      num := fun _ y => by rw [p3] at y; cases y
      bound := fun d y => by rw [p5] at y; cases y
      mem := fun d y => by rw [p3, p5] at y; rcases y with y | y; exact absurd y.2.1 (by simp); cases y
      root := fun y => by subst y; rw [root]
      out := by rw [p1, p7]; rfl }
    obtain ⟨f, hf, _⟩ := V.first i0 hi
    have e := node i f i0 hf
    exact .idle f p3 (by rw [e]) hf (by rw [e]) (by rw [e]) p5
  · intro j j0 hj
    obtain ⟨p1, p2, p3, p4, p5, p6, p7⟩ := plain j
    obtain ⟨f, hf, h⟩ := V.first j0 hj
    obtain ⟨s, before, at_⟩ := h (M.size 0) (M.pos 0)
    refine .granting s f.target (min f.block (M.size 0 - 1)) ?_ ?_ (fun k => (plain k).2.2.2.2.2.1 j) ?_
    · unfold Awaited; rw [p1]
      exact ⟨at_, p5 _, fun t k d ht e => by rw [before t ht] at e; cases e⟩
    · have g := initial_filter (D := D) (fun i => if i = 0 then none else S.firstBlock i) (j := j) (f := f) (by simp; exact ⟨by omega, hf⟩) S.members
      rw [ite_eq_left hj] at g; exact g
    · unfold Started; rw [(plain f.target).1, (plain f.target).2.1]; omega
  · intro i hi
    refine .idle (plain i).2.2.2.1 ?_
    rw [List.filter_eq_nil_iff]
    intro p hp
    simp only [initial, List.mem_filterMap] at hp
    obtain ⟨k, _, hp⟩ := hp
    cases h : (if k = 0 then none else S.firstBlock k) with
    | none => rw [h] at hp; cases hp
    | some f => rw [h] at hp; cases hp; simp [isSent]
  · intro p hp
    simp only [initial, List.mem_filterMap, List.mem_range] at hp
    obtain ⟨k, hk, hp⟩ := hp
    by_cases k0 : k = 0
    · rw [ite_eq_left k0] at hp; cases hp
    · rw [ite_eq_right k0] at hp
      obtain ⟨f, hf, h⟩ := V.first (by omega) hk
      obtain ⟨_, _, at_⟩ := h 1 (by omega)
      rw [hf] at hp; cases hp
      exact ⟨by omega, hk, (V.expected (by omega) hk at_).2.1⟩
  · intro m i s j b _ _ ar
    unfold Arrived at ar; rw [(plain j).1, (plain j).2.2.2.2.1] at ar
    rcases ar with ar | ar
    · omega
    · cases ar.2
  · intro m i s j b _ _ g
    unfold Started at g; rw [(plain i).1, (plain i).2.1] at g; omega
  · intro i _
    unfold begun; rw [(plain i).1, (plain i).2.2.1, (plain 0).1, (plain 0).2.2.1]; simp

theorem handle_ok (V : S.Valid) {st : State D} {p : Packet D} {a b : List (Packet D)} (I : Inv S M st) (hn : st.net = a ++ p :: b) :
    ∃ i, i < S.members ∧ Handled S M i st (handle S p { st with net := a ++ b }) ∧
      begun (handle S p { st with net := a ++ b }) = begun st := by
  have ok := I.core.packet p (by rw [hn]; simp)
  cases p with
  | ready j i => exact ⟨i, ok.2.2, onReady_ok V I hn⟩
  | data i j total c x => exact ⟨j, ok.2.1, onData_ok V I.core hn⟩
  | sent i => exact ⟨i, ok, onSent_ok V I.core hn⟩

theorem Handled.inv {st st' : State D} {i : Nat} (I : Inv S M st) (h : Handled S M i st st') : Inv S M st' := by
  refine ⟨h.1, fun k hk => ?_⟩
  by_cases e : k = i
  · subst e; exact h.2.1
  · rw [h.2.2.1 k e]; exact I.asleep k hk

theorem reachable_inv (V : S.Valid) (two : 2 ≤ S.members) {st : State D} (h : Reachable S M st) : Inv S M st := by
  induction h with
  | init =>
      refine ⟨initial_core V, fun i _ a => ?_⟩
      have : ((initial (D := D) S).node i).active = false := by simp only [initial]; split <;> rfl
      rw [this] at a; cases a
  | step _ s ih =>
      cases s with
      | start h => exact (start_ok V two ih h).inv ih
      | handle p a b hn => obtain ⟨i, _, h, _⟩ := handle_ok V ih hn; exact h.inv ih
      | lose p a b hn => exact ⟨lose_core ih.core hn, ih.asleep⟩

/-! ### Results -/

/-- **Every member delivers what the root sent.** At any moment, whatever has been lost,
each member has delivered the root's messages from the first up to some point, in order,
each once, complete and unchanged; and none that the root has not sent. -/
theorem integrity (V : S.Valid) (two : 2 ≤ S.members) {st : State D} (h : Reachable S M st) {i : Nat} (hi : i < S.members) :
    ∃ k, k ≤ begun st ∧
      (st.node i).delivered = (List.range k).map fun m => (List.range (M.size m)).map fun b => some (M.text m b) :=
  have I := reachable_inv V two h
  ⟨_, (I.core.root i hi).1, (I.core.node i hi).out⟩

/-- **No block is unexpected.** When a block arrives, a buffer has been posted for its
sender, and its number is the one that `receive_block` asserts. -/
theorem checks_hold (V : S.Valid) (two : 2 ≤ S.members) {st : State D} (h : Reachable S M st) {i j total c : Nat} {x : Option D}
    {a b : List (Packet D)} (hn : st.net = a ++ .data i j total c x :: b) :
    (takePost i (st.node j).posted).isSome = true ∧
    ((st.node j).receiveStep = 0 → ∃ f, S.firstBlock j = some f ∧ min f.block (total - 1) = c) ∧
    ((st.node j).receiveStep ≠ 0 → (st.node j).incomingBlock = c) :=
  (arrive_core V (reachable_inv V two h).core hn).2.2.2.2.2.2

section progress
variable {st : State D}

/-- With nothing in the network, no member stays behind in a message that has arrived everywhere. -/
theorem not_behind (V : S.Valid) (I : Inv S M st) (hl : st.lost = false) (hn : st.net = []) {m i : Nat} (hm : m < begun st)
    (hi : i < S.members)
    (all : ∀ i s j b, i < S.members → S.outgoing (M.size m) i s = some ⟨j, b⟩ → Arrived st j m b) :
    (st.node i).messageNumber ≠ m := by
  intro e
  have C := I.core
  have ok := C.node i hi
  have full : 0 < i → ∀ d, d < M.size m → (st.node i).receivedBlocks d = true := by
    intro i0 d hd
    obtain ⟨s, k, h⟩ := V.every i0 hi hd
    have ex := V.expected (M.pos _) hi h
    rcases all k s i d ex.2.1 ex.2.2.2.2.2 with y | y
    · omega
    · exact y.2
  have ac : (st.node i).active = true := by
    by_cases i0 : i = 0
    · subst i0; unfold begun at hm
      apply Classical.byContradiction; intro y; simp [y] at hm; omega
    · cases ok.recv (by omega) with
      | idle _ _ _ _ _ _ h => have := full (by omega) 0 (M.pos _); rw [h] at this; cases this
      | waiting _ h => exact h
      | finished h => exact h
  have sd : (st.node i).sending = false := by
    cases C.send i hi with
    | idle h => exact h
    | busy _ _ h => rw [hn] at h; cases h
    | lost h => rw [hl] at h; cases h
  have nb := (ok.size ac).1
  rcases I.asleep i hi ac sd with ⟨_, i0, h⟩ | ⟨t, ht, h⟩
  · apply h
    rw [(ok.num i0 ac).1, nb]
    exact (count_full _ _).2 (by rw [e]; exact full i0)
  · rw [nb, e] at ht
    have se := V.sent (M.pos _) hi (j := t.target) (b := t.block) ht
    have := C.before hi ht (all _ _ _ _ hi ht)
    unfold Started at this; omega

theorem all_arrived (V : S.Valid) (I : Inv S M st) (hl : st.lost = false) (hn : st.net = []) :
    ∀ m, m < begun st → ∀ i s j b, i < S.members → S.outgoing (M.size m) i s = some ⟨j, b⟩ → Arrived st j m b := by
  have C := I.core
  intro m
  induction m using Nat.strongRecOn with
  | ind m outer =>
    intro hm i s
    induction s using Nat.strongRecOn generalizing i with
    | ind s inner =>
      intro j b hi h
      apply Classical.byContradiction; intro no
      have se := V.sent (M.pos _) hi h
      have j0 := (V.expected (M.pos _) se.1 se.2.2.2.2).1
      have low : ∀ k, k < S.members → ¬ (st.node k).messageNumber < m := fun k hk y =>
        not_behind V I hl hn (by omega) hk (outer _ y (by omega)) rfl
      have mj : (st.node j).messageNumber = m := by
        have := low j se.1; unfold Arrived at no; omega
      have rb : (st.node j).receivedBlocks b = false := by
        apply Classical.byContradiction; intro y; exact no (.inr ⟨mj.symm, by simpa using y⟩)
      have ns : ¬ Started st i m s := by
        intro y
        rcases C.after hi h y with y | ⟨_, _, y | ⟨_, _, _, y⟩⟩
        · exact no y
        · rw [hl] at y; cases y
        · rw [hn] at y; cases y
      have mi : (st.node i).messageNumber = m := by
        have := low i hi; unfold Started at ns; omega
      have le : (st.node i).sendStep ≤ s := by unfold Started at ns; omega
      have has : 0 < i → (st.node i).receivedBlocks b = true := by
        intro i0
        obtain ⟨t, k, ht, e⟩ := V.causal (M.pos _) i0 hi h
        have ex := V.expected (M.pos _) hi e
        rcases inner t ht k i b ex.2.1 ex.2.2.2.2.2 with y | y
        · omega
        · exact y.2
      have ok := C.node i hi
      have ac : (st.node i).active = true := by
        by_cases i0 : i = 0
        · subst i0; unfold begun at hm
          apply Classical.byContradiction; intro y; simp [y] at hm; omega
        · cases ok.recv (by omega) with
          | idle _ _ _ _ _ _ h => have := has (by omega); rw [h] at this; cases this
          | waiting _ h => exact h
          | finished h => exact h
      have sd : (st.node i).sending = false := by
        cases C.send i hi with
        | idle h => exact h
        | busy _ _ h => rw [hn] at h; cases h
        | lost h => rw [hl] at h; cases h
      have nb := (ok.size ac).1
      rcases I.asleep i hi ac sd with ⟨y, _⟩ | ⟨t, ht, y⟩
      · rw [nb, mi] at y; omega
      · rw [nb, mi] at ht
        have eq : (st.node i).sendStep = s := by
          apply Classical.byContradiction; intro z
          have := C.before hi ht (inner _ (by omega) i t.target t.block hi ht)
          unfold Started at this; omega
        rw [eq, h] at ht; cases ht
        rcases y with ⟨i0, y⟩ | y
        · rw [has i0] at y; cases y
        · simp only at y
          cases C.token j j0 se.1 with
          | granting _ _ _ _ z => rw [hn] at z; cases z
          | flying _ _ _ _ z => rw [hn] at z; cases z
          | lost z => rw [hl] at z; cases z
          | complete _ z => have := z b (by rw [mj]; exact se.2.1); rw [rb] at this; cases this
          | held s1 k c aw _ rd _ =>
              have a1 := aw.1; rw [mj] at a1
              have eq : s1 = s := by
                apply Classical.byContradiction; intro z
                by_cases l : s1 < s
                · have ex := V.expected (M.pos _) se.1 a1
                  rcases inner s1 l k j c ex.2.1 ex.2.2.2.2.2 with w | w
                  · omega
                  · rw [aw.2.1] at w; cases w.2
                · have := aw.2.2 s i b (by omega) (by rw [mj]; exact se.2.2.2.2)
                  rw [rb] at this; cases this
              rw [eq, se.2.2.2.2] at a1; cases a1
              rw [(rd i).2 rfl] at y; cases y
end progress

/-- **No deadlock.** If nothing was lost and nothing is on its way, then every member has
delivered every message that the root has started. -/
theorem progress (V : S.Valid) (two : 2 ≤ S.members) {st : State D} (h : Reachable S M st) (hl : st.lost = false) (hn : st.net = [])
    {i : Nat} (hi : i < S.members) :
    (st.node i).delivered = (List.range (begun st)).map fun m => (List.range (M.size m)).map fun b => some (M.text m b) := by
  have I := reachable_inv V two h
  have r := I.core.root i hi
  have : (st.node i).messageNumber = begun st := by
    apply Classical.byContradiction; intro y
    exact not_behind V I hl hn (by omega) hi (all_arrived V I hl hn _ (by omega)) rfl
  rw [← this]; exact (I.core.node i hi).out

/-! ### Termination -/

def weight : Packet D → Nat
  | .data .. => 2
  | _ => 1
def load (ps : List (Packet D)) : Nat := (ps.map weight).sum
def sum (f : Nat → Nat) : Nat → Nat
  | 0 => 0
  | n + 1 => sum f n + f n

theorem sum_change {f g : Nat → Nat} {i : Nat} (h : ∀ k, k ≠ i → f k = g k) (n : Nat) :
    if i < n then sum f n + g i = sum g n + f i else sum f n = sum g n := by
  induction n with
  | zero => simp [sum]
  | succ n ih =>
      unfold sum
      by_cases e : i = n
      · subst e; simp at ih ⊢; omega
      · rw [h n (fun x => e x.symm)]
        by_cases c : i < n
        · rw [ite_eq_left c] at ih; rw [ite_eq_left (by omega)]; omega
        · rw [ite_eq_right c] at ih; rw [ite_eq_right (by omega)]; omega

section termination
variable (S M)
/-- All steps of all messages before message `m`, and one more for each message. -/
def steps : Nat → Nat := sum fun m => S.totalSteps (M.size m) + 1
def place (nd : Node D) : Nat := steps S M nd.messageNumber + nd.sendStep
/-- How much the members can still do before the root starts another message. -/
def work (st : State D) : Nat := 5 * sum (fun i => steps S M (begun st) - place S M (st.node i)) S.members + load st.net
end termination

theorem steps_mono {a b : Nat} (h : a ≤ b) : steps S M a ≤ steps S M b := by
  induction h with
  | refl => exact Nat.le_refl _
  | step _ ih => unfold steps at *; simp only [sum]; omega

theorem load_append (a b : List (Packet D)) : load (a ++ b) = load a + load b := by simp [load]

theorem place_le {st : State D} {i : Nat} (C : Core S M st) (hi : i < S.members) : place S M (st.node i) ≤ steps S M (begun st) := by
  have r := C.root i hi
  have ok := C.node i hi
  unfold place
  by_cases a : (st.node i).active = true
  · have := (ok.size a).2
    have m := steps_mono (S := S) (M := M) (a := (st.node i).messageNumber + 1) (b := begun st) (r.2 a)
    have e : steps S M ((st.node i).messageNumber + 1) = steps S M (st.node i).messageNumber + (S.totalSteps (M.size (st.node i).messageNumber) + 1) := rfl
    omega
  · have := (ok.quiet (by simpa using a)).1
    have := steps_mono (S := S) (M := M) r.1; omega

theorem sendNext_load (i : Nat) (st : State D) :
    load (sendNext S i st).net + 5 * place S M (st.node i) ≤ load st.net + 5 * place S M ((sendNext S i st).node i) := by
  have s1 := (seek_spec (isOut S (st.node i).numBlocks i) (S.totalSteps (st.node i).numBlocks - (st.node i).sendStep) (st.node i).sendStep).1
  unfold sendNext
  simp only []
  split
  · simp [place]; omega
  · split
    · simp [place]; omega
    · split
      · simp [place]; omega
      · simp [place, load, weight]; omega

theorem arrive_load (j i total : Nat) (x : Option D) (st : State D) :
    load (arrive S j i total x st).net ≤ load st.net + 1 ∧
      place S M ((arrive S j i total x st).node j) = place S M (st.node j) := by
  have post : ∀ (nd : Node D) t, place S M (nd.post t) = place S M nd := fun _ _ => rfl
  have after : ∀ (nd : Node D) r, place S M (nd.postAfter S j r) = place S M nd := by
    intro nd r; unfold Node.postAfter; simp only []; split <;> rfl
  have store : ∀ (nd : Node D) s y, place S M (nd.store s y) = place S M nd := by
    intro nd s y; unfold Node.store; split <;> rfl
  unfold arrive
  split
  · exact ⟨by omega, rfl⟩
  · simp only []
    split
    · split
      · exact ⟨by simp, by rw [set_same]; exact store _ _ _⟩
      · exact ⟨by simp [load, weight], by rw [put_node, set_same, after]; exact store _ _ _⟩
    · split
      · exact ⟨by simp, by rw [set_same]; exact store _ _ _⟩
      · exact ⟨by simp [load, weight], by rw [put_node, set_same, after]; exact store _ _ _⟩

theorem finish_load {i : Nat} {st : State D} (C : Core S M st) (hi : i < S.members) (a : (st.node i).active = true) :
    load (finish S i st).net + 5 * place S M (st.node i) ≤ load st.net + 5 * place S M ((finish S i st).node i) := by
  have nb := ((C.node i hi).size a).1
  unfold finish
  simp only []
  split
  · next h =>
      have e : steps S M ((st.node i).messageNumber + 1) = steps S M (st.node i).messageNumber + (S.totalSteps (M.size (st.node i).messageNumber) + 1) := rfl
      have := h.2.1; rw [nb] at this
      unfold complete
      simp only []
      split
      · simp [place, e]; omega
      · simp [place, Node.post, e, load, weight]; omega
  · omega

/-- **Every execution ends**, unless the root keeps starting messages: each handler leaves
less work. With `progress`, every message therefore reaches every member. -/
theorem terminates (V : S.Valid) (two : 2 ≤ S.members) {st : State D} (h : Reachable S M st) {p : Packet D} {a b : List (Packet D)}
    (hn : st.net = a ++ p :: b) : work S M (handle S p { st with net := a ++ b }) < work S M st := by
  have I := reachable_inv V two h
  obtain ⟨i, hi, hd, same⟩ := handle_ok V I hn
  have ln : load st.net = load (a ++ b) + weight p := by rw [hn]; simp [load]; omega
  -- one member moves forward by at least as much as the network gains
  have move : load (handle S p { st with net := a ++ b }).net + 5 * place S M (st.node i) <
      load st.net + 5 * place S M ((handle S p { st with net := a ++ b }).node i) := by
    have ok := I.core.packet p (by rw [hn]; simp)
    have here : ∀ {l}, Handled S M l st (handle S p { st with net := a ++ b }) →
        load (handle S p { st with net := a ++ b }).net + 5 * place S M (st.node l) < load st.net + 5 * place S M ((handle S p { st with net := a ++ b }).node l) →
        load (handle S p { st with net := a ++ b }).net + 5 * place S M (st.node i) < load st.net + 5 * place S M ((handle S p { st with net := a ++ b }).node i) := by
      intro l hl m
      by_cases e : i = l
      · rw [e]; exact m
      · rw [hd.2.2.1 l (fun x => e x.symm)] at m
        rw [hl.2.2.1 i e]; omega
    cases p with
    | ready j k =>
        refine here (onReady_ok V I hn).1 ?_
        simp only [handle, onReady]
        have w : weight (Packet.ready (D := D) j k) = 1 := rfl
        generalize e : State.set _ k _ = st1
        have p1 : place S M (st1.node k) = place S M (st.node k) := by subst e; simp [place]
        have n1 : load st1.net = load (a ++ b) := by subst e; rfl
        split
        · have := sendNext_load (S := S) (M := M) k st1; omega
        · omega
    | data k j total c x =>
        refine here (onData_ok V I.core hn).1 ?_
        have w : weight (Packet.data (D := D) k j total c x) = 2 := rfl
        obtain ⟨j0, hj, _⟩ := arrival I.core hn
        have al := arrive_load (S := S) (M := M) j k total x { st with net := a ++ b }
        obtain ⟨c1, c2, c3, c4, _⟩ := arrive_core V I.core hn
        simp only [handle, onData]
        simp only [] at al
        generalize arrive S j k total x { st with net := a ++ b } = st1 at *
        have first : (st.node j).receiveStep = 0 → (st.node j).sending = false := by
          intro z
          cases (I.core.node j hj).recv j0 with
          | idle _ h => exact ((I.core.node j hj).quiet h).2
          | waiting _ _ h => omega
          | finished _ h => omega
        split
        · next h =>
            have s0 : (st1.node j).sending = false := by
              rcases h with h | h
              · rw [c4]; exact first h
              · exact h
            obtain ⟨d1, _, _, d4, _⟩ := sendNext_core V (st := st1) (by rw [set_sending s0]; exact c1) hj c3 (free c1 hj s0)
            have := sendNext_load (S := S) (M := M) j st1
            have := finish_load d1 hj d4
            omega
        · have := finish_load c1 hj c3; omega
    | sent k =>
        refine here (onSent_ok V I.core hn).1 ?_
        have w : weight (Packet.sent (D := D) k) = 1 := rfl
        obtain ⟨hk, ac, q, C'⟩ := settle_core I.core hn
        obtain ⟨d1, _, _, d4, _⟩ := sendNext_core V (st := { st with net := a ++ b }) C' hk ac q
        have := sendNext_load (S := S) (M := M) k { st with net := a ++ b }
        have := finish_load d1 hk d4
        simp only [handle, onSent]
        simp only [] at *
        omega
  have sc := sum_change (f := fun k => steps S M (begun st) - place S M ((handle S p { st with net := a ++ b }).node k))
    (g := fun k => steps S M (begun st) - place S M (st.node k)) (i := i) (fun k hk => by rw [hd.2.2.1 k hk]) S.members
  rw [ite_eq_left hi] at sc
  have p1 := place_le I.core hi
  have p2 := place_le hd.1 hi
  unfold work
  rw [same] at p2 ⊢
  omega

end Rdmc.Engine
