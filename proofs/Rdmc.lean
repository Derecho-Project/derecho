/-
RDMC, the one-to-many copy: the results in one place. README.md says what they cover.

The bound on `n` is that of the code: with 2^17 members or more, a shift in
`get_vertex_outgoing_transfer` exceeds 32 bits.

* Rdmc/Schedule.lean: what the engine needs from a schedule
* Rdmc/Binomial.lean: the binomial schedule provides it
* Rdmc/Engine.lean: the engine carries out any such schedule correctly
-/
import Rdmc.Binomial
import Rdmc.Engine
namespace Rdmc
open Engine

variable {D : Type} {n : Nat} {M : Messages D}

/-- Messages `0` to `k - 1`, complete. -/
def sent (M : Messages D) (k : Nat) : List (List (Option D)) :=
  (List.range k).map fun m => (List.range (M.size m)).map fun b => some (M.text m b)

/-- **Safety.** In a group of `n` members, whatever fails, each member has delivered the
root's messages from the first up to some point, in order, once each and unchanged. -/
theorem safe (two : 2 ≤ n) (bound : n < 2 ^ 17) {st : State D} (h : Reachable (Binomial.schedule n) M st) {i : Nat} (hi : i < n) :
    ∃ k, k ≤ begun st ∧ (st.node i).delivered = sent M k :=
  integrity (Binomial.valid n two (Nat.lt_trans bound (by decide))) two h hi

/-- **Progress.** If nothing fails, then once nothing is on its way every member has
delivered everything that the root has started. -/
theorem live (two : 2 ≤ n) (bound : n < 2 ^ 17) {st : State D} (h : Reachable (Binomial.schedule n) M st)
    (whole : st.lost = false) (quiet : st.net = []) {i : Nat} (hi : i < n) : (st.node i).delivered = sent M (begun st) :=
  progress (Binomial.valid n two (Nat.lt_trans bound (by decide))) two h whole quiet hi

/-- And that moment comes: each event leaves less work, and work is a natural number. -/
theorem ends (two : 2 ≤ n) (bound : n < 2 ^ 17) {st : State D} (h : Reachable (Binomial.schedule n) M st) {p : Packet D}
    {a b : List (Packet D)} (e : st.net = a ++ p :: b) :
    work (Binomial.schedule n) M (handle (Binomial.schedule n) p { st with net := a ++ b }) < work (Binomial.schedule n) M st :=
  terminates (Binomial.valid n two (Nat.lt_trans bound (by decide))) two h e
end Rdmc
