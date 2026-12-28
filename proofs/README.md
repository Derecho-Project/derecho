# Proofs

Proofs in [Lean 4](https://lean-lang.org) about RDMC and about the rules by which Derecho orders messages and ends a view. A computer
has checked them. They use no libraries.

They hold for every group size, every message size, every order of events and every combination of failures. They are about models of
the code, not the code itself.

## Results

| File | Theorem | Meaning |
|---|---|---|
| [Rdmc.lean](Rdmc.lean) | `safe` | Whatever a member has delivered are the root's messages from the first up to some point, in order, once each and unchanged. This holds even if members or connections fail. |
| | `live`, `ends` | If nothing fails, every message reaches every member. There is no deadlock and no missed wake-up. |
| [Rdmc/Binomial.lean](Rdmc/Binomial.lean) | `valid` | In the binomial schedule, each send has a matching receive, no member sends a block before it has it, and each member receives each block exactly once. |
| [Rdmc/Engine.lean](Rdmc/Engine.lean) | `checks_hold` | Every block finds a buffer that was posted for it, and has the number that `receive_block` asserts. |
| [Multicast.lean](Multicast.lean) | `frontier_spec` | The formula for `new_seq_num` in `receiver_function` is right. |
| | `virtual_synchrony` | When a view ends, all members that go on have delivered the same messages in the same order. These include every message that anyone delivered, even a member that has crashed. |
| [TrimAgreement.lean](TrimAgreement.lean) | `agreement`, `recoverable` | No two members act on different ragged trims, even if leaders fail or are suspected wrongly. A majority can recover the trim after a restart. |
| [RaggedTrim.lean](RaggedTrim.lean) | | Why the rule in the current code does not guarantee this. |

**`TrimAgreement.lean` describes the protocol of pull request #292, not the one in the current code.** `virtual_synchrony` depends on
it. That file and `RaggedTrim.lean` are the same here as in #292.

## Check them

[Install Lean](https://lean-lang.org/install). It downloads the right version by itself.

```sh
cd proofs
lake build
```

This takes about 20 seconds.

## How close the models are to the code

**RDMC: compared by a test.** The definitions follow `schedule.cpp` and `group_send.cpp` function by function.
[compare.sh](compare/compare.sh) runs the real C++ on a simulated network, with events in random order, and requires the model to do
the same at every event. It compares about 450,000 lines.

```sh
proofs/compare/compare.sh BUILD_DIRECTORY     # a directory in which Derecho was configured with CMake
```

It needs the RDMC fixes in pull request #291. Without them it reports that RDMC accepts a second message while the first still waits for
its receiver. The first is then lost.

**Derecho: compared by reading only.** These models follow the logic of the code but leave out much of it.

## Not covered

* RDMC after a failure: it stops, and the group needs a new view.
* Whether a view change finishes, how the next view is chosen, persistence and restart.
* Libfabric, verbs, the network card, threads and locks. The models assume that a handler runs without interruption, which `monitor`
  ensures, and that data arrives unchanged.
* Lengths in bytes: the RDMC model counts whole blocks.
* Numbers that overflow. RDMC's schedule is right up to 131,071 members. With more, `neighbor << log2_num_members` exceeds 32 bits.
  `message_id_t` limits a view to 2^31 messages, including null messages.

## Related work

The [Derecho paper](https://dl.acm.org/doi/10.1145/3302258) (ACM TOCS 2019) argues that the protocol is correct. Shivam, Paladugu and
Liu wrote a complete executable [specification in DistAlgo](https://arxiv.org/abs/2305.12040) (2023), checked it while running, and
corrected several errors in the pseudocode. Those works cover the whole protocol. These proofs cover less of it.
