# CSC 3351 Operating Systems Honors Project — Individual Postmortem

> **Author:** Solo contributor (Builder + Verifier)

## 1. Project Overview & Scope Reflection
- What was planned vs. what was delivered across the builder (`lamportkv/`, `experiments/`) and verifier (`tla/`, trace & history checkers) tracks.
- Time breakdown across design, implementation, formal verification, debugging, and benchmarking.

## 2. What Went Well
- Benefits of writing the TLA+ specification alongside the Python implementation (e.g., clarifying exact `maxBal` vs. `maxVBal` semantics before coding `paxos.py`).
- Value of structured Lamport JSONL traces for diagnosing subtle concurrency and message-reordering issues.

## 3. Challenges & Bugs Encountered
- **Protocol / Consensus Bugs:** (e.g., ballot tie-breaking, stale promise handling, quorum counting, dueling proposers).
- **Networking / `asyncio` Issues:** (e.g., TCP framing, partial reads, reconnect behavior after crashes/partitions).
- **Verification Challenges:** (e.g., TLC state-space explosion tuning, distinguishing safety vs. liveness under partitions, client history linearizability edge cases).

## 4. Lessons Learned (Solo Builder + Verifier Perspective)
- Trade-offs of switching hats between building and adversarial testing/verification.
- Key operating systems and distributed systems takeaways (logical vs. physical time, quorum intersection, asynchronous failure models).

## 5. What I Would Do Differently Next Time
- Concrete architectural, testing, or workflow improvements if starting fresh.
