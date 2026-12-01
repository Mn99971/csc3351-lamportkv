# LamportKV — Individual Postmortem & Reflection

**Course:** CSC 3351 — Operating Systems (Honors Project), Fall 2026  
**Instructor:** Dr. Amine Abouomar  
**Repository:** `csc3351-lamportkv`  
**Author:** Solo contributor covering **both Builder and Verifier roles**

---

## 1. Project Overview & Scope Reflection

For this honors project, I executed both the **Builder** and **Verifier** tracks solo from start to finish rather than splitting the implementation and verification across two people. Every planned milestone was delivered and verified end-to-end:

| Track | Planned Deliverables | What Was Actually Delivered |
|---|---|---|
| **Builder** | Lamport clock, causal trace logger, Single-Decree & Multi-Paxos KV store, TCP cluster CLI, fault-injection proxy, benchmark suite | `lamportkv/clock.py`, `lamportkv/trace.py`, `lamportkv/paxos.py`, `lamportkv/node.py`, `lamportkv/client.py`, `experiments/fault_proxy.py`, `experiments/run_experiments.py` |
| **Verifier** | TLA+ Single-Decree Paxos model + intentional bug counterexample, automated causal-trace and history consistency checks, empirical fault-vs-baseline evaluation | `tla/SingleDecreePaxos.tla` (+ `.cfg`), `tla/SingleDecreePaxos_Buggy.tla` (+ `.cfg`), `verify_clock_condition`, `check_history_consistency`, 21 passing tests across `tests/test_clock.py`, `tests/test_trace.py`, and `tests/test_paxos_cluster.py`, plus `results/` CSVs, charts, and merged JSONL traces |

Doing both roles solo increased total engineering scope, especially around writing realistic fault-injection tests and wiring end-to-end verification, but it paid off in tight alignment between the formal TLA+ state variables (`maxBal`, `maxVBal`, `maxVal`) and the Python implementation (`SlotState.max_bal`, `accepted_bal`, `accepted_cmd`).

---

## 2. What Worked Well

### 2.1 Co-Designing the TLA+ Spec Alongside `lamportkv/paxos.py`
Writing `tla/SingleDecreePaxos.tla` in parallel with `lamportkv/paxos.py` prevented several classic Paxos bugs before they ever entered Python:
- **Separating `maxBal` from `maxVBal`:** It is easy to mistakenly think an acceptor only needs a single "last ballot" field. Formalizing `maxBal` (highest *promised* ballot) separately from `(maxVBal, maxVal)` (highest *accepted* ballot and value) made the Phase 1b `Promise` payload and Phase 2a P2c safe-value selection rule completely unambiguous.
- **Validating Our Own Safety Checks with `SingleDecreePaxos_Buggy.tla`:** Intentionally removing `m.bal >= maxBal[a]` in `Phase2b(a)` and watching TLC produce a concrete 13-state counterexample (`Chosen = {v1, v2}`) gave me high confidence that the `Agreement` invariant was neither vacuous nor misconfigured—and motivated writing the matching unit test `test_acceptor_rejects_stale_accept_below_promised_ballot` in `tests/test_paxos_cluster.py`.

### 2.2 Keeping `MultiPaxosEngine` Completely Transport-Agnostic
Designing `MultiPaxosEngine` (`lamportkv/paxos.py`) so every method (`start_proposal`, `handle_message`) is synchronous and simply returns a `list[PaxosMessage]` instead of touching sockets directly was the single best architectural decision in the project:
- Protocol invariants—P2c adoption (`test_p2c_proposer_adopts_highest_accepted_value_from_promise_quorum`), stale `Accept` rejection (`test_acceptor_rejects_stale_accept_below_promised_ballot`), and out-of-order `Decide` buffering (`test_slots_apply_strictly_in_order`)—could be tested deterministically in milliseconds without flakiness or timing hacks.
- Networking, retries, timeouts, and fault routing remained cleanly isolated inside `LamportKVNode` (`lamportkv/node.py`) and `FaultProxy` (`experiments/fault_proxy.py`).

### 2.3 Structured Lamport JSONL Traces as a Debugging X-Ray
Streaming every event as `(event_id, lamport_ts, node_id, event_type, payload, causal_deps)` and verifying `verify_clock_condition(..., strict_deps=True)` across merged node + proxy logs transformed debugging:
- Whenever a fault test stalled or behaved unexpectedly, sorting the merged JSONL trace by `(lamport_ts, node_id, event_id)` immediately revealed the exact causal chain—who sent what, which message `fault-proxy` dropped or duplicated, and why a slot advanced or retried.
- Running `strict_deps=True` in both unit tests and all 5 experiment scenarios acted as a continuous integrity guard against dropped causal links, missing `sender_event_id` headers, or non-monotonic clock resets.

---

## 3. Challenges, Edge Cases & Debugging Lessons

### 3.1 Crash & Partition Catch-Up Edge Cases
Getting `crash_restart` and `partition_heal` to achieve **100% convergence** and **0 Lamport Clock Condition violations** required solving three subtle problems:

1. **Monotonic Lamport Clocks Across Node Restarts:** When a crashed node restarts from a fresh `LamportKVNode` instance in memory, initializing its `LamportClock` back to `0` would emit duplicate `event_id`s (e.g., `n1:1` a second time) and break `verify_clock_condition` (`Duplicate event_id detected`). In `FaultProxy.restart_node()` (`experiments/fault_proxy.py`, lines 372–387), I solved this by tracking `meta.last_clock_time` on crash, logging `node_restart`, and seeding the recovered node with `initial_clock_time = max(meta.last_clock_time, restart_ev.lamport_ts)`. In `results/traces/crash_restart_merged.jsonl`, this cleanly produces `n1:84` (`node_crash`) $\rightarrow$ `fault-proxy:85` $\rightarrow$ `fault-proxy:86` $\rightarrow$ `n1:87` (`node_recover`), preserving strict monotonicity.
2. **Catch-Up Sync Without Stale State (`sync_request` / `build_decide_message`):** Because Paxos commits once any **majority** (2 of 3) accepts, a crashed or partitioned minority replica misses every `decide` broadcast during the fault window. Adding `sync_from_peers()` (`lamportkv/node.py`, lines 218–237) and `build_decide_message()` (`lamportkv/paxos.py`, lines 439–464) allows a recovering node to ask peers for all committed slots starting from its `next_apply_slot` (`from_slot=1` after a volatile crash-restart, or `from_slot=7` after healing a partition in `partition_heal`). Even under `drop_dup_reorder`, a final `sync_from_peers()` after clearing drops ensures a replica whose last `decide` packet was dropped still converges.
3. **Fail-Stop Crash vs. Partitioned Leader Latency:** In `crash_restart`, killing leader `n1` closed its listening socket, so the client immediately received `ConnectionRefusedError` and failed over to `n2` in **49.33 ms**. In `partition_heal`, however, isolated `n1` remained alive and kept accepting the client's TCP connection while all peer messages were dropped by `FaultProxy`. The client had to wait for its entire RPC timeout (`op_timeout = 1.2s`, yielding the **1218.64 ms** spike on op 7 in `results/latency_timeline.png`) before failing over to `{n2, n3}`. Tuning `op_timeout` tightly (`1.2s`) for crash/partition runs kept failover responsive without falsely timing out healthy operations.

### 3.2 Quorum, Ballot & Safety Logic Nuances
1. **Strict Tie-Breaking & Ballot Advancement:** Using `(round_num, proposer_id)` in `Ballot` guarantees uniqueness across nodes, and computing `next_ballot_for_slot()` from the maximum of `_highest_round`, `slot.max_bal`, `slot.accepted_bal`, `slot.proposing_bal`, and `slot.rejected_higher_bal` prevents a proposer from looping on stale round numbers after receiving a `nack`.
2. **Subtle Real-World Edge Case Discovered in `drop_dup_reorder` Traces (Duplicate `Prepare` $\rightarrow$ Extra Slot):** Inspecting `results/operations_raw.csv` and `results/traces/drop_dup_reorder_merged.jsonl` revealed a fascinating edge case on op 17 (`put(k0, drop_dup_reorder-v16)`, latency **96.46 ms**, assigned `slot=18` instead of `slot=17`):
   - `FaultProxy` duplicated `n1`'s `prepare` for slot 17 (`ballot=(17, n1)`) to `n2`.
   - `n2` promised the first copy (`max_bal=(17, n1)`), and then **nacked** the duplicate copy (`n2:230`, `prepare_nack`) because `_handle_prepare()` checks strict inequality `msg.ballot > slot.max_bal` (`lamportkv/paxos.py`, line 505).
   - Meanwhile, `n1` already achieved quorum and committed/applied slot 17 (`n1:238`, `n1:239`), *just after* the duplicate-induced `nack` (`n1:236`) woke `propose_command()`'s `nack_event` and triggered a backoff retry!
   - Because `propose_command()` only checked `self._applied_requests` *before* entering its `while` loop (`lamportkv/node.py`, lines 331–332) rather than on each retry iteration, `n1` moved to `next_uncommitted_slot()` (slot 18) and re-proposed the same idempotent `put`.
   - Safety, linearizability, and convergence all still held (0 violations), because `put` is idempotent and both slots applied identically across all replicas—but this trace finding directly identifies two clean improvements listed in Section 5!
3. **Linearizable Reads via Paxos Slots:** Early in design, it is tempting to serve `get(key)` directly from the leader's local dictionary. Under a network partition, however, an isolated former leader (`n1`) would serve **stale reads** after `{n2, n3}` moved ahead. Routing `get` through a committed Paxos slot eliminates stale reads completely, at the cost of paying a consensus round-trip on reads.

### 3.3 `asyncio` Networking & Local Environment Notes
- **Python 3.12+ `asyncio.Server.wait_closed()` Shutdown Hang:** A notable Python 3.12+ behavior change is that `server.wait_closed()` waits until **all active client/peer connections** have finished closing. Because `LamportKVNode` keeps persistent outbound peer connections in `_peer_writers`, calling `server.close(); await server.wait_closed()` during a simulated crash or test teardown hung indefinitely until I explicitly tracked `_inbound_writers` and `_conn_tasks`, closed every inbound writer, and cancelled connection handlers *before* awaiting `wait_closed()` (`lamportkv/node.py`, lines 273–302, and `experiments/fault_proxy.py`, lines 224–248).
- **Framing & Partial Reads:** Using newline-delimited JSON with `StreamReader.readline()` cleanly solved TCP stream message-boundary framing without custom length-prefix parsers, and per-peer `asyncio.Lock` guards prevented interleaved bytes when multiple Paxos replies were dispatched concurrently.
- **Local Toolchain & Headless Environment Notes:**
  - Setting `matplotlib.use("Agg")` in `experiments/run_experiments.py` ensured PNG chart generation works reliably in headless Linux/CI terminals without an X11 display.
  - Because `results/*.csv`, `results/*.png`, and `results/*.jsonl` are gitignored to keep the repository clean, `matplotlib` must be installed in the local Python 3.11+ environment (`pip install -e ".[dev]"`) before running `python3 -m experiments.run_experiments`.
  - Running TLC locally requires OpenJDK (`java`) plus `tla2tools.jar`. Bounding `MaxBallot = 2`, `Acceptors = {a1, a2, a3}`, and `Values = {v1, v2}` kept exhaustive BFS verification fast (~5s, 3,921 distinct states) while still exercising concurrent proposals and quorum intersection; raising `MaxBallot` to 3+ grows the message powerset (`msgs`) rapidly due to TLA+ set-state explosion.

---

## 4. Lessons Learned (Solo Builder + Verifier Perspective)

- **Switching Hats Demands Adversarial Discipline:** When acting as both Builder and Verifier, there is a natural bias to test only the "happy path" you already know your code handles. Writing `SingleDecreePaxos_Buggy.tla`, building `FaultProxy` to inject drops/duplicates/reordering/partitions, and enforcing `strict_deps=True` in `verify_clock_condition` forced me to test the system adversarially—which is how I caught the `wait_closed()` hang, clock monotonicity across restarts, and the duplicate-`Prepare` Nack retry behavior.
- **Logical Time vs. Physical Time in Practice:** Seeing `wall_time_ns` differ slightly across coroutines while `lamport_ts` and `causal_deps` formed an exact, violation-free partial order across 2,249 events made Lamport's 1978 paper concrete rather than theoretical.
- **Quorum Intersection Is the Heart of Fault Tolerance:** Watching a 3-node cluster lose its leader (`n1`) via crash or partition, keep serving linearizable writes on `{n2, n3}`, and then cleanly reintegrate `n1` on recovery reinforced why `floor(N/2) + 1` majority intersection—not leader infallibility—is what guarantees safety.

---

## 5. Concrete Next Improvements

If I were continuing `LamportKV` beyond CSC 3351, I would prioritize these specific upgrades:

1. **Fix the Duplicate-`Prepare` Retry Edge Case:**
   - Re-check `if command.req_id and req_key in self._applied_requests:` at the top of each `while` iteration inside `LamportKVNode.propose_command()` so an already-committed command never re-proposes into a second slot after a spurious `nack`.
   - Ignore `nack` messages whose `highest_bal == slot.proposing_bal` (caused by a duplicated `Prepare` of the proposer's own ballot), or handle identical-ballot `Prepare` idempotently in `_handle_prepare()` by re-sending `Promise` when `msg.ballot == slot.max_bal` (which remains safe in Paxos because the promise does not weaken `max_bal`).
2. **True Steady-State Multi-Paxos (Single-RTT Fast Path):** Run Phase 1 (`Prepare`/`Promise`) once per leader term for all subsequent slots rather than on every slot, halving steady-state latency and doubling baseline throughput.
3. **Persistent Write-Ahead Log (WAL) & Snapshots:** Persist `(max_bal, accepted_bal, accepted_cmd)` and committed entries to disk with `fsync()` before sending `Promise`/`Accepted` so the cluster stays safe even across correlated full-cluster restarts, and compact older slots into KV snapshots.
4. **Connection Pooling in `FaultProxy`:** Reuse persistent outbound TCP connections per destination inside `FaultProxy._deliver()` instead of opening a fresh socket per forwarded message, reducing baseline proxy overhead during higher-throughput benchmarks.
5. **Multi-Client Concurrent Linearizability & Multi-Paxos TLA+ Spec:** Add concurrent multi-client workloads verified by a Wing–Gong linearizability checker, and extend `SingleDecreePaxos.tla` to model multi-slot log replication with symmetry sets (`SYMMETRY`) in TLC to check larger ballot bounds without state explosion.
