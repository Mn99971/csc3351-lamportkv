# LamportKV — Joint Technical Report (Builder & Verifier)

**Course:** CSC 3351 — Operating Systems (Honors Project), Fall 2026  
**Instructor:** Dr. Amine Abouomar  
**Repository:** `csc3351-lamportkv`  
**Author & Role Disclosure:** Solo implementation covering **both Builder and Verifier responsibilities** end-to-end.

> **Solo Role Coverage Summary**
> - **Builder Role:** Designed and implemented Lamport logical clocks (`lamportkv/clock.py`), structured causal JSONL tracing (`lamportkv/trace.py`), the transport-agnostic Single-Decree & Multi-Paxos consensus engine and deterministic KV state machine (`lamportkv/paxos.py`), asynchronous TCP replica nodes and client driver (`lamportkv/node.py`, `lamportkv/client.py`), and the configurable TCP fault-injection proxy and experiment runner (`experiments/fault_proxy.py`, `experiments/run_experiments.py`).
> - **Verifier Role:** Authored the TLA+ formal specification of Single-Decree Paxos (`tla/SingleDecreePaxos.tla`) and an intentionally buggy Phase 2b variant (`tla/SingleDecreePaxos_Buggy.tla`), ran exhaustive TLC model checking and counterexample analysis, built the offline Lamport Clock Condition verifier (`verify_clock_condition`) and client history linearizability checker (`check_history_consistency`), wrote 21 unit and real-TCP integration tests (`tests/`), and evaluated latency, throughput, convergence, and safety across baseline and fault-injection workloads.

---

## 1. Executive Summary

`LamportKV` is a fault-tolerant, replicated key-value store built in Python (`asyncio`) that combines three foundational pillars of distributed operating systems:

1. **Logical Time & Causal Observability:** Every replica, client, and fault proxy maintains a Lamport logical clock and streams structured JSONL trace records containing explicit causal dependencies. After any run—even under crashes, partitions, or reordered traffic—traces from all processes can be merged into a deterministic total order and automatically verified against Lamport's Clock Condition.
2. **Consensus-Backed State Machine Replication (Multi-Paxos):** Client `put(key, value)` and `get(key)` operations are assigned to totally ordered log slots (`1, 2, 3, ...`) via per-slot Single-Decree Paxos. Each replica applies committed slots strictly in ascending slot order, guaranteeing identical state across all non-faulty and recovered replicas.
3. **Formal Verification Paired with Empirical Fault Injection:** The single-decree consensus core is formally modeled in TLA+ and exhaustively checked with TLC, while the running TCP cluster is subjected to network delay/jitter, packet drop/duplication/reordering, leader crash/restart, and symmetric network partitions through an intercepting TCP proxy.

### Key Verified Findings

| Verification / Evaluation Dimension | Artifact / Tool | Result |
|---|---|---|
| **Formal Model Checking (Valid Spec)** | `tla/SingleDecreePaxos.tla` + TLC 2.19 | **PASS** — `TypeOK`, `Agreement`, `Validity` hold across all **3,921 distinct states** (23,839 generated, diameter 17, 5s) |
| **Formal Counterexample (Buggy Spec)** | `tla/SingleDecreePaxos_Buggy.tla` + TLC 2.19 | **CAUGHT** — Omitting `m.bal >= maxBal[a]` in `Phase2b` violates `Agreement` (`Chosen = {v1, v2}`) in a **13-state counterexample** |
| **Automated Unit & TCP Integration Suite** | `tests/test_clock.py`, `tests/test_trace.py`, `tests/test_paxos_cluster.py` | **21/21 tests passing** (3-node & 5-node TCP clusters, P2c safety, Phase 2b guard, fault proxy, crash/partition recovery) |
| **Empirical Fault Suite (5 Scenarios)** | `experiments/run_experiments.py` → `results/experiment_summary.csv` | **100% operation success (18/18 per scenario)**, **100% replica KV convergence**, **0 linearizability violations**, **0 Lamport Clock Condition violations** across 2,249 total merged trace events |
| **Baseline vs. Fault Performance** | `results/latency_throughput_comparison.png`, `results/latency_timeline.png` | Baseline achieves **93.60 ops/s** (p50 **10.19 ms**, p95 **13.15 ms**); injected `delay_jitter` drops throughput to **11.42 ops/s** (p50 **86.98 ms**); `partition_heal` hits a **1218.64 ms** max failover spike (p95 **218.17 ms**, **10.00 ops/s**) while preserving full safety |

---

## 2. System Architecture (Builder Role)

### 2.1 High-Level Component Layout

`LamportKV` cleanly separates **pure consensus logic** from **asynchronous TCP networking** and **fault injection**. This layered architecture allows consensus safety rules to be unit-tested deterministically without sockets, while running the exact same engine over real TCP connections in integration tests and fault benchmarks.

```text
+-----------------------------------------------------------------------------+
|                        LamportKVClient (lamportkv/client.py)                |
|  - LamportClock("client-1"), sequential req_id, OperationRecord history     |
|  - Leader redirect handling & automatic peer failover on timeout/crash      |
+--------------------------------------+--------------------------------------+
                                       | Newline-delimited JSON over TCP
                                       v
+-----------------------------------------------------------------------------+
|                        LamportKVNode (lamportkv/node.py)                    |
|  - Asyncio TCP server & per-peer outbound connection pool with backoff      |
|  - Proposal loop (propose_command), leader tracking, sync_request catch-up  |
|  - Owns: MultiPaxosEngine + LamportClock + TraceLogger                      |
|                                                                             |
|    +-------------------------------------------------------------------+    |
|    |              MultiPaxosEngine (lamportkv/paxos.py)                |    |
|    |  - Transport-agnostic: returns outbound list[PaxosMessage]        |    |
|    |  - Per-slot SlotState (max_bal, accepted_bal, accepted_cmd, ...)  |    |
|    |  - Enforces P1b / P2a (P2c) / P2b guards & in-order KV apply      |    |
|    +-------------------------------------------------------------------+    |
+--------------------------------------+--------------------------------------+
                                       | Peer RPCs (direct or via --proxy)
                                       v
+-----------------------------------------------------------------------------+
|                       FaultProxy (experiments/fault_proxy.py)               |
|  - Intercepts peer-to-peer JSON envelopes carrying target_host/target_port  |
|  - Injects: drop (rule/probabilistic), delay/jitter, duplicate, reorder,    |
|             symmetric/asymmetric partitions, and node crash/restart         |
|  - Records every injected fault with its own LamportClock & TraceLogger     |
+-----------------------------------------------------------------------------+
```

### 2.2 Lamport Logical Clocks & the Clock Condition (`lamportkv/clock.py`)

#### Why Logical Clocks Exist
In a distributed system running across independent processes or machines, physical wall clocks (`time.time()`) drift and cannot be trusted to determine whether event $a$ caused event $b$. Even on a single machine running multiple processes or `asyncio` tasks, OS scheduling and buffered writes can make wall-clock timestamps appear misleading. Leslie Lamport's 1978 paper solved this by defining the **happens-before** partial order ($a \rightarrow b$) directly from local program order and message send/receive pairs, and tracking it with a simple monotonically increasing integer counter—a **Lamport logical clock**.

#### How `LamportClock` and `LamportTimestamp` Work
`lamportkv/clock.py` implements Lamport's two clock update rules inside the thread-safe `LamportClock` class (protected by `threading.Lock`):

1. **IR1 — Local / Send Event (`tick()` and `send_event()`):** Before any internal event or outgoing message transmission on node $P_i$, the clock increments strictly by one:
   $$C_i \leftarrow C_i + 1$$
   When sending a message, the resulting integer `lamport_ts` is attached to the wire envelope.
2. **IR2 — Receive Event (`on_receive(remote_ts)`):** When node $P_j$ receives a message carrying timestamp `remote_ts`, it advances its clock to strictly exceed both its local time and the sender's timestamp:
   $$C_j \leftarrow \max(C_j, \text{remote\_ts}) + 1$$

Together, IR1 and IR2 guarantee **Lamport's Clock Condition**:
$$\forall a, b:\quad a \rightarrow b \implies C(a) < C(b)$$

Because concurrent events on different nodes can share the same integer `time`, `LamportTimestamp(time: int, node_id: str)` extends the partial order into a strict **total order** by comparing `time` first and breaking ties lexicographically by `node_id` (e.g., `(1, "n1") < (1, "n2") < (2, "n1")`). Convenience helpers `stamped_tick()`, `stamped_send()`, and `stamped_receive(remote_ts)` return immutable `LamportTimestamp` instances directly.

### 2.3 Structured Causal JSONL Tracing (`lamportkv/trace.py`)

#### Why Causal Tracing Exists
When debugging consensus protocols under packet drops, reordering, or partitions, unstructured `print()` logs are nearly impossible to stitch together across replicas. `lamportkv/trace.py` turns every protocol transition into a machine-verifiable causal graph exported as JSON Lines (`.jsonl`), enabling both human postmortem inspection and automated invariant verification.

#### Trace Schema & Causal Linking
Each `TraceEvent` record contains:
- `event_id`: Deterministic unique ID formatted as `"<node_id>:<lamport_ts>"` (e.g., `"n1:241"`). Because every logged event strictly advances the node's Lamport clock, `event_id` is unique across a node's lifetime (including across restarts, as enforced by `FaultProxy.restart_node`).
- `lamport_ts`: Logical clock value when the event occurred.
- `node_id`: Emitting replica (`n1`, `n2`, `n3`, ...) or `fault-proxy`.
- `event_type`: Canonical `EventType` enum covering `node_start`, `node_crash`, `node_recover`, `client_invoke`, `client_response`, `paxos_prepare`, `paxos_promise`, `paxos_accept`, `paxos_accepted`, `paxos_decide`, `kv_apply`, `msg_send`, `msg_recv`, `msg_drop`, `fault_inject`, and `local`.
- `payload`: Event-specific JSON dictionary (slot, ballot, command, sender/receiver, fault parameters, etc.).
- `causal_deps`: Tuple of upstream `event_id` strings that causally precede this event:
  - **Intra-node program order:** `TraceLogger.record()` automatically prepends `self._last_event_id` (when `include_local_prev=True`), chaining every event on a node to its immediate predecessor.
  - **Cross-node message causality:** Every `PaxosMessage` and `sync_request` carries both `lamport_ts` and `sender_event_id`. When a receiver calls `log_receive(remote_ts=..., sender_event_id=...)`, `TraceLogger` updates the clock via `on_receive(remote_ts)` and appends `sender_event_id` to `causal_deps`.
- `wall_time_ns`: Optional nanosecond wall timestamp (`time.time_ns()`) recorded strictly for latency analysis and never used for causal ordering.

#### Offline Trace Merging & Verification
- `merge_traces(paths)` loads per-node and proxy `.jsonl` files and sorts all events globally by `TraceEvent.sort_key = (lamport_ts, node_id, event_id)`.
- `verify_clock_condition(events, strict_deps=True)` validates three invariants across the merged trace:
  1. Every `event_id` is globally unique (catches a clock failing to advance strictly on a node or resetting on restart).
  2. When `strict_deps=True`, every referenced `dep_id` in `causal_deps` exists in the merged trace (no dangling causal references).
  3. For every event $e$ and every dependency $d \in e.\text{causal\_deps}$, $C(d) < C(e)$ holds strictly.

### 2.4 Single-Decree Paxos & Multi-Paxos Replicated KV Store (`lamportkv/paxos.py`)

#### Why Multi-Paxos Exists
A replicated key-value store must make all replicas execute the exact same sequence of operations in the exact same order, even if messages are delayed, duplicated, reordered, or dropped, or if a minority of replicas crash or become partitioned. **Single-Decree Paxos** solves agreement for a single immutable decision; **Multi-Paxos** runs an independent Single-Decree Paxos instance for each numbered log slot (`slot 1, slot 2, ...`), turning single-value consensus into a replicated command log.

#### Core Data Structures & Ballot Total Ordering
- **`Ballot(round_num: int, proposer_id: str)`:** Totally ordered by `round_num` first, breaking ties lexicographically by `proposer_id`. Because `proposer_id` is unique per node, two distinct proposers can never issue the same ballot—a prerequisite for Paxos safety. `next_ballot_for_slot(slot_num)` computes `max(highest_round, slot.max_bal, slot.accepted_bal, slot.proposing_bal, slot.rejected_higher_bal) + 1` so retries always advance past any rejected ballot.
- **`KVCommand(op, key, value, client_id, req_id)`:** Represents deterministic `put(key, value)` or `get(key)` operations. Routing `get` through the replicated Paxos log (rather than reading stale local state) guarantees **linearizable reads**, even if a partitioned former leader receives a client read request.
- **`SlotState`:** Stores each slot's acceptor variables (`max_bal`, `accepted_bal`, `accepted_cmd`—directly mirroring `maxBal`, `maxVBal`, `maxVal` in `SingleDecreePaxos.tla`), proposer tracking (`proposing_bal`, `proposed_cmd`, `promises`, `phase2_sent`), and learner/apply state (`accepted_by`, `committed`, `committed_cmd`, `applied`, `apply_result`).
- **Majority Quorums:** For a cluster of $N$ nodes, `quorum_size = (N // 2) + 1` (quorum 2 for 3 nodes; quorum 3 for 4 or 5 nodes). Any two majority quorums intersect in at least one acceptor, guaranteeing that a newly elected proposer's Phase 1 quorum overlaps with any previously committed Phase 2 quorum.

#### Protocol Flow per Slot
```text
Proposer (e.g., n1)                 Acceptors (n1 self + peers n2, n3)
  |                                            |
  |-- Phase 1a: Prepare(slot, bal) ----------->|  (start_proposal)
  |                                            |  If bal > max_bal:
  |                                            |    max_bal := bal
  |<-- Phase 1b: Promise(bal, acc_bal, acc_cmd)|  Else: reply Nack(highest_bal=max_bal)
  |                                            |
  | [Quorum of Promises collected]             |
  | P2c Safe-Value Rule:                       |
  |   If any Promise reported accepted_cmd,    |
  |   adopt cmd with highest accepted_bal;     |
  |   otherwise propose own KVCommand.         |
  |                                            |
  |-- Phase 2a: Accept(slot, bal, cmd) ------->|  (_record_promise)
  |                                            |  Safety guard: bal >= max_bal
  |                                            |  If true: max_bal = accepted_bal = bal,
  |                                            |           accepted_cmd = cmd
  |<-- Phase 2b: Accepted(slot, bal, cmd) -----|  Else: reply Nack(highest_bal=max_bal)
  |                                            |
  | [Quorum of Accepted votes collected]       |
  | Mark slot committed; broadcast Decide ---> |  (_record_accepted)
  | Apply contiguous slots in order (1,2,3...) |  (_apply_ready_slots -> KV_APPLY)
```

#### Strict In-Order State Machine Application
Because messages can be reordered or delayed across slots, a replica may learn `decide` for slot $k+1$ before slot $k$. `_apply_ready_slots()` advances a contiguous watermark `next_apply_slot` (starting at `1`), applying slot $k$ to `self._kv` and firing `on_apply` **only** once every slot $1 \dots k-1$ has already been committed and applied. This guarantees deterministic convergence across all replicas regardless of `decide` arrival order (directly tested by `test_slots_apply_strictly_in_order`). Additionally, `_record_accepted` and `_handle_decide` contain runtime assertions that raise `RuntimeError` if two conflicting commands were ever committed to the same slot.

### 2.5 Asyncio TCP Networking, Leader Routing & Recovery (`lamportkv/node.py`, `lamportkv/client.py`)

- **Wire Framing & Transport (`LamportKVNode`):** All peer RPCs, client requests, status queries, and catch-up sync requests use **newline-delimited JSON** over `asyncio` TCP streams. Nodes can be started in any order because `_send_to_peer()` maintains per-peer `asyncio.Lock`-guarded `StreamWriter` connections with exponential backoff (`0.02s` up to `0.25s`, `connect_retries` attempts) and reconnects cleanly if a peer restarts.
- **Preferred Leader Routing & Client Failover (`LamportKVClient`):** By default, the lexicographically smallest node ID (`n1`) starts as the preferred leader (`_leader_id`). If a client contacts a follower (`n2` or `n3`), the follower replies with `{"ok": false, "error": "not_leader", "leader_addr": "..."}` and the client redirects immediately. If the preferred leader is unreachable (crashed) or times out (partitioned), `LamportKVClient._execute()` flips `allow_non_leader = True` and fails over to a surviving peer, which takes over as proposer, updates its `_leader_id`, and broadcasts `decide` messages that automatically inform peers of the new leader.
- **Proposal Retries & Dueling-Proposer Mitigation:** Inside `propose_command()`, a `self._propose_lock` serializes proposals on a node. If a `nack` arrives or `round_timeout` (`0.35s`) elapses, the proposer backs off with randomized jitter (`5–50 ms`) and retries with a strictly higher ballot (or advances to `next_uncommitted_slot()` if another command won the slot).
- **Crash & Partition Catch-Up (`sync_from_peers`):** When a crashed node restarts or a partitioned node heals, it sends a `sync_request` carrying `from_slot = next_apply_slot` to all peers. Peers respond with `build_decide_message(slot_num, from_node)` for every committed slot $\ge$ `from_slot`, allowing the recovering replica to replay the exact committed log in order and converge with the cluster.

---

## 3. Formal Specification & Model Checking (Verifier Role)

### 3.1 Single-Decree Paxos TLA+ Model (`tla/SingleDecreePaxos.tla`)

#### How the Formal Model Works
`tla/SingleDecreePaxos.tla` specifies Lamport's Single-Decree Paxos (Synod protocol) over four state variables:
- `maxBal[a]`: Highest ballot number acceptor `a` has promised (initially `NoBallot == 0`).
- `maxVBal[a]`: Highest ballot number in which acceptor `a` accepted a value (initially `0`).
- `maxVal[a]`: Value accepted by `a` in `maxVBal[a]` (initially sentinel `None`).
- `msgs`: Monotonically growing set of all `"1a"`, `"1b"`, `"2a"`, and `"2b"` messages ever sent.

Modeling `msgs` as a growing set rather than FIFO queues is a classic TLA+ strength: because any action can nondeterministically pick *any* message in `msgs` at any time (or never pick it), the specification **automatically models arbitrary message delay, reordering, duplication, and packet loss**.

#### Safety Invariants Checked
1. **`TypeOK`:** All four variables remain within their declared type domains (`Ballots == 1..MaxBallot`, `Values`, `Acceptors`, `Messages`).
2. **`Agreement`:** At most one distinct value can ever be chosen:
   ```tla
   ChosenAt(b, v) ==
       \E Q \in Quorums :
           \A a \in Q :
               \E m \in msgs : m.type = "2b" /\ m.acc = a /\ m.bal = b /\ m.val = v

   Chosen == { v \in Values : \E b \in Ballots : ChosenAt(b, v) }
   Agreement == \A v1, v2 \in Chosen : v1 = v2
   ```
3. **`Validity`:** Every chosen value must have been legitimately proposed in some Phase 2a message (`Chosen \subseteq ProposedValues`).

#### TLC Model-Checking Results (Valid Specification)
TLC (Version 2.19, breadth-first search) was run with `tla/SingleDecreePaxos.cfg` (`Acceptors = {a1, a2, a3}`, `Values = {v1, v2}`, `MaxBallot = 2`, `None = None`):

```bash
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC \
    -config tla/SingleDecreePaxos.cfg tla/SingleDecreePaxos.tla
```

| Metric | `SingleDecreePaxos.tla` (Valid) | `SingleDecreePaxos_Buggy.tla` (Missing Phase 2b Guard) |
|---|---|---|
| **Model Constants** | `Acceptors={a1,a2,a3}`, `Values={v1,v2}`, `MaxBallot=2` | `Acceptors={a1,a2,a3}`, `Values={v1,v2}`, `MaxBallot=2` |
| **States Generated** | 23,839 | 24,186 (halted on violation) |
| **Distinct States Found** | 3,921 | 5,532 (2,563 left on queue) |
| **State Graph Depth (Diameter)** | 17 | 13 (shortest counterexample length) |
| **Wall Runtime** | ~5 s | ~7 s |
| **Outcome** | **No error found** (`TypeOK`, `Agreement`, `Validity` hold) | **Error: Invariant `Agreement` is violated** |

### 3.2 Intentional Phase 2b Bug & Counterexample Walkthrough (`tla/SingleDecreePaxos_Buggy.tla`)

To validate that our invariants genuinely catch subtle protocol flaws (and to demonstrate *why* Paxos's Phase 2b check is non-negotiable), `tla/SingleDecreePaxos_Buggy.tla` intentionally removes a single line from `Phase2b(a)`:

```tla
\* Valid (SingleDecreePaxos.tla, line 123):
/\ m.bal >= maxBal[a]

\* Buggy (SingleDecreePaxos_Buggy.tla, lines 98–99):
\* BUG: missing `m.bal >= maxBal[a]` check!
/\ maxBal' = [maxBal EXCEPT ![a] = IF m.bal > maxBal[a] THEN m.bal ELSE maxBal[a]]
```

#### Exact 13-State TLC Counterexample Trace
When TLC checks `SingleDecreePaxos_Buggy.tla`, breadth-first search produces the shortest failing execution (**13 states**) where both `v1` and `v2` become chosen (`Chosen = {v1, v2}`) while `TypeOK` and `Validity` still pass:

| State | Action | Key State Transition | Why It Matters |
|---:|---|---|---|
| 1 | `Init` | `maxBal = maxVBal = 0`, `maxVal = None`, `msgs = {}` | Clean initial state. |
| 2 | `Phase1a(1)` | Sends `1a(bal=1)` | Proposer 1 prepares ballot 1. |
| 3 | `Phase1a(2)` | Sends `1a(bal=2)` | Proposer 2 concurrently prepares ballot 2. |
| 4 | `Phase1b(a1)` | `maxBal[a1] := 1`; sends `1b(a1, bal=1, mbal=0, None)` | `a1` promises ballot 1. |
| 5 | `Phase1b(a1)` | `maxBal[a1] := 2`; sends `1b(a1, bal=2, mbal=0, None)` | `a1` now promises ballot 2 (reporting no accepted value yet). |
| 6 | `Phase1b(a2)` | `maxBal[a2] := 1`; sends `1b(a2, bal=1, mbal=0, None)` | `a2` promises ballot 1. Quorum `{a1, a2}` has now promised ballot 1. |
| 7 | `Phase2a(1, v1)` | Sends `2a(bal=1, val=v1)` | Legitimate Phase 2a: neither `a1` nor `a2` had accepted a prior value when promising ballot 1. |
| 8 | **`Phase2b(a1)` (BUG)** | `maxVBal[a1] := 1`, `maxVal[a1] := v1`; sends `2b(a1, 1, v1)` | **Safety breach #1:** `maxBal[a1] = 2 > 1`, so `a1` *must* reject `2a(1, v1)`—but without `m.bal >= maxBal[a]`, it accepts `v1` anyway! |
| 9 | `Phase1b(a2)` | `maxBal[a2] := 2`; sends `1b(a2, bal=2, mbal=0, None)` | `a2` promises ballot 2 before seeing `2a(1, v1)`, so it also reports `None`. |
| 10 | `Phase2a(2, v2)` | Sends `2a(bal=2, val=v2)` | Quorum `{a1, a2}` both promised ballot 2 with `mbal=0, None` (because `a1` promised ballot 2 in State 5 *before* illegally accepting `v1` in State 8). Thus P2c permits proposing `v2`! |
| 11 | `Phase2b(a1)` | `maxVBal[a1] := 2`, `maxVal[a1] := v2`; sends `2b(a1, 2, v2)` | `a1` legitimately accepts `(2, v2)`. |
| 12 | **`Phase2b(a2)` (BUG)** | `maxVBal[a2] := 1`, `maxVal[a2] := v1`; sends `2b(a2, 1, v1)` | **Safety breach #2:** `maxBal[a2] = 2 > 1`, yet `a2` accepts stale `2a(1, v1)`. Quorum `{a1, a2}` has now sent `2b` for `(1, v1)` $\implies v_1 \in \text{Chosen}$. |
| 13 | `Phase2b(a2)` | `maxVBal[a2] := 2`, `maxVal[a2] := v2`; sends `2b(a2, 2, v2)` | Quorum `{a1, a2}` has *also* sent `2b` for `(2, v2)` $\implies v_2 \in \text{Chosen}$. **`Chosen = {v1, v2}` — `Agreement` violated!** |

#### Plain-English Intuition & Spec-to-Code Mapping
In plain English, an acceptor's Phase 1b promise says: *"I have not accepted anything yet, and I promise not to accept any older ballot behind your back."* Removing `m.bal >= maxBal[a]` lets `a1` and `a2` **break that promise** after ballot 2 has already relied on it, allowing a delayed ballot-1 `Accept` message to sneak in and form a quorum for `v1` at the same time ballot 2 forms a quorum for `v2`.

This exact formal guard is enforced in two places in our Python engine (`lamportkv/paxos.py`):
- `_handle_accept()` (line 691): `if slot.max_bal is None or msg.ballot >= slot.max_bal:` (otherwise rejects with `nack` carrying `highest_bal=slot.max_bal`).
- `_accept_value_locally()` (line 664): `if slot.max_bal is None or ballot >= slot.max_bal:`.

And it is directly regression-tested by `TestSingleDecreeAndMultiPaxosEngine.test_acceptor_rejects_stale_accept_below_promised_ballot` in `tests/test_paxos_cluster.py`, which replays the exact scenario (acceptor promises and accepts `(2, n3, v2)`, then receives delayed `(1, n1, v1)`) and verifies both the `nack` response and untouched `accepted_bal`/`accepted_cmd`.

---

## 4. Fault-Injection & Empirical Evaluation (Builder + Verifier)

### 4.1 Experimental Setup

- **Execution Environment:** Linux `x86_64` (2 vCPUs, Intel Xeon @ 2.30 GHz), Python 3.12.16, `matplotlib` 3.11.2, OpenJDK 21 / TLC 2.19.
- **Cluster Topology:** 3-node Multi-Paxos cluster (`n1`, `n2`, `n3`; quorum size = 2) communicating over real `127.0.0.1` ephemeral TCP sockets routed through `FaultProxy` (`experiments/fault_proxy.py`). (Five-node cluster convergence with quorum = 3 is additionally verified in `tests/test_paxos_cluster.py::test_five_node_cluster_convergence`.)
- **Workload:** 18 sequential client operations per scenario (`seed = 3351`) cycling across 4 keys (`k0..k3`) with a 2:1 write-to-read mix (`put` on `idx % 3 != 2`, linearizable `get` on `idx % 3 == 2` — 12 `put`s and 6 `get`s).
- **Fault Scenarios (`experiments/run_experiments.py`):**
  1. **`baseline`:** Zero faults (`FaultConfig(seed=3351)`); measures pure proxied TCP Multi-Paxos overhead.
  2. **`delay_jitter`:** Every peer-to-peer message delayed by $\text{Uniform}(10, 25)\text{ ms}$ to simulate WAN/congested-link latency and jitter.
  3. **`drop_dup_reorder`:** Combined adversarial network with `drop_rate=0.10`, `duplicate_rate=0.15` (`duplicate_delay_ms=8.0`), and `reorder_rate=0.15` (`reorder_delay_ms=15.0`). After the workload completes, drops are cleared for a final catch-up `sync_from_peers()` so any replica whose final `decide` was dropped converges.
  4. **`crash_restart`:** Before op 7 (`idx == 6`), leader `n1` is killed via `proxy.crash_node("n1")`. Client fails over to `n2` (quorum `{n2, n3}`) for ops 7–12. Before op 13 (`idx == 12`), `n1` restarts on the same port via `proxy.restart_node("n1", sync=True)` with strictly monotonic `initial_clock_time` and catches up via `sync_request`.
  5. **`partition_heal`:** Before op 7 (`idx == 6`), leader `n1` is symmetrically isolated from `{n2, n3}` via `proxy.isolate_node("n1", ("n1", "n2", "n3"))` (blocking all 4 directed links). Client times out on partitioned `n1` (`op_timeout = 1.2s`), fails over to majority `{n2, n3}` for ops 7–12, then heals before op 13 (`proxy.heal_partitions()` + `n1.sync_from_peers()`).

### 4.2 Complete Experimental Results (`results/experiment_summary.csv`)

The table below reproduces every scenario and metric verbatim from `results/experiment_summary.csv` (generated by `python3 -m experiments.run_experiments`, with per-operation records in `results/operations_raw.csv`):

| Scenario | Nodes | Ops (OK/Total) | Success Rate | Duration (s) | Throughput (ops/s) | Mean Lat (ms) | p50 Lat (ms) | p95 Lat (ms) | Max Lat (ms) | Converged | History Viol. | Clock Viol. | Trace Events | Dropped | Delayed | Dup. | Reord. | Crashes / Restarts |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline` | 3 | 18/18 | 1.0000 | 0.1923 | **93.60** | 10.655 | 10.192 | 13.149 | 14.916 | `True` | 0 | 0 | 364 | 0 | 0 | 0 | 0 | 0 / 0 |
| `delay_jitter` | 3 | 18/18 | 1.0000 | 1.5760 | **11.42** | 87.529 | 86.979 | 96.836 | 104.801 | `True` | 0 | 0 | 544 | 0 | 180 | 0 | 0 | 0 / 0 |
| `drop_dup_reorder` | 3 | 18/18 | 1.0000 | 0.5449 | **33.04** | 30.239 | 25.875 | 54.548 | 96.458 | `True` | 0 | 0 | 548 | 20 | 0 | 30 | 18 | 0 / 0 |
| `crash_restart` | 3 | 18/18 | 1.0000 | 0.7029 | **25.61** | 33.213 | 33.350 | 49.407 | 49.860 | `True` | 0 | 0 | 395 | 0 | 0 | 0 | 0 | 1 / 1 |
| `partition_heal` | 3 | 18/18 | 1.0000 | 1.7996 | **10.00** | 95.436 | 31.975 | 218.173 | 1218.640 | `True` | 0 | 0 | 398 | 26 | 0 | 0 | 0 | 0 / 0 |

### 4.3 Generated Charts & Trace Artifacts

All empirical outputs are saved under `results/` (regenerable deterministically via `python3 -m experiments.run_experiments`):

- **Summary & Raw Data:** `results/experiment_summary.csv`, `results/operations_raw.csv`
- **Latency & Throughput Bar Chart:** `results/latency_throughput_comparison.png` (side-by-side comparison of p50/p95 latency and effective ops/sec across all 5 scenarios)
- **Per-Operation Latency Timeline:** `results/latency_timeline.png` (log-scale timeline across ops 1–18 clearly visualizing fault spikes and post-failover recovery)
- **Merged Causal Traces (nodes + `fault-proxy`):**
  - `results/traces/baseline_merged.jsonl` (364 events)
  - `results/traces/delay_jitter_merged.jsonl` (544 events)
  - `results/traces/drop_dup_reorder_merged.jsonl` (548 events)
  - `results/traces/crash_restart_merged.jsonl` (395 events)
  - `results/traces/partition_heal_merged.jsonl` (398 events)

### 4.4 Analysis: Causal Safety, Linearizability & Performance Trade-offs

#### 1. Zero Safety or Causal Violations Across All 5 Scenarios
- **Lamport Clock Condition (`verify_clock_condition(..., strict_deps=True)`):** **0 violations across all 2,249 merged events** (including cross-node Paxos messages, `sync_request` catch-up messages, `FaultProxy` drop/delay/duplicate/reorder/partition logs, and `n1`'s crash-and-restart transition from `n1:84` → `fault-proxy:85` → `fault-proxy:86` → `n1:87`).
- **Linearizability & Sequential Consistency (`check_history_consistency`):** **0 violations across all 90 operations**. Every operation received a unique positive Paxos slot, strictly respected real-time precedence ($A.\text{response\_time\_ns} < B.\text{invoke\_time\_ns} \implies A.\text{slot} < B.\text{slot}$), and matched an independent reference KV replay in ascending slot order.
- **State Convergence:** Every surviving and recovered replica converged to the identical final KV map and committed log length (`converged = True` in all 5 scenarios).

#### 2. Why Latency and Throughput Behave as Observed
- **`baseline` (93.60 ops/s, p50 10.19 ms):** Because `LamportKV` runs full 2-phase Paxos (Phase 1a/1b + Phase 2a/2b) on every slot and routes peer messages through `FaultProxy` (which opens a fresh TCP stream per forwarded hop in `_deliver`), each operation pays 2 round-trips (~10 ms total on loopback).
- **`delay_jitter` (11.42 ops/s, p50 86.98 ms — ~8.5× higher latency, 88% lower throughput):** With every peer hop delayed by 10–25 ms (mean 17.5 ms) across 180 delayed messages (`18 ops × 5 message types × 2 peers`), 4 serial one-way hops (`prepare` → `promise` → `accept` → `accepted`) add ~70 ms of artificial network wait on top of the ~10–15 ms baseline, landing squarely at the observed **87.53 ms mean** and tight **86.98 ms p50 / 96.84 ms p95** band visible as the flat teal curve in `results/latency_timeline.png`.
- **`drop_dup_reorder` (33.04 ops/s, p50 25.88 ms, max 96.46 ms):** Even with 20 dropped, 30 duplicated, and 18 reordered messages, Paxos tolerates single-peer drops without retrying because 2 of 3 nodes form a quorum. When a message is reordered (held 7.5–22.5 ms) or a duplicate `prepare` triggers a same-ballot `nack` (as observed in `results/traces/drop_dup_reorder_merged.jsonl` on op 17, which retried into slot 18 in **96.46 ms**), jittered backoff recovers cleanly with zero data loss or inconsistency.
- **`crash_restart` (25.61 ops/s, p50 33.35 ms, max 49.86 ms):** When leader `n1` crashes before op 7 (`n1:84`), the client's next TCP dial to `n1` fails **immediately** with `ConnectionRefusedError` (fail-stop behavior). Failover to `n2` completes op 7 in just **49.33 ms** (`results/operations_raw.csv`, line 62). After `n1` restarts before op 13 (`n1:87`), `sync_from_peers()` replays slots 1–12 and all three nodes apply slots 13–18 cleanly.
- **`partition_heal` (10.00 ops/s, p50 31.98 ms, p95 218.17 ms, max 1218.64 ms):** This scenario produces the single largest spike in `results/latency_timeline.png`—**1218.64 ms on op 7**—and illustrates a fundamental operating-systems contrast with `crash_restart`: an isolated leader (`n1`) is **still alive** and accepts the client's TCP connection, then retries Phase 1a against the blocked links (generating 26 partition drops) until the client's `1.2s` RPC timeout expires. Once the client fails over to `n2` (majority partition `{n2, n3}`), ops 8–12 immediately return to **24–32 ms**, and after healing before op 13 (`fault-proxy:155`), `n1` syncs slots 7–12 (`n1:95`) and rejoins the cluster without losing consistency.

---

## 5. Discussion, Limitations & Future Work

### 5.1 Spec-to-Implementation Gap
While `SingleDecreePaxos.tla` formally verifies the core safety invariants of a single log slot, several practical differences exist between the TLA+ model and the running Python system:
- **Finite vs. Unbounded Ballots:** TLC checks `MaxBallot = 2` over 3 acceptors and 2 values to keep the state space tractable (3,921 states), whereas `MultiPaxosEngine` uses unbounded `(round_num, proposer_id)` ballots across arbitrarily many log slots.
- **Safety vs. Liveness (FLP Impossibility):** Our TLA+ spec checks *safety* (`Agreement`, `Validity`), not *liveness*. Under continuous dueling proposers, basic Paxos can livelock; `LamportKV` mitigates this in practice via preferred-leader routing and randomized Nack backoff (`5–50 ms`), though a production system would add lease-based leader election.
- **Volatile Memory & Crash Persistence:** In `LamportKV`, a restarted node recovers its state by syncing committed `decide` messages from a surviving majority (`sync_from_peers()`). Strictly speaking, volatile acceptor state (`max_bal`, `accepted_bal`, `accepted_cmd`) is a safety risk even on a **single-node** crash and restart—not only on a simultaneous majority crash—if a node forgets a previously accepted value before `decide` propagates to the remaining replicas and then rejoins a new Phase 1 quorum with empty acceptor state. For this reason, production Paxos persists `(max_bal, accepted_bal, accepted_cmd)` to a Write-Ahead Log (WAL) with `fsync()` before replying `Promise` or `Accepted`.

### 5.2 Future Extensions
1. **Steady-State Multi-Paxos Optimization (Skip Phase 1):** Allow a stable leader to run Phase 1 once per leadership term (for all future slots) and execute steady-state operations in a single round-trip (Phase 2a/2b only), cutting baseline latency roughly in half.
2. **Disk-Backed WAL & Snapshotting:** Persist acceptor metadata and committed slots to disk and add log compaction/snapshots so restarted nodes do not replay unbounded histories.
3. **Concurrent Multi-Client Linearizability Checking:** Extend `check_history_consistency` with a Wing–Gong / Porcupine-style concurrent interval checker for multiple overlapping clients.
4. **Multi-Paxos TLA+ Refinement & Dynamic Membership:** Extend the TLA+ model to multi-slot logs and joint-consensus reconfiguration.

---

## 6. Reproducibility & Live Fault Demo Guide

All results in this report can be reproduced in under 30 seconds from the repository root:

```bash
# 1. Run all 21 unit & real-TCP integration tests
python3 -m unittest discover -s tests -v

# 2. Run the one-command 3-node local cluster smoke test (redirect + trace check)
python3 -m lamportkv.client

# 3. Run all 5 fault-injection scenarios and regenerate CSVs, traces, and PNG charts
python3 -m experiments.run_experiments

# 4. Run TLC on the valid spec (passes: 3,921 distinct states) and buggy spec (13-state counterexample)
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC \
    -config tla/SingleDecreePaxos.cfg tla/SingleDecreePaxos.tla
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC \
    -config tla/SingleDecreePaxos_Buggy.cfg tla/SingleDecreePaxos_Buggy.tla
```

For a **live manual 3-terminal fault demo**, start `n1`, `n2`, `n3` with `python3 -m lamportkv.node`, issue `put`/`get` operations via `python3 -m lamportkv.client --nodes ...`, kill `n1` (`Ctrl+C`), issue more writes to prove surviving quorum `{n2, n3}` continues serving linearizable traffic, and inspect the resulting `.jsonl` traces with `verify_clock_condition`.

---

## 7. References

1. L. Lamport, *"Time, Clocks, and the Ordering of Events in a Distributed System,"* Communications of the ACM, 21(7):558–565, 1978.
2. L. Lamport, *"The Part-Time Parliament,"* ACM Transactions on Computer Systems (TOCS), 16(2):133–169, 1998.
3. L. Lamport, *"Paxos Made Simple,"* ACM SIGACT News, 32(4):51–58, 2001.
4. L. Lamport, *"Specifying Systems: The TLA+ Language and Tools for Hardware and Software Engineers,"* Addison-Wesley, 2002.
5. M. P. Herlihy and J. M. Wing, *"Linearizability: A Correctness Condition for Concurrent Objects,"* ACM TOPLAS, 12(3):463–492, 1990.
