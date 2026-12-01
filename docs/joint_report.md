# CSC 3351 Operating Systems Honors Project — Joint Technical Report

> **Author & Role Disclosure:** Solo implementation covering **both Builder and Verifier responsibilities** end-to-end (system design & Multi-Paxos KV implementation, TLA+ formal specification & TLC model checking, fault-injection harness, trace/history verification, and empirical evaluation).

## 1. Executive Summary
- Project goal: Build `LamportKV`, a Lamport-clocked Multi-Paxos replicated key-value store, formally model its single-decree Paxos consensus core in TLA+, and empirically verify safety and performance under realistic distributed faults.
- Summary of key findings (to be populated after experiments & TLC runs).

## 2. System Architecture (Builder Role)
### 2.1 Lamport Logical Clocks & Causal Trace Logging
- Implementation of `LamportClock` (`tick`, `send_event`, `on_receive`) and `LamportTimestamp` total ordering (`lamportkv/clock.py`).
- Structured JSONL trace schema `(lamport_ts, node_id, event_type, payload, causal_deps)` (`lamportkv/trace.py`).

### 2.2 Single-Decree Paxos & Multi-Paxos Replicated KV Store
- Phase 1 (`Prepare`/`Promise`) and Phase 2 (`Accept`/`Accepted`) message flow (`lamportkv/paxos.py`).
- Multi-Paxos log replication, leader/proposer ballot numbering, and deterministic KV state machine (`put(key, val)`, `get(key)`).
- Asynchronous TCP networking and CLI node lifecycle (`lamportkv/node.py`, `lamportkv/client.py`).

## 3. Formal Specification & Model Checking (Verifier Role)
### 3.1 Single-Decree Paxos TLA+ Model (`tla/SingleDecreePaxos.tla`)
- State variables (`maxBal`, `maxVBal`, `maxVal`, `msgs`) and majority quorum intersection assumption.
- Checked safety invariants: `TypeOK`, `Agreement`, and `Validity`.
- TLC model configuration (`Acceptors = {a1, a2, a3}`, `Values = {v1, v2}`, `MaxBallot = 2`) and state-space statistics (distinct states, diameter, runtime).

### 3.2 Intentional Bug & Counterexample Analysis (`tla/SingleDecreePaxos_Buggy.tla`)
- Injected bug: Acceptor omits `m.bal >= maxBal[a]` check during Phase 2b (`Accept`).
- Walkthrough of the TLC counterexample trace leading to `Chosen = {v1, v2}` and violating `Agreement`.
- Mapping between the formal invariant and the Python implementation guard.

## 4. Fault-Injection & Empirical Evaluation (Builder + Verifier)
### 4.1 Experimental Setup
- Cluster size (3 vs. 5 nodes), workload mix (`put`/`get`), hardware/OS details.
- Fault scenarios via `experiments/fault_proxy.py`:
  1. Baseline (no faults)
  2. Message drop / delay / duplicate / reorder
  3. Node crash, kill, and restart recovery
  4. Symmetric and asymmetric network partitions

### 4.2 Causal Trace & Linearizability Verification Results
- Automated verification of Lamport Clock Condition (`verify_clock_condition`) across merged JSONL traces.
- Client operation history consistency/linearizability check outcomes across all scenarios.

### 4.3 Latency & Throughput Comparison
- Summary table from `results/*.csv`.
- Charts from `results/*.png` comparing p50/p95/p99 latency and throughput (ops/sec) across baseline vs. fault scenarios.

## 5. Discussion, Limitations & Future Work
- Spec-to-implementation gap (finite ballots, crash-recovery persistence, leader election & livelock/dueling proposers).
- Potential extensions (log compaction/snapshots, dynamic membership, TLA+ Multi-Paxos refinement mapping).

## 6. References
1. L. Lamport, *"Time, Clocks, and the Ordering of Events in a Distributed System,"* Communications of the ACM, 1978.
2. L. Lamport, *"The Part-Time Parliament,"* ACM TOCS, 1998.
3. L. Lamport, *"Paxos Made Simple,"* ACM SIGACT News, 2001.
4. L. Lamport, *"Specifying Systems: The TLA+ Language and Tools for Hardware and Software Engineers,"* Addison-Wesley, 2002.
