# LamportKV CSC 3351 Operating Systems Honors Project

Solo implementation covering **both Builder and Verifier responsibilities**:
- **Builder:** Lamport logical clocks, structured causal JSONL tracing, Single-Decree & Multi-Paxos replicated KV store over `asyncio` TCP sockets, CLI node/client drivers, and a fault-injection harness.
- **Verifier:** TLA+ formal specification of Single-Decree Paxos (valid + intentionally buggy variant for TLC counterexample inspection), offline causal-order trace verification, client history consistency checks, and fault-vs-baseline performance analysis.

## Repository Structure

```text
csc3351-lamportkv/
├── lamportkv/
│   ├── __init__.py
│   ├── clock.py              # Lamport logical clock & total-order timestamp
│   ├── trace.py              # Structured JSONL trace logger & Clock Condition verifier
│   ├── paxos.py              # Single-decree Paxos & Multi-Paxos KV state machine
│   ├── node.py               # Runnable asyncio TCP node CLI
│   └── client.py             # Client driver, history recorder & local 3-node smoke test
├── tla/
│   ├── SingleDecreePaxos.tla       # TLC-ready single-decree Paxos spec
│   ├── SingleDecreePaxos.cfg       # TLC model configuration
│   ├── SingleDecreePaxos_Buggy.tla # Intentional Phase 2b promise-check bug
│   └── SingleDecreePaxos_Buggy.cfg # TLC config to generate Agreement counterexample
├── experiments/
│   ├── __init__.py
│   ├── fault_proxy.py        # Asyncio TCP fault-injection proxy & crash/restart controller
│   └── run_experiments.py    # Baseline vs. fault benchmark, consistency verifier & chart generator
├── tests/
│   ├── test_clock.py         # Unit tests for LamportClock & LamportTimestamp
│   ├── test_trace.py         # Unit tests for TraceLogger, JSONL I/O & causal verifier
│   └── test_paxos_cluster.py # Single-decree safety + 3/5-node TCP + fault-injection tests
├── docs/
│   ├── joint_report.md       # Complete technical report (solo builder + verifier)
│   └── individual_postmortem.md
├── results/                  # Generated CSVs, PNG charts, and trace outputs
└── pyproject.toml
```

## Quick Start

### 1. Python Environment & Unit/Integration Tests (Python 3.11+)

```bash
python3 -m unittest discover -s tests -v
```

Or with `pytest` in a virtualenv:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest -v
```

### 2. Running a 3-Node Local Cluster

**One-command local smoke test** (starts 3 TCP nodes on ephemeral ports, runs `put`/`get`, checks convergence, and verifies merged Lamport traces):

```bash
python3 -m lamportkv.client
```

**Manual 3-node processes** (in 3 terminals, start in any order):

```bash
PEERS="n1=127.0.0.1:9001,n2=127.0.0.1:9002,n3=127.0.0.1:9003"
python3 -m lamportkv.node --id n1 --port 9001 --peers "$PEERS" --trace-out results/n1.jsonl
python3 -m lamportkv.node --id n2 --port 9002 --peers "$PEERS" --trace-out results/n2.jsonl
python3 -m lamportkv.node --id n3 --port 9003 --peers "$PEERS" --trace-out results/n3.jsonl
```

Then send operations from a 4th terminal:

```bash
python3 -m lamportkv.client \
    --nodes 127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003 \
    --put course=CSC3351 --put mode=honors --get course --get mode
```

### 3. Running Fault-Injection Experiments & Generating Charts

Runs `baseline`, `delay_jitter`, `drop_dup_reorder`, `crash_restart`, and `partition_heal` scenarios, verifies KV convergence, linearizable client history, and Lamport Clock Condition across merged node + proxy traces, and writes CSVs, traces, and PNG charts to `results/`:

```bash
python3 -m experiments.run_experiments
```

Optional flags: `--nodes {3,4,5}`, `--ops <N>`, `--out-dir <DIR>`, `--seed <INT>`.

### 4. Running TLA+ Model Checking with TLC

Download `tla2tools.jar` (from the [TLA+ releases](https://github.com/tlaplus/tlaplus/releases)) or use the VS Code TLA+ extension / TLA+ Toolbox, then run from `tla/`:

**Verify the correct Single-Decree Paxos specification** (passes `TypeOK`, `Agreement`, and `Validity`):

```bash
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC \
    -config tla/SingleDecreePaxos.cfg tla/SingleDecreePaxos.tla
```

**Trigger the intentional safety counterexample** (violates `Agreement` when a delayed Phase 2a message overwrites a higher-promised ballot):

```bash
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC \
    -config tla/SingleDecreePaxos_Buggy.cfg tla/SingleDecreePaxos_Buggy.tla
```
