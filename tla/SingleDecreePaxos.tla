------------------------ MODULE SingleDecreePaxos ------------------------
(*
 * Single-Decree Paxos (Lamport's Synod Protocol) in TLA+
 * CSC 3351 Operating Systems Honors Project
 *
 * Models asynchronous message passing (reordering, duplication, and loss are
 * implicitly allowed because `msgs` is a monotonically growing set of all
 * messages ever sent, and any node may react to any message in `msgs` at any
 * time or ignore it).
 *
 * Safety properties checked by TLC:
 *   - TypeOK:    All state variables remain within their declared domains.
 *   - Agreement: At most one value can ever be chosen (no two quorums choose
 *                different values).
 *   - Validity:  Every chosen value was actually proposed in a Phase 2a message.
 *)
EXTENDS Integers, FiniteSets

CONSTANTS
    Acceptors,  \* Finite set of acceptor nodes, e.g., {a1, a2, a3}
    Values,     \* Set of proposable values, e.g., {v1, v2}
    MaxBallot,  \* Positive integer upper bound on ballot numbers for TLC
    None        \* Model value sentinel representing "no value accepted yet"

ASSUME None \notin Values
ASSUME MaxBallot \in Nat /\ MaxBallot >= 1
ASSUME IsFiniteSet(Acceptors) /\ Cardinality(Acceptors) >= 1

NoBallot == 0
Ballots  == 1..MaxBallot

\* Majority quorums guarantee pairwise intersection.
Quorums == { Q \in SUBSET Acceptors : 2 * Cardinality(Q) > Cardinality(Acceptors) }

ASSUME \A Q1, Q2 \in Quorums : Q1 \cap Q2 # {}

VARIABLES
    maxBal,     \* maxBal[a]:  highest ballot number acceptor `a` has promised
    maxVBal,    \* maxVBal[a]: highest ballot number in which `a` accepted a value
    maxVal,     \* maxVal[a]:  value accepted by `a` in ballot `maxVBal[a]` (or None)
    msgs        \* Set of all Paxos messages ever sent on the network

vars == <<maxBal, maxVBal, maxVal, msgs>>

Messages ==
    [type : {"1a"}, bal : Ballots]
    \cup [type : {"1b"}, acc : Acceptors, bal : Ballots,
          mbal : Ballots \cup {NoBallot}, mval : Values \cup {None}]
    \cup [type : {"2a"}, bal : Ballots, val : Values]
    \cup [type : {"2b"}, acc : Acceptors, bal : Ballots, val : Values]

TypeOK ==
    /\ maxBal  \in [Acceptors -> Ballots \cup {NoBallot}]
    /\ maxVBal \in [Acceptors -> Ballots \cup {NoBallot}]
    /\ maxVal  \in [Acceptors -> Values \cup {None}]
    /\ msgs    \subseteq Messages

Send(m) == msgs' = msgs \cup {m}

Init ==
    /\ maxBal  = [a \in Acceptors |-> NoBallot]
    /\ maxVBal = [a \in Acceptors |-> NoBallot]
    /\ maxVal  = [a \in Acceptors |-> None]
    /\ msgs    = {}

(*
 * Phase 1a (Prepare):
 * A proposer initiates ballot `b` by broadcasting a Prepare ("1a") message.
 *)
Phase1a(b) ==
    /\ Send([type |-> "1a", bal |-> b])
    /\ UNCHANGED <<maxBal, maxVBal, maxVal>>

(*
 * Phase 1b (Promise):
 * An acceptor `a` receiving Prepare(b) with `b > maxBal[a]` promises not to
 * accept any future proposal numbered less than `b`, and replies with the
 * highest-numbered proposal `(maxVBal[a], maxVal[a])` it has already accepted.
 *)
Phase1b(a) ==
    \E m \in msgs :
        /\ m.type = "1a"
        /\ m.bal > maxBal[a]
        /\ maxBal' = [maxBal EXCEPT ![a] = m.bal]
        /\ Send([type |-> "1b",
                 acc  |-> a,
                 bal  |-> m.bal,
                 mbal |-> maxVBal[a],
                 mval |-> maxVal[a]])
        /\ UNCHANGED <<maxVBal, maxVal>>

(*
 * Phase 2a (Accept / Propose):
 * Once a quorum `Q` has sent Promise ("1b") messages for ballot `b`, and no
 * Accept ("2a") message has yet been sent for ballot `b`, the proposer may
 * send Accept(b, v) provided `v` respects Lamport's safe-value rule (P2c):
 *   - If no acceptor in `Q` reported a previously accepted value, any `v` in
 *     `Values` may be proposed.
 *   - Otherwise, `v` MUST be the value reported with the highest `mbal`
 *     among the promises from `Q`.
 *)
Phase2a(b, v) ==
    /\ ~ \E m \in msgs : m.type = "2a" /\ m.bal = b
    /\ \E Q \in Quorums :
        LET Q1b == {m \in msgs : m.type = "1b" /\ m.bal = b /\ m.acc \in Q}
        IN  /\ \A a \in Q : \E m \in Q1b : m.acc = a
            /\ \/ \A m \in Q1b : m.mbal = NoBallot
               \/ \E m \in Q1b :
                    /\ m.mbal # NoBallot
                    /\ m.mval = v
                    /\ \A m2 \in Q1b : m2.mbal <= m.mbal
    /\ Send([type |-> "2a", bal |-> b, val |-> v])
    /\ UNCHANGED <<maxBal, maxVBal, maxVal>>

(*
 * Phase 2b (Accepted):
 * An acceptor `a` receiving Accept(b, v) accepts the proposal if and only if
 * `b >= maxBal[a]` (it has not promised a strictly higher ballot).
 *)
Phase2b(a) ==
    \E m \in msgs :
        /\ m.type = "2a"
        /\ m.bal >= maxBal[a]
        /\ maxBal'  = [maxBal  EXCEPT ![a] = m.bal]
        /\ maxVBal' = [maxVBal EXCEPT ![a] = m.bal]
        /\ maxVal'  = [maxVal  EXCEPT ![a] = m.val]
        /\ Send([type |-> "2b",
                 acc  |-> a,
                 bal  |-> m.bal,
                 val  |-> m.val])

Next ==
    \/ \E b \in Ballots : Phase1a(b)
    \/ \E b \in Ballots, v \in Values : Phase2a(b, v)
    \/ \E a \in Acceptors : Phase1b(a) \/ Phase2b(a)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety Invariants *)

\* A value `v` is chosen at ballot `b` once a quorum of acceptors sends "2b" for (b, v).
ChosenAt(b, v) ==
    \E Q \in Quorums :
        \A a \in Q :
            \E m \in msgs :
                /\ m.type = "2b"
                /\ m.acc  = a
                /\ m.bal  = b
                /\ m.val  = v

Chosen == { v \in Values : \E b \in Ballots : ChosenAt(b, v) }

\* Agreement: no two distinct values can ever be chosen.
Agreement == \A v1, v2 \in Chosen : v1 = v2

\* Validity: every chosen value must have been proposed in a Phase 2a message.
ProposedValues == { m.val : m \in { msg \in msgs : msg.type = "2a" } }
Validity == Chosen \subseteq ProposedValues

=============================================================================
