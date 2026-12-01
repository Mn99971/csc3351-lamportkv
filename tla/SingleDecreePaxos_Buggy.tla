--------------------- MODULE SingleDecreePaxos_Buggy ---------------------
(*
 * Intentionally Buggy Single-Decree Paxos Specification (for TLC Counterexample)
 * CSC 3351 Operating Systems Honors Project
 *
 * INTENTIONAL SAFETY BUG:
 *   In `Phase2b(a)` below, the acceptor OMITS the promise check
 *   `m.bal >= maxBal[a]`. Consequently, an acceptor that already promised a
 *   higher ballot `b2` (and even accepted `v2` in `b2`) can still accept a
 *   delayed Phase 2a ("Accept") message from a lower ballot `b1 < b2` with a
 *   conflicting value `v1 # v2`.
 *
 * Running TLC with `SingleDecreePaxos_Buggy.cfg` produces a short counterexample
 * trace (~9-10 states) where `Chosen = {v1, v2}`, violating `Agreement` while
 * `TypeOK` and `Validity` still hold.
 *)
EXTENDS Integers, FiniteSets

CONSTANTS
    Acceptors,
    Values,
    MaxBallot,
    None

ASSUME None \notin Values
ASSUME MaxBallot \in Nat /\ MaxBallot >= 1
ASSUME IsFiniteSet(Acceptors) /\ Cardinality(Acceptors) >= 1

NoBallot == 0
Ballots  == 1..MaxBallot
Quorums  == { Q \in SUBSET Acceptors : 2 * Cardinality(Q) > Cardinality(Acceptors) }

VARIABLES
    maxBal,
    maxVBal,
    maxVal,
    msgs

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

Phase1a(b) ==
    /\ Send([type |-> "1a", bal |-> b])
    /\ UNCHANGED <<maxBal, maxVBal, maxVal>>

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
 * BUGGY Phase 2b:
 * Missing guard: `m.bal >= maxBal[a]` has been intentionally removed!
 *)
Phase2b(a) ==
    \E m \in msgs :
        /\ m.type = "2a"
        \* BUG: should require `m.bal >= maxBal[a]` here!
        /\ maxBal'  = [maxBal  EXCEPT ![a] = IF m.bal > maxBal[a] THEN m.bal ELSE maxBal[a]]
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

ChosenAt(b, v) ==
    \E Q \in Quorums :
        \A a \in Q :
            \E m \in msgs :
                /\ m.type = "2b"
                /\ m.acc  = a
                /\ m.bal  = b
                /\ m.val  = v

Chosen == { v \in Values : \E b \in Ballots : ChosenAt(b, v) }

Agreement == \A v1, v2 \in Chosen : v1 = v2

ProposedValues == { m.val : m \in { msg \in msgs : msg.type = "2a" } }
Validity == Chosen \subseteq ProposedValues

=============================================================================
