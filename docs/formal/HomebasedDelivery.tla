------------------------- MODULE HomebasedDelivery -------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Keys, Events, Budget, Shared, Serialize
VARIABLES outbox, wire, replies, ack, inbox, actor, worker, settled

\* One stream crosses Fleet. The contention case starts after acceptance,
\* with two task streams routed to the same thread.
vars == <<outbox, wire, replies, ack, inbox, actor, worker, settled>>
Network == <<outbox, wire, replies, ack, inbox>>
Event(n) == [seq |-> n, payload |-> 10 + n]
Prefix(n) == [i \in 1..n |-> Event(i)]
Empty == [phase |-> "idle", seq |-> 0, charged |-> 0, spent |-> 0,
          result |-> "none", reserved |-> 0]
Init ==
    /\ outbox = Prefix(IF Shared THEN Events ELSE 0)
    /\ inbox = outbox
    /\ ack = Len(outbox)
    /\ wire = {}
    /\ replies = {}
    /\ actor = "up"
    /\ worker = [k \in Keys |-> Empty]
    /\ settled = [k \in Keys |-> <<>>]

Produce ==
    /\ Len(outbox) < Events
    /\ outbox' = Append(outbox, Event(Len(outbox)+1))
    /\ UNCHANGED <<wire, replies, ack, inbox>>

\* The set retains an arbitrary number of identical copies. A delivery
\* can consume the last one or leave another for replay, even after ack.
Offer ==
    /\ ack < Len(outbox)
    /\ wire' = wire \cup {outbox[ack+1]}
    /\ UNCHANGED <<outbox, replies, ack, inbox>>
Receive(e) ==
    /\ actor # "down"
    /\ wire' \in {wire, wire \ {e}}
    /\ IF e.seq = Len(inbox)+1
          THEN /\ inbox' = Append(inbox, e)
               /\ replies' = replies \cup {e.seq}
          ELSE /\ inbox' = inbox
               /\ replies' = IF e.seq \in DOMAIN inbox /\ inbox[e.seq] = e
                              THEN replies \cup {e.seq} ELSE replies
    /\ UNCHANGED <<ack, outbox>>
Reply(n) ==
    /\ replies' = replies \ {n}
    /\ ack' = IF n = ack+1 THEN n ELSE ack
    /\ UNCHANGED <<outbox, inbox, wire>>
Lose ==
    \/ /\ \E e \in wire : wire' = wire \ {e}
       /\ UNCHANGED <<outbox, replies, ack, inbox>>
    \/ /\ \E n \in replies : replies' = replies \ {n}
       /\ UNCHANGED <<outbox, wire, ack, inbox>>
Transport ==
    /\ \/ Produce
       \/ Offer
       \/ \E e \in wire : Receive(e)
       \/ \E n \in replies : Reply(n)
       \/ Lose
    /\ UNCHANGED <<actor, worker, settled>>

Thread(k) == IF Shared THEN 1 ELSE k
Holds(w) == w.phase \in {"ready", "knock"}
Idle(w) == [Empty EXCEPT !.charged = w.charged, !.spent = w.spent]
Save(w, result) == [w EXCEPT !.phase = "save", !.result = result]

\* A worker reads the earliest row. A reservation lost to a timeout or
\* crash stays charged. Exhaustion at restart needs no further knock.
Reserve(k,w) ==
    /\ actor = "up" /\ w.phase = "idle"
    /\ Len(settled[k]) < Len(inbox)
    /\ LET next == Len(settled[k])+1
           row == [w EXCEPT !.seq = next]
       IN IF w.charged = Budget
          THEN worker' = [worker EXCEPT ![k] = Save(row,"failed")]
          ELSE /\ ~Serialize \/ (\A j \in Keys : Thread(j) # Thread(k) \/ ~Holds(worker[j]))
               /\ worker' = [worker EXCEPT ![k] =
                      [row EXCEPT !.phase = "ready", !.charged = @+1,
                                  !.reserved = w.charged+1]]
    /\ UNCHANGED settled
Knock(k,w) ==
    /\ w.phase = "ready"
    /\ worker' = [worker EXCEPT ![k].phase = "knock"]
    /\ UNCHANGED settled
MissReserveReply(k,w) ==
    /\ w.phase = "ready"
    /\ worker' = [worker EXCEPT ![k] = Idle(w)]
    /\ UNCHANGED settled
Answer(k,w) ==
    /\ w.phase = "knock"
    /\ \E result \in {"delivered", "retry", "defer", "failed"} :
          LET spent == IF result = "defer" THEN w.spent ELSE w.spent+1
          IN worker' = [worker EXCEPT ![k] = Save([w EXCEPT !.spent = spent], result)]
    /\ UNCHANGED settled

\* A timed-out write is ahead of its verification read in the store FIFO.
\* The read can see either a changed row or an unapplied write.
Timeout(k,w) ==
    /\ w.phase = "save"
    /\ worker' = [worker EXCEPT ![k].phase = "late"]
    /\ UNCHANGED settled
Commit(k,w) ==
    /\ w.phase \in {"save", "late", "orphan"}
    /\ LET terminal == w.result \in {"delivered","failed"}
                        \/ (w.result = "retry" /\ w.charged = Budget)
           updated == IF w.result = "defer" THEN [w EXCEPT !.charged = @-1] ELSE w
           after == IF terminal THEN Empty ELSE Idle(updated)
       IN /\ settled' = IF terminal THEN [settled EXCEPT ![k] = Append(@,w.seq)]
                         ELSE settled
          /\ worker' = [worker EXCEPT ![k] =
                IF w.phase = "late" /\ ~terminal
                THEN [updated EXCEPT !.phase = "check"] ELSE after]
Check(k,w) ==
    /\ w.phase \in {"late","check"}
    /\ worker' = [worker EXCEPT ![k] =
          IF w.charged # w.reserved THEN Idle(w)
          ELSE [w EXCEPT !.phase = "save"]]
    /\ UNCHANGED settled

Callback(k) ==
    /\ LET w == worker[k]
       IN Reserve(k,w) \/ MissReserveReply(k,w) \/ Knock(k,w) \/ Answer(k,w) \/ Timeout(k,w)
          \/ Commit(k,w) \/ Check(k,w)
    /\ UNCHANGED <<Network,actor>>

\* Detached store messages can still commit after a panic. A new read
\* on that key waits behind the message. No worker survives the panic.
Crash(w) ==
    CASE w.phase \in {"late","orphan"} -> [w EXCEPT !.phase = "orphan"]
      [] OTHER -> Idle(w)
Lifecycle ==
    /\ \/ /\ actor = "up" /\ actor' = "draining" /\ UNCHANGED worker
       \/ /\ actor = "draining" /\ actor' = "down"
          /\ \A k \in Keys : worker[k].phase \in {"idle","orphan"}
          /\ UNCHANGED worker
       \/ /\ actor # "down" /\ actor' = "down"
          /\ worker' = [k \in Keys |-> Crash(worker[k])]
       \/ /\ actor = "down" /\ actor' = "up" /\ UNCHANGED worker
    /\ UNCHANGED <<Network,settled>>
Next == Transport \/ Lifecycle \/ \E k \in Keys : Callback(k)
Spec == Init /\ [][Next]_vars

\* Jobs use the scan sender at both ends. Each error leaves the event
\* pending without a durable attempt limit. A crash between a successful
\* send and its cursor commit can therefore repeat the send.
JobAttempt(k) ==
    /\ actor # "down"
    /\ LET w == worker[k] IN
       \/ /\ actor = "up" /\ w.phase = "idle" /\ Len(settled[k]) < Len(inbox)
          /\ worker' = [worker EXCEPT ![k].phase = "knock", ![k].seq = Len(settled[k])+1]
          /\ UNCHANGED settled
       \/ /\ w.phase = "knock"
          /\ worker' \in {[worker EXCEPT ![k] = Empty],
                           [worker EXCEPT ![k] = Save(w,"delivered")]}
          /\ UNCHANGED settled
       \/ Commit(k,w)
    /\ UNCHANGED <<Network,actor>>
JobNext == Transport \/ Lifecycle \/ \E k \in Keys : JobAttempt(k)
JobSpec == Init /\ [][JobNext]_vars

AppendOnly == [][SubSeq(outbox',1,Len(outbox)) = outbox]_vars
DenseInbox == /\ outbox = Prefix(Len(outbox))
              /\ inbox = SubSeq(outbox,1,Len(inbox))
AcceptedAck == ack <= Len(inbox) /\ replies \subseteq DOMAIN inbox
OrderedOnce == \A k \in Keys :
    /\ Len(settled[k]) <= Len(inbox)
    /\ \A n \in DOMAIN settled[k] : settled[k][n] = n
    /\ worker[k].phase # "idle" =>
         worker[k].seq = Len(settled[k])+1 /\ worker[k].seq \in DOMAIN inbox
OneKnock == \A k \in Keys :
    Cardinality({j \in Keys : Thread(j) = Thread(k) /\ worker[j].phase = "knock"}) <= 1
AttemptBudget == \A k \in Keys : LET w == worker[k] IN
    /\ w.charged \in w.spent..Budget
    /\ Holds(w) => w.charged > w.spent
    /\ (w.phase \in {"save","late","orphan"} /\ w.result = "defer") =>
          w.charged = w.reserved /\ w.charged > w.spent
    /\ (w.phase = "check" /\ w.result = "defer") => w.charged+1 = w.reserved
NoLateAnswer == actor = "down" => \A k \in Keys : worker[k].phase \in {"idle","orphan"}
=============================================================================
