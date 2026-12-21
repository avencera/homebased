-------------------------- MODULE HomebasedQueue ---------------------------
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS Recovery, Bar, Gpus
VARIABLES jobs, runs, finals, up, policy, tasks, passed
vars == <<jobs, runs, finals, up, policy, tasks, passed>>

\* Resource 0 is a lower-named GPU on another machine. A target of -1
\* means Any within the assigned machine. Job id breaks same-level ties.
J == IF Recovery THEN 1..2 ELSE 1..3
Machine(r) == IF r = 0 THEN "peer" ELSE "local"
Local == {r \in 0..Gpus : Machine(r) = "local"}
Allows(j,r) == r \in Local /\ (policy.pin[j] = -1 \/ policy.pin[j] = r)
Level(j) == policy.level[j]
Peak(j) == policy.peak[j]
Before(i,j) == Level(i) > Level(j) \/ (Level(i) = Level(j) /\ i < j)
First(S) == CHOOSE i \in S : ~\E j \in S : Before(j,i)
Min(S) == CHOOSE i \in S : \A j \in S : i <= j
RECURSIVE Sum(_, _)
Sum(S,f) == IF S = {} THEN 0 ELSE
    LET i == CHOOSE j \in S : TRUE IN f[i] + Sum(S \ {i}, f)
Cost(S) == Sum(S,policy.peak)

None == [gpu |-> -1, phase |-> "none", life |-> "gone", old |-> FALSE,
         expired |-> FALSE, signal |-> "none"]
Run(r) == [None EXCEPT !.gpu = r, !.phase = "launch", !.life = "spawn"]
Executing(r) == [Run(r) EXCEPT !.phase = "exec", !.life = "child"]
Active(p) == p \in {"launch","exec","cancel","yield","restart"}
Preempting(p) == p \in {"yield","restart"}
Claims == {j \in J : jobs[j] = "active"}
Room == Bar - policy.used - Cost(Claims)
Queued == {j \in J : jobs[j] = "queued" /\ runs[j].phase = "none"}
Free == Local \ {runs[j].gpu : j \in J}

\* The first pass consumes a free resource even when the peak fails.
\* Keeping the per-job assignment also identifies the job ahead of a hold.
RECURSIVE Walk(_, _)
Walk(todo,p) ==
    IF todo = {} THEN p
    ELSE LET j == First(todo)
             available == {r \in p.free : Allows(j,r)}
             next == IF available = {}
                     THEN [p EXCEPT !.busy = @ \cup {j}]
                     ELSE LET r == Min(available)
                              fits == Peak(j) = 0 \/ Peak(j) <= p.room
                          IN [p EXCEPT !.free = @ \ {r}, !.pick[j] = r,
                                !.room = @ - Peak(j),
                                !.start = IF fits THEN @ \cup {j} ELSE @,
                                !.wait = IF fits THEN @ ELSE @ \cup {j}]
         IN Walk(todo \ {j},next)
Plan == Walk(Queued,[free |-> Free, pick |-> [j \in J |-> -1],
                      room |-> Room, busy |-> {}, start |-> {}, wait |-> {}])

\* A competing task may take room after the snapshot. Each grant sees
\* earlier launches in claims, and earlier refusals in held_back.
RECURSIVE Grant(_, _, _, _)
Grant(todo,p,claimed,back) ==
    IF todo = {} THEN p
    ELSE LET j == First(todo)
             tail == todo \ {j}
         IN IF Peak(j) = 0 \/ Peak(j) <= Room-policy.drift-claimed-back
            THEN Grant(tail,p,claimed+Peak(j),back)
            ELSE Grant(tail,[p EXCEPT !.start = @ \ {j}, !.wait = @ \cup {j}],
                       claimed,back+Peak(j))
Granted(p) == Grant(p.start,p,0,0)

\* Only waits ahead of the challenger cost room. Every launch costs room.
Headroom(p,j) == p.room + Cost({i \in p.wait : Before(j,i)})
Victims(p,j) == {v \in J :
    /\ runs[v].phase = "exec" /\ Allows(j,runs[v].gpu)
    /\ Level(v) < Level(j) /\ ~(policy.hold[v] /\ runs[v].old)
    /\ Peak(j) = 0 \/ Peak(j) <= Headroom(p,j) + Peak(v)}
\* The two-victim snapshots use distinct start times, job 3 more recent.
Rank(v) == 10*Level(v) + (IF policy.mode[v] = "restart" THEN 0 ELSE 4) - v
Stop(p) ==
    LET waiting == {j \in p.busy : Victims(p,j) # {}}
    IN IF waiting = {} \/ (\E i \in J : Preempting(runs[i].phase))
       THEN [forJob |-> 0, victim |-> 0]
       ELSE LET j == First(waiting)
                vs == Victims(p,j)
            IN [forJob |-> j, victim |-> CHOOSE v \in vs : Rank(v) = Min({Rank(i) : i \in vs})]

NextFor(p,j) == {r \in Local :
    Allows(j,r) /\ ~\E i \in p.busy : Before(i,j) /\ Allows(i,r)}
Credit(p,r) ==
    LET ahead == {i \in J : runs[i].gpu = r \/ p.pick[i] = r}
        i == CHOOSE a \in ahead : TRUE
    IN IF i \in Claims \cup p.start \cup p.wait THEN Peak(i) ELSE 0
Held(p,j) ==
    LET rs == NextFor(p,j)
    IN IF j \notin p.busy \/ ~policy.holdRoom[j] \/ rs = {} THEN 0
       ELSE LET credit == Min({Credit(p,r) : r \in rs})
            IN IF credit >= Peak(j) THEN 0 ELSE Peak(j)-credit
Reserved(p,j) == IF j \in p.wait THEN Peak(j) ELSE Held(p,j)

\* Ready tasks are in stable descending level order. Even a failed
\* declared task consumes its place. Undeclared tasks only see waits.
T == IF Recovery THEN {} ELSE 1..3
TaskLevel == <<3,2,1>>
TaskPeak == <<policy.highPeak,policy.taskPeak,0>>
Ahead(p,t) == {j \in J : Level(j) >= TaskLevel[t]}
Admit(p,t) ==
    IF TaskPeak[t] = 0 THEN p.wait \cap Ahead(p,t) = {}
    ELSE LET held == Sum(Ahead(p,t),[j \in J |-> Reserved(p,j)])
         IN Sum(1..t,TaskPeak) <= Room - policy.drift - Cost(p.start) - held

\* Check the result against the snapshot, independently of the mutable
\* free list, the running balance and the victim's packed sort key.
ServingOrder(p) ==
    \A j \in Queued :
        LET earlier == {i \in Queued : Before(i,j) /\ p.pick[i] # -1}
            left == {r \in Free : Allows(j,r)} \ {p.pick[i] : i \in earlier}
        IN IF left = {} THEN j \in p.busy
           ELSE /\ p.pick[j] = Min(left)
                /\ (j \in p.start) = (Peak(j) = 0 \/ Cost(earlier)+Peak(j) <= Room)
                /\ (j \in p.wait) = (j \notin p.start)
StopSafe(p,s) ==
    IF s.victim = 0 THEN
        (\E i \in J : Preempting(runs[i].phase)) \/ (\A i \in p.busy : Victims(p,i) = {})
    ELSE
    LET v == s.victim
        j == s.forJob
        spent == Cost(p.start) + Cost({i \in p.wait : Before(i,j)})
    IN /\ j \in p.busy /\ Allows(j,runs[v].gpu) /\ runs[v].phase = "exec"
       /\ Level(v) < Level(j) /\ (runs[v].old => ~policy.hold[v])
       /\ Peak(j) = 0 \/ spent + Peak(j) <= Room + Peak(v)
       /\ \A i \in p.busy : Before(i,j) => Victims(p,i) = {}
       /\ \A i \in Victims(p,j) :
            /\ Level(v) <= Level(i)
            /\ Level(v) = Level(i) =>
                /\ policy.mode[i] = "restart" => policy.mode[v] = "restart"
                /\ policy.mode[i] = policy.mode[v] => v >= i
TaskSafe(p,t) ==
    LET waits == {j \in p.wait : Level(j) >= TaskLevel[t]}
        holds == {j \in p.busy : Level(j) >= TaskLevel[t] /\ policy.holdRoom[j]}
        remaining == p.room - policy.drift + Cost(p.wait \ waits) - Sum(1..t,TaskPeak)
    IN IF TaskPeak[t] = 0 THEN Admit(p,t) = (waits = {})
       ELSE /\ Admit(p,t) = (remaining >= Sum(holds,[j \in J |-> Held(p,j)]))
            /\ Admit(p,t) => \A j \in holds : \A r \in NextFor(p,j) :
                  remaining + Credit(p,r) >= Peak(j)
ValidPlan ==
    ~passed /\ up =>
    LET p == Plan
        g == Granted(p)
    IN /\ ServingOrder(p) /\ StopSafe(p,Stop(p))
       /\ \A j \in p.start :
            LET prefix == {i \in p.start : i = j \/ Before(i,j)}
            IN (j \in g.start) = (Peak(j) = 0 \/ Cost(prefix)+policy.drift <= Room)
       /\ \A t \in T : TaskSafe(g,t)

Schedule ==
    /\ up /\ ~passed
    /\ LET snapshot == Plan
           p == Granted(snapshot)
           s == Stop(snapshot)
       IN /\ jobs' = [j \in J |-> IF j \in p.start THEN "active" ELSE jobs[j]]
          /\ runs' = [j \in J |->
                 IF j \in p.start THEN Run(p.pick[j])
                 ELSE IF j = s.victim THEN [runs[j] EXCEPT !.phase = policy.mode[j]]
                 ELSE runs[j]]
          /\ tasks' = {t \in T : Admit(p,t)}
    /\ passed' = ~Recovery
    /\ UNCHANGED <<up, policy, finals>>

\* Snapshot exploration varies both the waiting line and the incumbent
\* jobs. Recovery explores successive passes and faults on one machine.
Init ==
    /\ up = TRUE /\ passed = FALSE /\ tasks = {}
    /\ finals = [j \in J |-> 0]
    /\ IF Recovery
       THEN /\ jobs = <<"queued","new">> /\ runs = <<None,None>>
            /\ \E m \in {"restart","yield"} :
                policy = [level |-> <<1,2>>, peak |-> <<1,2>>, used |-> 0,
                          pin |-> <<-1,1>>, mode |-> <<m,"restart">>,
                          hold |-> <<TRUE,FALSE>>, holdRoom |-> <<FALSE,TRUE>>,
                          taskPeak |-> 0, highPeak |-> 0, drift |-> 0]
       ELSE /\ \E active \in {{},{1},{1,3}}, old \in BOOLEAN :
                  /\ jobs = [j \in J |-> IF j \in active THEN "active" ELSE "queued"]
                  /\ runs = [j \in J |-> IF j \in active THEN
                         [Executing(IF j = 1 THEN 1 ELSE 2) EXCEPT !.old = old] ELSE None]
            /\ \E pin \in {-1,1}, used \in 0..Bar, peak \in 0..2, level \in 1..2,
                  mode \in {"yield","restart"}, demand \in 0..2, hold \in BOOLEAN,
                  high \in 0..1, drift \in 0..2, challenger \in 2..3 :
                 policy = [level |-> <<1,challenger,level>>, peak |-> <<1,3,peak>>, used |-> used,
                           pin |-> <<-1,pin,-1>>, mode |-> <<mode,"restart","yield">>,
                           hold |-> <<TRUE,FALSE,FALSE>>, holdRoom |-> <<FALSE,hold,FALSE>>,
                           taskPeak |-> demand, highPeak |-> high, drift |-> drift]
            /\ Room >= policy.drift

Change(j,r) ==
    /\ runs' = [runs EXCEPT ![j] = r]
    /\ UNCHANGED <<jobs,finals>>
SetJob(j,state) ==
    /\ jobs' = [jobs EXCEPT ![j] = state]
    /\ finals' = [finals EXCEPT ![j] = IF state \in {"done","cancelled","failed"} THEN @+1 ELSE @]
Finish(j,state,life) ==
    /\ SetJob(j,state)
    /\ runs' = [runs EXCEPT ![j] = [None EXCEPT !.gpu = runs[j].gpu,
                                              !.phase = "clean", !.life = life]]
Cancel(j,r) ==
    \/ /\ jobs[j] = "queued" /\ SetJob(j,"cancelled") /\ UNCHANGED runs
    \/ /\ jobs[j] = "active" /\ r.phase # "cancel"
       /\ Change(j,[r EXCEPT !.phase = "cancel"])
Due(j) == runs[j].phase = "launch" /\ runs[j].expired /\ runs[j].life \in {"spawn","gone"}
Abandon(j) ==
    /\ up /\ Due(j) /\ Finish(j,"queued","gone")
    /\ UNCHANGED <<up,policy,tasks,passed>>
Worker(j,r) ==
    \/ /\ r.life = "spawn"
       /\ \E l \in {"claimed","gone"} : Change(j,[r EXCEPT !.life = l])
    \/ /\ r.life = "claimed" /\ r.signal = "none"
       /\ Change(j,[r EXCEPT !.life = "child", !.phase = IF @ = "launch" THEN "exec" ELSE @])
    \/ /\ r.life \in {"claimed","child"}
       /\ Change(j,[r EXCEPT !.life = IF @ = "child" THEN "lostChild" ELSE "lost"])
    \/ /\ up /\ r.life \in {"lost","lostChild"}
       /\ Finish(j,IF r.phase = "cancel" THEN "cancelled" ELSE "failed",
                    IF r.life = "lostChild" THEN "orphan" ELSE "gone")
    \/ /\ r.life = "child"
       /\ \E l \in {"gone","orphan"} : Finish(j,"done",l)
    \/ /\ r.life \in {"claimed","child"} /\ r.signal # "none"
       /\ Finish(j,IF r.phase = "cancel" THEN "cancelled" ELSE "queued","gone")
Signal(j,r) ==
    /\ up /\ r.phase \in {"cancel","restart","yield"} /\ r.signal # r.phase
    /\ IF r.life \in {"spawn","gone"} THEN Finish(j,"cancelled","gone")
       ELSE Change(j,[r EXCEPT !.signal = r.phase])
Cleanup(j,r) ==
    /\ up
    /\ \/ /\ r.phase = "clean" /\ Change(j,[r EXCEPT !.phase = "attention"])
       \/ /\ r.phase = "clean" /\ Change(j,None)
       \* An operator removes leftovers before releasing the exact hold.
       \/ /\ r.phase = "attention" /\ r.life = "orphan"
          /\ Change(j,[r EXCEPT !.life = "gone"])
       \/ /\ r.phase = "attention" /\ r.life = "gone" /\ Change(j,None)
Step(j) ==
    /\ LET r == runs[j] IN
       \/ /\ up /\ jobs[j] = "new" /\ SetJob(j,"queued") /\ UNCHANGED runs
       \/ Cancel(j,r) \/ Worker(j,r) \/ Signal(j,r) \/ Cleanup(j,r)
       \/ /\ r.phase = "launch" /\ ~r.expired /\ Change(j,[r EXCEPT !.expired = TRUE])
       \/ /\ r.phase = "exec" /\ ~r.old /\ Change(j,[r EXCEPT !.old = TRUE])
    /\ UNCHANGED <<up,policy,tasks,passed>>
Restart ==
    /\ up' = ~up
    /\ UNCHANGED <<jobs,runs,finals,policy,tasks,passed>>
Next == Schedule \/ (Recovery /\ (Restart \/ \E j \in J : Step(j) \/ Abandon(j)))
        \/ (passed /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ \A j \in J : WF_vars(Abandon(j))

Exclusive ==
    /\ \A r \in Local : Cardinality({j \in J : runs[j].gpu = r}) <= 1
    /\ \A j \in J : runs[j].life # "gone" => runs[j].gpu \in Local
Ownership ==
    \A j \in J :
        /\ (jobs[j] = "active") = Active(runs[j].phase)
        /\ runs[j].phase # "none" => Allows(j,runs[j].gpu)
        /\ runs[j].life = "orphan" => runs[j].phase \in {"clean","attention"}
        /\ runs[j].life = "child" => runs[j].phase # "launch"
Once == \A j \in J : finals[j] = IF jobs[j] \in {"done","failed","cancelled"} THEN 1 ELSE 0
Capacity == Room >= Sum(tasks,TaskPeak) + policy.drift
AttentionFence == [][\A j \in J :
    runs[j].phase = "attention" /\ runs[j].life = "orphan" =>
        runs'[j].phase = "attention" /\ runs'[j].gpu = runs[j].gpu]_vars
OneStop == Cardinality({j \in J : Preempting(runs[j].phase)}) <= 1
Confirmation == \A j \in J : (Due(j) /\ up) ~> (~Due(j) \/ ~up)
=============================================================================
