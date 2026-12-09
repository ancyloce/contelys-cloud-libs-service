------------------------------ MODULE Delivery ------------------------------
(***************************************************************************)
(* Event delivery from one domain service's outbox to one subscription's  *)
(* inbox, as outbox/outbox.go, outbox/relay.go and inbox/inbox.go do it.  *)
(* Each action names the function it stands for. One action is one       *)
(* indivisible step of the code: one SQL statement or transaction, one    *)
(* record appended to Kafka, one offset commit.                            *)
(*                                                                         *)
(* The promise checked: an event that commits in the producer's outbox    *)
(* takes effect in the subscriber's database exactly once, and the events *)
(* about one key take effect in the order their transactions committed,   *)
(* through relay failover, resends, handler failures and a consumer that  *)
(* goes on working after the group gave its partition to another.         *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Txs,          \* the producer's business transactions; each writes one event
    KeyOf,        \* [Txs -> keys]: the thing each event is about (outbox.Event.Key)
    Relays,       \* instances of the producer, each running outbox.Relay.Run
    Consumers,    \* instances of the subscriber, each running inbox.Consumer.Run
    BatchSize,    \* the relay's LIMIT (outbox/relay.go batchSize)
    KeepPosition, \* inbox.Options.KeepPosition
    MaxFaults,    \* how many faults one behaviour may contain
    MaxLog        \* bound on the records in the partition (resends make it grow)

None == "none"
Keys == {KeyOf[t] : t \in Txs}

VARIABLES
    \* The producer's database.
    txState,    \* [Txs -> {"open", "written", "committed"}]
    rowLock,    \* [Keys -> Txs \cup {None}]: the business row that a transaction locks
    idOf,       \* [Txs -> Nat]: the outbox row's id, 0 until written
    nextId,     \* the outbox id sequence, which a rollback does not give back
    outbox,     \* the rows present in the outbox table, committed or not
    commitSeq,  \* the order in which the transactions committed
    \* The relays.
    relayLock,  \* the instance whose session holds pg_try_advisory_lock(relayLock), or None
    rstate,     \* [Relays -> {"follow", "lead", "produce"}]
    batch,      \* [Relays -> Seq(Txs)]: the rows that the round read
    sent,       \* [Relays -> Nat]: how many of them Kafka has appended
    \* Kafka: one partition, which every key hashes to. A record is the Tx of its event.
    log,
    groupOffset, \* the subscription group's committed offset
    gen,         \* the group's generation
    \* The consumers.
    cgen,       \* [Consumers -> Nat]: the generation in which each was last assigned the partition
    pos,        \* [Consumers -> Nat]: offset of the next record to consume
    fetchedTo,  \* [Consumers -> Nat]: end of the records that the current poll handed over
    cstep,      \* [Consumers -> {"ready", "handled"}]: "handled" while a handler's effect waits to commit
    \* The subscriber's database.
    markers,    \* the inbox table: events whose marker committed
    effects,    \* the effects committed, in commit order
    position,   \* inbox_positions.last_offset of the partition, -1 when absent
    faults

producer == <<txState, rowLock, idOf, nextId, outbox, commitSeq>>
relays   == <<relayLock, rstate, batch, sent>>
kafka    == <<log, groupOffset, gen>>
consumer == <<cgen, pos, fetchedTo, cstep>>
inboxDB  == <<markers, effects, position>>
vars     == <<producer, relays, kafka, consumer, inboxDB, faults>>

Range(s) == {s[i] : i \in DOMAIN s}
Max(a, b) == IF a >= b THEN a ELSE b
Min(a, b) == IF a <= b THEN a ELSE b

\* The outbox rows that a new statement sees: those whose transaction committed.
Visible == {t \in outbox : txState[t] = "committed"}

RECURSIVE ById(_)
\* The rows of S in the order of their ids: ORDER BY id.
ById(S) == IF S = {} THEN <<>>
           ELSE LET first == CHOOSE t \in S : \A u \in S : idOf[t] <= idOf[u]
                IN <<first>> \o ById(S \ {first})

\* Where a newly assigned consumer starts: inbox.Consumer.assign and recordedPositions.
Start == IF KeepPosition THEN position + 1 ELSE groupOffset

Init ==
    /\ txState = [t \in Txs |-> "open"]
    /\ rowLock = [k \in Keys |-> None]
    /\ idOf = [t \in Txs |-> 0]
    /\ nextId = 1
    /\ outbox = {}
    /\ commitSeq = <<>>
    /\ relayLock = None
    /\ rstate = [r \in Relays |-> "follow"]
    /\ batch = [r \in Relays |-> <<>>]
    /\ sent = [r \in Relays |-> 0]
    /\ log = <<>>
    /\ groupOffset = 0
    /\ gen = 1
    /\ \E first \in Consumers : cgen = [c \in Consumers |-> IF c = first THEN 1 ELSE 0]
    /\ pos = [c \in Consumers |-> 0]
    /\ fetchedTo = [c \in Consumers |-> 0]
    /\ cstep = [c \in Consumers |-> "ready"]
    /\ markers = {}
    /\ effects = <<>>
    /\ position = -1
    /\ faults = 0

-----------------------------------------------------------------------------
(* The producer: a domain service's transaction that changes a thing and  *)
(* calls outbox.Write. outbox.Write's doc comment makes the order promise *)
(* only when the transaction locks the thing, as a change of its row      *)
(* does; this model locks it before writing the event. Nothing that the   *)
(* model observes happens between the lock and the write, so they are one *)
(* step.                                                                   *)

\* The business change locks the thing's row; outbox.Write then inserts the event, whose id
\* comes from the identity sequence at insert time, not at commit.
WriteEvent(t) ==
    /\ txState[t] = "open"
    /\ rowLock[KeyOf[t]] = None
    /\ rowLock' = [rowLock EXCEPT ![KeyOf[t]] = t]
    /\ idOf' = [idOf EXCEPT ![t] = nextId]
    /\ nextId' = nextId + 1
    /\ outbox' = outbox \cup {t}
    /\ txState' = [txState EXCEPT ![t] = "written"]
    /\ UNCHANGED <<commitSeq, relays, kafka, consumer, inboxDB, faults>>

CommitTx(t) ==
    /\ txState[t] = "written"
    /\ txState' = [txState EXCEPT ![t] = "committed"]
    /\ rowLock' = [rowLock EXCEPT ![KeyOf[t]] = None]
    /\ commitSeq' = Append(commitSeq, t)
    /\ UNCHANGED <<idOf, nextId, outbox, relays, kafka, consumer, inboxDB, faults>>

-----------------------------------------------------------------------------
(* The relay: outbox.Relay.lead and publish.                               *)

\* lead: SELECT pg_try_advisory_lock($1) on the session the relay keeps.
TakeLock(r) ==
    /\ rstate[r] = "follow"
    /\ relayLock = None
    /\ relayLock' = r
    /\ rstate' = [rstate EXCEPT ![r] = "lead"]
    /\ UNCHANGED <<producer, batch, sent, kafka, consumer, inboxDB, faults>>

\* publish: SELECT ... FROM outbox ORDER BY id LIMIT $1, on the lock's session.
ReadBatch(r) ==
    /\ rstate[r] = "lead"
    /\ relayLock = r
    /\ Visible # {}
    /\ batch' = [batch EXCEPT ![r] = SubSeq(ById(Visible), 1, Min(BatchSize, Cardinality(Visible)))]
    /\ sent' = [sent EXCEPT ![r] = 0]
    /\ rstate' = [rstate EXCEPT ![r] = "produce"]
    /\ UNCHANGED <<producer, relayLock, kafka, consumer, inboxDB, faults>>

\* publish: ProduceSync appends the batch in order. It uses no database session, so a
\* relay whose session has ended goes on producing.
Produce(r) ==
    /\ rstate[r] = "produce"
    /\ sent[r] < Len(batch[r])
    /\ log' = Append(log, batch[r][sent[r] + 1])
    /\ sent' = [sent EXCEPT ![r] = sent[r] + 1]
    /\ UNCHANGED <<producer, relayLock, rstate, batch, groupOffset, gen, consumer, inboxDB, faults>>

\* publish: once every record is acknowledged, DELETE FROM outbox WHERE id = ANY($1) in a
\* transaction on the lock's session.
DeleteBatch(r) ==
    /\ rstate[r] = "produce"
    /\ sent[r] = Len(batch[r])
    /\ relayLock = r
    /\ outbox' = outbox \ Range(batch[r])
    /\ rstate' = [rstate EXCEPT ![r] = "lead"]
    /\ batch' = [batch EXCEPT ![r] = <<>>]
    /\ UNCHANGED <<txState, rowLock, idOf, nextId, commitSeq, relayLock, sent, kafka, consumer, inboxDB, faults>>

\* publish fails on a session that has ended, and lead returns: the round's rows stay.
LoseLead(r) ==
    /\ rstate[r] # "follow"
    /\ relayLock # r
    /\ rstate[r] = "produce" => sent[r] = Len(batch[r])
    /\ rstate' = [rstate EXCEPT ![r] = "follow"]
    /\ batch' = [batch EXCEPT ![r] = <<>>]
    /\ UNCHANGED <<producer, relayLock, sent, kafka, consumer, inboxDB, faults>>

\* Fault: Kafka fails or does not acknowledge the produce in time, or the delete fails;
\* lead returns and its deferred pg_advisory_unlock frees the lock. The records that Kafka
\* appended stay in the log, and the rows stay in the outbox to be sent again.
RoundFails(r) ==
    /\ faults < MaxFaults
    /\ rstate[r] = "produce"
    /\ rstate' = [rstate EXCEPT ![r] = "follow"]
    /\ batch' = [batch EXCEPT ![r] = <<>>]
    /\ relayLock' = IF relayLock = r THEN None ELSE relayLock
    /\ faults' = faults + 1
    /\ UNCHANGED <<producer, sent, kafka, consumer, inboxDB>>

\* Fault: the leader's database session ends, and PostgreSQL frees its advisory lock.
SessionEnds(r) ==
    /\ faults < MaxFaults
    /\ relayLock = r
    /\ relayLock' = None
    /\ faults' = faults + 1
    /\ UNCHANGED <<producer, rstate, batch, sent, kafka, consumer, inboxDB>>

-----------------------------------------------------------------------------
(* The consumer: inbox.Consumer.Run, consumeFetches, consume and commit.  *)

Owns(c) == cgen[c] = gen

\* Run: PollRecords hands over the records from the consumer's position on; how many is
\* up to Kafka. The model lets a poll take one record or all that the partition holds.
Poll(c) ==
    /\ Owns(c)
    /\ cstep[c] = "ready"
    /\ pos[c] = fetchedTo[c]
    /\ pos[c] < Len(log)
    /\ \E n \in {pos[c] + 1, Len(log)} : fetchedTo' = [fetchedTo EXCEPT ![c] = n]
    /\ UNCHANGED <<producer, relays, kafka, cgen, pos, cstep, inboxDB, faults>>

\* consume: SELECT EXISTS (... inbox ...). A repeat is done; otherwise the handler runs,
\* outside any transaction, and returns the event's effect.
CheckInbox(c) ==
    /\ cstep[c] = "ready"
    /\ pos[c] < fetchedTo[c]
    /\ IF log[pos[c] + 1] \in markers
          THEN /\ pos' = [pos EXCEPT ![c] = pos[c] + 1]
               /\ UNCHANGED cstep
          ELSE /\ cstep' = [cstep EXCEPT ![c] = "handled"]
               /\ UNCHANGED pos
    /\ UNCHANGED <<producer, relays, kafka, cgen, fetchedTo, inboxDB, faults>>

\* commit: one transaction inserts the marker ON CONFLICT DO NOTHING and, when it inserted
\* it, writes the position (KeepPosition) and the effect. A marker that another consumer
\* committed first makes the event a repeat, and the record is done all the same.
CommitEffect(c) ==
    /\ cstep[c] = "handled"
    /\ LET e == log[pos[c] + 1] IN
       IF e \in markers
          THEN UNCHANGED <<markers, effects, position>>
          ELSE /\ markers' = markers \cup {e}
               /\ effects' = Append(effects, e)
               /\ position' = IF KeepPosition THEN Max(position, pos[c]) ELSE position
    /\ pos' = [pos EXCEPT ![c] = pos[c] + 1]
    /\ cstep' = [cstep EXCEPT ![c] = "ready"]
    /\ UNCHANGED <<producer, relays, kafka, cgen, fetchedTo, faults>>

\* Fault: the handler or the effect's transaction fails. consumeFetches stops the
\* partition at this record and SetOffsets rewinds to it, which drops the rest of the poll.
HandlerFails(c) ==
    /\ faults < MaxFaults
    /\ cstep[c] = "handled"
    /\ cstep' = [cstep EXCEPT ![c] = "ready"]
    /\ fetchedTo' = [fetchedTo EXCEPT ![c] = pos[c]]
    /\ faults' = faults + 1
    /\ UNCHANGED <<producer, relays, kafka, cgen, pos, inboxDB>>

\* consumeFetches: once the poll's records are done or one failed, CommitRecords commits the
\* offset after the last done record. The coordinator refuses a commit from a member of an
\* older generation.
CommitOffset(c) ==
    /\ Owns(c)
    /\ cstep[c] = "ready"
    /\ pos[c] = fetchedTo[c]
    /\ pos[c] # groupOffset
    /\ groupOffset' = pos[c]
    /\ UNCHANGED <<producer, relays, log, gen, consumer, inboxDB, faults>>

\* Fault: the group gives the partition to c, at a rebalance or when the owner's session
\* times out. The old owner is not told: it finishes the records of its poll. c joins only
\* between its polls (BlockRebalanceOnPoll) and starts where assign says.
Reassign(c) ==
    /\ faults < MaxFaults
    /\ ~Owns(c)
    /\ cstep[c] = "ready"
    /\ pos[c] = fetchedTo[c]
    /\ gen' = gen + 1
    /\ cgen' = [cgen EXCEPT ![c] = gen + 1]
    /\ pos' = [pos EXCEPT ![c] = Start]
    /\ fetchedTo' = [fetchedTo EXCEPT ![c] = Start]
    /\ faults' = faults + 1
    /\ UNCHANGED <<producer, relays, log, groupOffset, cstep, inboxDB>>

-----------------------------------------------------------------------------

\* Every event committed, published and in effect: the end of a behaviour. Without this
\* step, TLC would report the end as a deadlock; with it, a deadlock is a state where
\* some event can no longer take effect.
Done ==
    /\ \A t \in Txs : txState[t] = "committed" /\ t \in markers
    /\ outbox = {}
    /\ UNCHANGED vars

Next ==
    \/ \E t \in Txs : WriteEvent(t) \/ CommitTx(t)
    \/ \E r \in Relays : TakeLock(r) \/ ReadBatch(r) \/ Produce(r) \/ DeleteBatch(r)
                         \/ LoseLead(r) \/ RoundFails(r) \/ SessionEnds(r)
    \/ \E c \in Consumers : Poll(c) \/ CheckInbox(c) \/ CommitEffect(c) \/ HandlerFails(c)
                            \/ CommitOffset(c) \/ Reassign(c)
    \/ Done

Spec == Init /\ [][Next]_vars

\* Resends make the partition grow without end; check every behaviour up to MaxLog records.
LogBound == Len(log) <= MaxLog

-----------------------------------------------------------------------------
(* The rules.                                                               *)

\* An event changes the subscriber's database at most once.
EffectOnce ==
    \A t \in Txs : Cardinality({i \in 1..Len(effects) : effects[i] = t}) <= 1

OnKey(s, k) == SelectSeq(s, LAMBDA t : KeyOf[t] = k)

\* The effects about one key are a prefix of that key's commit order: none comes early,
\* none is skipped while a later one takes effect.
KeyOrder ==
    \A k \in Keys :
        LET done == OnKey(effects, k)
            all  == OnKey(commitSeq, k)
        IN Len(done) <= Len(all) /\ done = SubSeq(all, 1, Len(done))

\* Neither the group's committed offset nor the recorded position passes a record whose
\* event has not taken effect, so no restart starts past one.
OffsetsSafe ==
    /\ \A o \in 0..(groupOffset - 1) : log[o + 1] \in markers
    /\ \A o \in 0..position : log[o + 1] \in markers

\* The relay never deletes a committed event that Kafka does not hold.
OutboxSafe ==
    \A t \in Txs : txState[t] = "committed" => t \in outbox \/ t \in Range(log)

TypeOK ==
    /\ txState \in [Txs -> {"open", "written", "committed"}]
    /\ relayLock \in Relays \cup {None}
    /\ rstate \in [Relays -> {"follow", "lead", "produce"}]
    /\ cstep \in [Consumers -> {"ready", "handled"}]
    /\ \A c \in Consumers : pos[c] <= fetchedTo[c] /\ fetchedTo[c] <= Len(log)
    /\ groupOffset <= Len(log)
    /\ markers = Range(effects)
=============================================================================
