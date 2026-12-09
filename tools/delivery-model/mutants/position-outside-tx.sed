# inbox.Consumer.writePosition run in the pool before the handler, instead of in the
# transaction of the event's marker (inbox.Consumer.commit).
# config: MCKeepPosition.cfg
# rule: OffsetsSafe
s|^               /\\ UNCHANGED cstep$|               /\\ UNCHANGED <<cstep, position>>|
s|^               /\\ UNCHANGED pos$|               /\\ UNCHANGED pos /\\ position' = IF KeepPosition THEN Max(position, pos[c]) ELSE position|
s|cgen, fetchedTo, inboxDB, faults>>$|cgen, fetchedTo, markers, effects, faults>>|
