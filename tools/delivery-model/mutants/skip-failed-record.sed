# inbox.Consumer.consumeFetches going on past a record whose handler failed, instead of
# stopping the partition there and rewinding to it with SetOffsets.
# config: MC.cfg
# rule: KeyOrder
s|^    /\\ fetchedTo' = \[fetchedTo EXCEPT !\[c\] = pos\[c\]\]$|    /\\ pos' = [pos EXCEPT ![c] = pos[c] + 1]|
s|^    /\\ UNCHANGED <<producer, relays, kafka, cgen, pos, inboxDB>>$|    /\\ UNCHANGED <<producer, relays, kafka, cgen, fetchedTo, inboxDB>>|
