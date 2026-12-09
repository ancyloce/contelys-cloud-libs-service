# outbox.Relay.publish deleting its rows without waiting until Kafka acknowledged every record
# (Produce instead of ProduceSync): an event can then never take effect.
# config: MC.cfg
# rule: Progress
s|^    /\\ sent\[r\] = Len(batch\[r\])$|    /\\ TRUE|
