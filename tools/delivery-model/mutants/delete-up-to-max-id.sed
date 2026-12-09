# outbox.Relay.publish deleting WHERE id <= the batch's highest id, instead of WHERE id = ANY($1):
# a row with a lower id whose transaction committed after the read is deleted unpublished.
# config: MC.cfg
# rule: OutboxSafe
s|^    /\\ outbox' = outbox \\ Range(batch\[r\])$|    /\\ outbox' = outbox \\ {t \\in Visible : \\E u \\in Range(batch[r]) : idOf[t] <= idOf[u]}|
