# inbox.Consumer.commit without its conflict check: the effect commits even when another
# consumer committed the event's marker first (INSERT ... ON CONFLICT DO NOTHING, RowsAffected).
# config: MC.cfg
# rule: EffectOnce
s|^       IF e \\in markers$|       IF FALSE|
