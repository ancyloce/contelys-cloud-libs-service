# outbox.Relay.publish without ORDER BY id: a round reads its rows in any order.
# config: MC.cfg
# rule: KeyOrder
s|^    /\\ batch' = \[batch EXCEPT !\[r\] = SubSeq(ById(Visible), 1, Min(BatchSize, Cardinality(Visible)))\]$|    /\\ \\E s \\in [1..Min(BatchSize, Cardinality(Visible)) -> Visible] : Cardinality(Range(s)) = Len(s) /\\ batch' = [batch EXCEPT ![r] = s]|
