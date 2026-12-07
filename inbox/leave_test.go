package inbox_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-libs-service/internal/waittest"
)

// stopBound is how long a consumer may take to stop: the 5 s within which it leaves its group, and
// a second for the test's machine.
const stopBound = 6 * time.Second

// silentMember joins the subscription's consumer group, takes the topic's three partitions and
// then falls silent, as an instance that was killed without leaving. The group waits for it in its
// next rebalance until its session of 45 s times out, the session of franz-go's default. It
// returns its member identifier.
func (k *kafka) silentMember(t *testing.T) string {
	t.Helper()
	ctx, client := context.Background(), k.client(t)
	metadata := kmsg.NewConsumerMemberMetadata()
	metadata.Topics = []string{topic}
	protocol := kmsg.NewJoinGroupRequestProtocol()
	protocol.Name, protocol.Metadata = "cooperative-sticky", metadata.AppendTo(nil)
	join := kmsg.NewPtrJoinGroupRequest()
	join.Group, join.ProtocolType, join.Protocols = group, "consumer", []kmsg.JoinGroupRequestProtocol{protocol}
	join.SessionTimeoutMillis, join.RebalanceTimeoutMillis = 45000, 60000
	var joined *kmsg.JoinGroupResponse
	for joined == nil {
		response, err := join.RequestWith(ctx, client)
		if err != nil {
			t.Fatal(err)
		}
		switch err := kerr.ErrorForCode(response.ErrorCode); {
		case response.ErrorCode == kerr.MemberIDRequired.Code:
			join.MemberID = response.MemberID
		case err != nil:
			t.Fatalf("JoinGroup: %v", err)
		default:
			joined = response
		}
	}
	topicAssignment := kmsg.NewConsumerMemberAssignmentTopic()
	topicAssignment.Topic, topicAssignment.Partitions = topic, []int32{0, 1, 2}
	assignment := kmsg.NewConsumerMemberAssignment()
	assignment.Topics = append(assignment.Topics, topicAssignment)
	own := kmsg.NewSyncGroupRequestGroupAssignment()
	own.MemberID, own.MemberAssignment = joined.MemberID, assignment.AppendTo(nil)
	sync := kmsg.NewPtrSyncGroupRequest()
	sync.Group, sync.Generation, sync.MemberID = group, joined.Generation, joined.MemberID
	sync.ProtocolType, sync.Protocol = kmsg.StringPtr("consumer"), joined.Protocol
	sync.GroupAssignment = append(sync.GroupAssignment, own)
	synced, err := sync.RequestWith(ctx, client)
	if err == nil {
		err = kerr.ErrorForCode(synced.ErrorCode)
	}
	if err != nil {
		t.Fatalf("SyncGroup: %v", err)
	}
	return joined.MemberID
}

// describe returns the state of the subscription's consumer group and how many partitions each of
// its members holds.
func (k *kafka) describe(t *testing.T) (string, map[string]int) {
	t.Helper()
	request := kmsg.NewPtrDescribeGroupsRequest()
	request.Groups = []string{group}
	response, err := request.RequestWith(context.Background(), k.client(t))
	if err != nil {
		t.Fatal(err)
	}
	described := response.Groups[0]
	members := map[string]int{}
	for _, member := range described.Members {
		members[member.MemberID] = 0
		var assignment kmsg.ConsumerMemberAssignment
		_ = assignment.ReadFrom(member.MemberAssignment)
		for _, held := range assignment.Topics {
			members[member.MemberID] += len(held.Partitions)
		}
	}
	return described.State, members
}

func TestAConsumerThatStopsWhileItsGroupRebalancesLeavesItWithinABound(t *testing.T) {
	k := newKafka(t, 3)
	silent := k.silentMember(t)
	stop := run(t, newDatabase(t), k.options(), skipEvery)
	// The consumer's join begins a rebalance, which waits for the silent member.
	waittest.Eventually(t, 10*time.Second, func() bool {
		state, members := k.describe(t)
		return state == "PreparingRebalance" && len(members) == 2
	}, "the consumer's join did not begin a rebalance")

	began := time.Now()
	stop()
	if took := time.Since(began); took > stopBound {
		t.Fatalf("Run returned %v after its context ended, want at most %v", took.Round(time.Millisecond), stopBound)
	}
	if _, members := k.describe(t); !slices.Equal(slices.Sorted(maps.Keys(members)), []string{silent}) {
		t.Errorf("the group's members after the consumer stopped = %v, want the silent member alone, %s", members, silent)
	}
}

func TestAConsumerThatStopsLeavesItsGroupSoThatAnotherTakesItsPartitionsAtOnce(t *testing.T) {
	k := newKafka(t, 3)
	pool := newDatabase(t)
	var staying handled
	stop := run(t, pool, k.options(), skipEvery)
	run(t, pool, k.options(), func(_ context.Context, e inbox.Event) (inbox.Effect, error) {
		staying.add(e)
		return nil, nil
	})
	waittest.Eventually(t, 20*time.Second, func() bool {
		state, members := k.describe(t)
		if state != "Stable" || len(members) != 2 {
			return false
		}
		for _, partitions := range members {
			if partitions == 0 {
				return false
			}
		}
		return true
	}, "the two consumers did not share the topic's partitions")

	began := time.Now()
	stop()
	if took := time.Since(began); took > stopBound {
		t.Fatalf("Run returned %v after its context ended, want at most %v", took.Round(time.Millisecond), stopBound)
	}
	producer := k.client(t, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	var ids []string
	for partition := range int32(3) {
		e := newEvent(fmt.Sprintf("organization-%d", partition), "issued")
		record := e.record()
		record.Partition = partition
		if err := producer.ProduceSync(context.Background(), record).FirstErr(); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, e.id)
	}
	// Without a leave, the partitions of the stopped consumer would wait for its session of 45 s.
	waittest.Eventually(t, 15*time.Second, func() bool {
		got := staying.ids()
		for _, id := range ids {
			if !slices.Contains(got, id) {
				return false
			}
		}
		return true
	}, "the staying consumer did not take every partition at once")
}
