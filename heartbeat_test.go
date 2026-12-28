package main

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type fakeHeartbeatWriter struct{ puts []*dynamodb.PutItemInput }

func (f *fakeHeartbeatWriter) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	f.puts = append(f.puts, in)
	return &dynamodb.PutItemOutput{}, nil
}

func TestHeartbeat(t *testing.T) {
	writer := &fakeHeartbeatWriter{}
	if newHeartbeat(writer) != nil {
		t.Fatal("enabled without a table")
	}
	t.Setenv("P2PQUAKE_HEARTBEAT_TABLE", "beats")
	if newHeartbeat(writer) != nil {
		t.Fatal("enabled without a runner")
	}
	t.Setenv("P2PQUAKE_RUNNER", "lightsail")
	h := newHeartbeat(writer)

	previous := lastReceivedAt.Swap(0)
	t.Cleanup(func() { lastReceivedAt.Store(previous) })
	now := time.Unix(1_800_000_000, 0)
	if err := h.beat(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	lastReceivedAt.Store(now.Add(-30 * time.Second).UnixMilli())
	if err := h.beat(t.Context(), now); err != nil {
		t.Fatal(err)
	}

	first, second := writer.puts[0], writer.puts[1]
	if *first.TableName != "beats" || first.Item["runner"].(*types.AttributeValueMemberS).Value != "lightsail" {
		t.Errorf("wrote %v to %s", first.Item, *first.TableName)
	}
	if got := first.Item["beat_at"].(*types.AttributeValueMemberN).Value; got != "1800000000" {
		t.Errorf("beat_at = %s", got)
	}
	if _, ok := first.Item["last_message_at"]; ok {
		t.Error("last_message_at was written before any message")
	}
	if got := second.Item["last_message_at"].(*types.AttributeValueMemberN).Value; got != "1799999970" {
		t.Errorf("last_message_at = %s", got)
	}
}
