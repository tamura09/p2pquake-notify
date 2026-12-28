package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
)

type fakeCloudWatchLogs struct {
	streams int
	fail    bool
	exists  bool
	batches [][]string
}

func (f *fakeCloudWatchLogs) CreateLogStream(context.Context, *cloudwatchlogs.CreateLogStreamInput, ...func(*cloudwatchlogs.Options)) (*cloudwatchlogs.CreateLogStreamOutput, error) {
	f.streams++
	if f.exists {
		return nil, &types.ResourceAlreadyExistsException{}
	}
	return &cloudwatchlogs.CreateLogStreamOutput{}, nil
}

func (f *fakeCloudWatchLogs) PutLogEvents(_ context.Context, in *cloudwatchlogs.PutLogEventsInput, _ ...func(*cloudwatchlogs.Options)) (*cloudwatchlogs.PutLogEventsOutput, error) {
	if f.fail {
		return nil, errors.New("expired token")
	}
	var lines []string
	for _, event := range in.LogEvents {
		lines = append(lines, *event.Message)
	}
	f.batches = append(f.batches, lines)
	return &cloudwatchlogs.PutLogEventsOutput{}, nil
}

func TestCloudWatchLog(t *testing.T) {
	client := &fakeCloudWatchLogs{}
	if newCloudWatchLog(client, time.Now()) != nil {
		t.Fatal("enabled without a log group")
	}
	t.Setenv("P2PQUAKE_LOG_GROUP", "/ecs/p2pquake-notify")
	t.Setenv("P2PQUAKE_RUNNER", "lightsail")
	c := newCloudWatchLog(client, time.Date(2026, 12, 29, 1, 2, 3, 0, time.UTC))
	if c.stream != "lightsail/2026-12-29T01-02-03.000Z" {
		t.Errorf("stream = %s", c.stream)
	}

	if err := c.flush(t.Context()); err != nil || client.streams != 0 {
		t.Fatalf("an empty flush called the API: %v", err)
	}

	client.fail = true
	fmt.Fprintln(c, "first")
	if err := c.flush(t.Context()); err == nil {
		t.Fatal("the failure was hidden")
	}
	client.fail = false
	fmt.Fprintln(c, "second")
	fmt.Fprintln(c, strings.Repeat("あ", 1000))
	if err := c.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := client.batches[0]
	if client.streams != 1 || len(got) != 3 || got[0] != "first" || got[1] != "second" {
		t.Fatalf("streams = %d, got %q", client.streams, got)
	}
	if len(got[2]) > logMaxLine+3 || !strings.HasSuffix(got[2], "あ…") {
		t.Errorf("long line = %d bytes", len(got[2]))
	}
}

func TestCloudWatchLogDropsTheOldest(t *testing.T) {
	t.Setenv("P2PQUAKE_LOG_GROUP", "group")
	client := &fakeCloudWatchLogs{exists: true}
	c := newCloudWatchLog(client, time.Now())
	for i := range logBufferLines + 5 {
		fmt.Fprintf(c, "%d\n", i)
	}
	if err := c.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := client.batches[0]
	if len(got) != logBufferLines+1 || !strings.Contains(got[0], "dropped 5") || got[1] != "5" {
		t.Errorf("%d lines, starting with %q", len(got), got[:2])
	}
}

func TestCloudWatchLogDropsLinesTooOldForOneBatch(t *testing.T) {
	t.Setenv("P2PQUAKE_LOG_GROUP", "group")
	client := &fakeCloudWatchLogs{}
	c := newCloudWatchLog(client, time.Now())
	fmt.Fprintln(c, "yesterday")
	*c.pending[0].Timestamp -= (25 * time.Hour).Milliseconds()
	fmt.Fprintln(c, "today")
	if err := c.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := client.batches[0]; len(got) != 2 || !strings.Contains(got[0], "dropped 1") || got[1] != "today" {
		t.Errorf("got %q", got)
	}
}
