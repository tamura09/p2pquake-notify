package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
)

const (
	logFlushInterval = 5 * time.Second
	logFlushTimeout  = 10 * time.Second
	// 送れないあいだ溜めておく行数。1回の PutLogEvents の上限 (10,000件・1MB) に
	// 収まる数で、あふれたら古いものから捨てます (手元の journal には残ります)。
	logBufferLines = 1000
	logMaxLine     = 900
	// PutLogEvents は、1回の中の時刻の幅が24時間を超えると全体を拒否します。
	logMaxSpan = 23 * time.Hour
)

// cloudWatchLog は標準のログを CloudWatch Logs にも送ります。
//
// Fargate では awslogs が送りますが、Lightsail にはそれが無く、Docker の awslogs は
// 入れ替わる認証情報を読み直しません。ログを1本送るためだけに CloudWatch Agent を
// 常駐させるより、ここで送るほうが 512MB のサーバには軽く済みます。
type cloudWatchLog struct {
	client cloudWatchLogsClient
	group  string
	stream string

	sending sync.Mutex // 終了時の送信が、定期の送信と重ならないように。
	mu      sync.Mutex
	pending []types.InputLogEvent
	dropped int
	created bool
}

type cloudWatchLogsClient interface {
	CreateLogStream(ctx context.Context, in *cloudwatchlogs.CreateLogStreamInput, options ...func(*cloudwatchlogs.Options)) (*cloudwatchlogs.CreateLogStreamOutput, error)
	PutLogEvents(ctx context.Context, in *cloudwatchlogs.PutLogEventsInput, options ...func(*cloudwatchlogs.Options)) (*cloudwatchlogs.PutLogEventsOutput, error)
}

// newCloudWatchLog は、送り先が未設定なら nil を返します (Fargate・ローカル実行)。
func newCloudWatchLog(client cloudWatchLogsClient, now time.Time) *cloudWatchLog {
	group := envOr("P2PQUAKE_LOG_GROUP", "")
	if group == "" {
		return nil
	}
	return &cloudWatchLog{
		client: client,
		group:  group,
		stream: envOr("P2PQUAKE_RUNNER", "unknown") + "/" + now.UTC().Format("2006-01-02T15-04-05.000Z"),
	}
}

// Write は log パッケージから1行ずつ呼ばれます。送信を待たせることはありません。
func (c *cloudWatchLog) Write(line []byte) (int, error) {
	message := strings.TrimRight(string(line), "\n")
	if message == "" {
		return len(line), nil
	}
	if len(message) > logMaxLine {
		message = strings.ToValidUTF8(message[:logMaxLine], "") + "…"
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending = append(c.pending, types.InputLogEvent{
		Message:   aws.String(message),
		Timestamp: aws.Int64(time.Now().UnixMilli()),
	})
	if over := len(c.pending) - logBufferLines; over > 0 {
		c.pending = c.pending[over:]
		c.dropped += over
	}
	return len(line), nil
}

func (c *cloudWatchLog) run(ctx context.Context) {
	ticker := time.NewTicker(logFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.flushOrComplain()
		}
	}
}

// flushOrComplain の失敗は標準エラーにだけ出します。log に出すと、送れない
// ことの記録がまた送る行に加わり、増え続けます。
func (c *cloudWatchLog) flushOrComplain() {
	ctx, cancel := context.WithTimeout(context.Background(), logFlushTimeout)
	defer cancel()
	if err := c.flush(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "cloudwatch logs: %v\n", err)
	}
}

func (c *cloudWatchLog) flush(ctx context.Context) error {
	c.sending.Lock()
	defer c.sending.Unlock()

	c.mu.Lock()
	events, dropped := c.pending, c.dropped
	c.pending, c.dropped = nil, 0
	c.mu.Unlock()
	if len(events) == 0 {
		return nil
	}
	oldest := *events[len(events)-1].Timestamp - logMaxSpan.Milliseconds()
	for *events[0].Timestamp < oldest {
		events = events[1:]
		dropped++
	}

	err := c.send(ctx, events, dropped)
	if err != nil {
		c.mu.Lock()
		c.pending = append(events, c.pending...)
		c.dropped += dropped
		if over := len(c.pending) - logBufferLines; over > 0 {
			c.pending = c.pending[over:]
			c.dropped += over
		}
		c.mu.Unlock()
	}
	return err
}

func (c *cloudWatchLog) send(ctx context.Context, events []types.InputLogEvent, dropped int) error {
	if !c.created {
		if _, err := c.client.CreateLogStream(ctx, &cloudwatchlogs.CreateLogStreamInput{
			LogGroupName: &c.group, LogStreamName: &c.stream,
		}); err != nil {
			// 作れたのに応答だけ失われると、次からはこのエラーになります。
			var exists *types.ResourceAlreadyExistsException
			if !errors.As(err, &exists) {
				return fmt.Errorf("create stream: %w", err)
			}
		}
		c.created = true
	}
	if dropped > 0 {
		events = append([]types.InputLogEvent{{
			Message:   aws.String(fmt.Sprintf("cloudwatch logs: dropped %d older lines", dropped)),
			Timestamp: events[0].Timestamp,
		}}, events...)
	}
	_, err := c.client.PutLogEvents(ctx, &cloudwatchlogs.PutLogEventsInput{
		LogGroupName: &c.group, LogStreamName: &c.stream, LogEvents: events,
	})
	return err
}
