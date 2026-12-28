package main

import (
	"context"
	"log"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const (
	heartbeatInterval = time.Minute
	heartbeatTimeout  = 10 * time.Second
)

// heartbeat は、動いていることを DynamoDB に毎分書きます。
//
// 読むのは予備への切り替えを決める監視です。Grafana へ送るメトリクスと別に持つのは、
// 切り替えの判断を AWS の外のサービスに頼らないためです。書けなくても通知は止めません。
type heartbeat struct {
	client heartbeatWriter
	table  string
	// runner は動いている場所 (lightsail など)。表のキーなので、予備が書いた
	// 記録で本体が生きているように見えることはありません。
	runner string
}

type heartbeatWriter interface {
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, options ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
}

// newHeartbeat は、表か場所が未設定なら nil を返します (ローカル実行用)。
func newHeartbeat(client heartbeatWriter) *heartbeat {
	table, runner := envOr("P2PQUAKE_HEARTBEAT_TABLE", ""), envOr("P2PQUAKE_RUNNER", "")
	if table == "" || runner == "" {
		return nil
	}
	return &heartbeat{client: client, table: table, runner: runner}
}

func (h *heartbeat) run(ctx context.Context) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		if err := h.beat(ctx, time.Now()); err != nil && ctx.Err() == nil {
			log.Printf("heartbeat: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (h *heartbeat) beat(ctx context.Context, now time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, heartbeatTimeout)
	defer cancel()

	item := map[string]types.AttributeValue{
		"runner":       &types.AttributeValueMemberS{Value: h.runner},
		"beat_at":      unixSeconds(now),
		"ws_connected": &types.AttributeValueMemberBOOL{Value: wsConnected.Load()},
	}
	// 上流の障害と自分の障害を見分けるための記録。まだ受信していなければ書きません。
	// 接続できただけで進む lastMessageAt は使いません。繋がるのに何も流れてこない
	// 障害が見えなくなるためです。
	if last := lastReceivedAt.Load(); last > 0 {
		item["last_message_at"] = unixSeconds(time.UnixMilli(last))
	}
	_, err := h.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(h.table), Item: item})
	return err
}

func unixSeconds(at time.Time) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(at.Unix(), 10)}
}
