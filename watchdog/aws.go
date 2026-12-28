package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/lightsail"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
)

const (
	beatKey        = "lightsail"
	pushoverURL    = "https://api.pushover.net/1/messages.json"
	notifyDeadline = 8 * time.Second
)

type awsPlatform struct {
	db         *dynamodb.Client
	server     *lightsail.Client
	standby    *ecs.Client
	parameters *ssm.Client
	http       *http.Client

	table, instance, cluster, service string

	webhookParameter, pushoverTokenParameter, pushoverUserParameter string
}

func newAWSPlatform(cfg aws.Config) (*awsPlatform, error) {
	p := &awsPlatform{
		db: dynamodb.NewFromConfig(cfg), server: lightsail.NewFromConfig(cfg),
		standby: ecs.NewFromConfig(cfg), parameters: ssm.NewFromConfig(cfg),
		http: &http.Client{Timeout: notifyDeadline},
	}
	for name, field := range map[string]*string{
		"HEARTBEAT_TABLE": &p.table, "INSTANCE_NAME": &p.instance,
		"ECS_CLUSTER": &p.cluster, "ECS_SERVICE": &p.service,
		"WEBHOOK_PARAMETER_NAME":        &p.webhookParameter,
		"PUSHOVER_TOKEN_PARAMETER_NAME": &p.pushoverTokenParameter,
		"PUSHOVER_USER_PARAMETER_NAME":  &p.pushoverUserParameter,
	} {
		if *field = os.Getenv(name); *field == "" {
			return nil, fmt.Errorf("%s is not set", name)
		}
	}
	return p, nil
}

func (p *awsPlatform) item(ctx context.Context, key string) (map[string]types.AttributeValue, error) {
	out, err := p.db.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &p.table, ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{"runner": &types.AttributeValueMemberS{Value: key}},
	})
	if err != nil {
		return nil, err
	}
	return out.Item, nil
}

// unixField は無い項目をゼロ値の時刻として返します。
func unixField(item map[string]types.AttributeValue, name string) (time.Time, error) {
	number, ok := item[name].(*types.AttributeValueMemberN)
	if !ok {
		return time.Time{}, nil
	}
	seconds, err := strconv.ParseInt(number.Value, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s: %w", name, err)
	}
	return time.Unix(seconds, 0), nil
}

func (p *awsPlatform) beat(ctx context.Context) (time.Time, error) {
	item, err := p.item(ctx, beatKey)
	if err != nil {
		return time.Time{}, err
	}
	return unixField(item, "beat_at")
}

func (p *awsPlatform) loadState(ctx context.Context) (state, error) {
	item, err := p.item(ctx, stateKey)
	if err != nil {
		return state{}, err
	}
	since, err := unixField(item, "since")
	if err != nil {
		return state{}, err
	}
	current := state{Phase: phaseOK, Since: since}
	if value, ok := item["phase"].(*types.AttributeValueMemberS); ok {
		current.Phase = phase(value.Value)
	}
	return current, nil
}

func (p *awsPlatform) saveState(ctx context.Context, s state) error {
	_, err := p.db.PutItem(ctx, &dynamodb.PutItemInput{TableName: &p.table, Item: map[string]types.AttributeValue{
		"runner": &types.AttributeValueMemberS{Value: stateKey},
		"phase":  &types.AttributeValueMemberS{Value: string(s.Phase)},
		"since":  &types.AttributeValueMemberN{Value: strconv.FormatInt(s.Since.Unix(), 10)},
	}})
	return err
}

func (p *awsPlatform) serverState(ctx context.Context) (string, error) {
	out, err := p.server.GetInstanceState(ctx, &lightsail.GetInstanceStateInput{InstanceName: &p.instance})
	if err != nil {
		return "", err
	}
	if out.State == nil {
		return "", nil
	}
	return aws.ToString(out.State.Name), nil
}

func (p *awsPlatform) restartServer(ctx context.Context, current string) error {
	if current == "stopped" {
		_, err := p.server.StartInstance(ctx, &lightsail.StartInstanceInput{InstanceName: &p.instance})
		return err
	}
	_, err := p.server.RebootInstance(ctx, &lightsail.RebootInstanceInput{InstanceName: &p.instance})
	return err
}

func (p *awsPlatform) stopServer(ctx context.Context) error {
	// 固まっている相手なので、OS の終了を待たずに止めます。
	_, err := p.server.StopInstance(ctx, &lightsail.StopInstanceInput{InstanceName: &p.instance, Force: aws.Bool(true)})
	return err
}

func (p *awsPlatform) standbyWanted(ctx context.Context) (bool, error) {
	out, err := p.standby.DescribeServices(ctx, &ecs.DescribeServicesInput{Cluster: &p.cluster, Services: []string{p.service}})
	if err != nil {
		return false, err
	}
	if len(out.Services) != 1 {
		return false, fmt.Errorf("found %d services named %s", len(out.Services), p.service)
	}
	return out.Services[0].DesiredCount > 0, nil
}

func (p *awsPlatform) startStandby(ctx context.Context) error {
	_, err := p.standby.UpdateService(ctx, &ecs.UpdateServiceInput{Cluster: &p.cluster, Service: &p.service, DesiredCount: aws.Int32(1)})
	return err
}

// notify は Pushover と Discord の dev チャンネルへ送ります。送れなくても切り替えは
// 止めません。片方が応答しなくても、もう片方は届くように、期限を分けて同時に送ります。
func (p *awsPlatform) notify(ctx context.Context, title, message string, urgent bool) {
	log.Printf("notify urgent=%t: %s: %s", urgent, title, message)
	var wg sync.WaitGroup
	send := func(name string, deliver func(context.Context) error) {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(ctx, notifyDeadline)
			defer cancel()
			if err := deliver(ctx); err != nil {
				log.Printf("%s: %v", name, err)
			}
		})
	}
	send("pushover", func(ctx context.Context) error { return p.sendPushover(ctx, title, message, urgent) })
	send("discord", func(ctx context.Context) error { return p.sendDiscord(ctx, title, message) })
	wg.Wait()
}

func (p *awsPlatform) parameter(ctx context.Context, name string) (string, error) {
	out, err := p.parameters.GetParameter(ctx, &ssm.GetParameterInput{Name: &name, WithDecryption: aws.Bool(true)})
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(aws.ToString(out.Parameter.Value)), nil
}

func (p *awsPlatform) sendPushover(ctx context.Context, title, message string, urgent bool) error {
	token, err := p.parameter(ctx, p.pushoverTokenParameter)
	if err != nil {
		return err
	}
	user, err := p.parameter(ctx, p.pushoverUserParameter)
	if err != nil {
		return err
	}
	priority := "0"
	if urgent {
		priority = "1" // おやすみモードでも鳴らす
	}
	return p.post(ctx, pushoverURL, "application/x-www-form-urlencoded", url.Values{
		"token": {token}, "user": {user}, "title": {title}, "message": {message}, "priority": {priority},
	}.Encode())
}

func (p *awsPlatform) sendDiscord(ctx context.Context, title, message string) error {
	webhook, err := p.parameter(ctx, p.webhookParameter)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]string{"content": "**" + title + "**\n" + message})
	if err != nil {
		return err
	}
	return p.post(ctx, webhook, "application/json", string(body))
}

func (p *awsPlatform) post(ctx context.Context, target, contentType, body string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader([]byte(body)))
	if err != nil {
		return errors.New("build request") // URL (webhook の秘密) をログに出さない
	}
	req.Header.Set("Content-Type", contentType)
	resp, err := p.http.Do(req)
	if err != nil {
		var withURL *url.Error
		if errors.As(err, &withURL) {
			return withURL.Err // 同じ理由で URL を外す
		}
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}
