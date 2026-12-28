package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
)

// rotatingCredentialsTTL は、読んだ認証情報を使い回す時間の上限。ファイルは期限の
// 半分が過ぎたあたりで書き換わるので、これより十分短ければ期限切れを踏みません。
const rotatingCredentialsTTL = time.Minute

// rotatingFileCredentials は、外から書き換えられ続ける認証情報ファイルを読みます。
//
// Lightsail にはタスクロールにあたるものが無く、SSM Agent (ハイブリッド登録) が
// /root/.aws/credentials に置く一時的な認証情報を使います。SDK の標準の読み方は
// 起動時に1度読むだけで、ファイルに期限が書かれていないため読み直しもしません。
// ファイルは root だけが読めるので、Lightsail ではコンテナを root (権限はすべて外す) で
// 動かします。イメージの既定の nonroot では読めません。
//
// そのままでは1時間ほどで LINE のグループ一覧も生存記録も失敗し始めるので、
// 期限のあるものとして返し、SDK に読み直させます。
type rotatingFileCredentials struct {
	path string
	now  func() time.Time
}

func (r rotatingFileCredentials) Retrieve(ctx context.Context) (aws.Credentials, error) {
	shared, err := awsconfig.LoadSharedConfigProfile(ctx, awsconfig.DefaultSharedConfigProfile, func(o *awsconfig.LoadSharedConfigOptions) {
		o.CredentialsFiles = []string{r.path}
		o.ConfigFiles = []string{}
	})
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("read %s: %w", r.path, err)
	}
	credentials := shared.Credentials
	if !credentials.HasKeys() {
		return aws.Credentials{}, errors.New(r.path + " has no credentials")
	}
	credentials.Source = "rotatingFileCredentials"
	credentials.CanExpire = true
	credentials.Expires = r.now().Add(rotatingCredentialsTTL)
	return credentials, nil
}

// loadAWSConfig は、AWS_ROTATING_CREDENTIALS_FILE があればそのファイルを、
// 無ければ SDK の標準の探し方 (Fargate ではタスクロール) を使います。
func loadAWSConfig(ctx context.Context) (aws.Config, error) {
	var options []func(*awsconfig.LoadOptions) error
	if path := envOr("AWS_ROTATING_CREDENTIALS_FILE", ""); path != "" {
		options = append(options, awsconfig.WithCredentialsProvider(
			aws.NewCredentialsCache(rotatingFileCredentials{path: path, now: time.Now}),
		))
	}
	return awsconfig.LoadDefaultConfig(ctx, options...)
}
