// watchdog は、p2pquake-notify が動く Lightsail を見張る Lambda です。
//
// EventBridge から毎分呼ばれ、生存記録 (heartbeat.go) が途絶えたら Lightsail を
// 再起動し、それでも戻らなければ Lightsail を止めて予備の Fargate を起動します。
// 判断は decide.go にあり、ここは実際に手を打つところです。
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/config"
)

const (
	stateKey = "watchdog"
	// Lightsail は頼んでから数十秒で止まるので、次の1分を待たずに同じ実行の中で
	// 確かめます。Lambda のタイムアウト (60秒) までに予備の起動まで済む長さです。
	stopWait     = 35 * time.Second
	stopInterval = 5 * time.Second
)

// platform は AWS と通知先。テストで差し替えます。
type platform interface {
	beat(ctx context.Context) (time.Time, error)
	loadState(ctx context.Context) (state, error)
	saveState(ctx context.Context, s state) error
	serverState(ctx context.Context) (string, error)
	restartServer(ctx context.Context, current string) error
	stopServer(ctx context.Context) error
	standbyWanted(ctx context.Context) (bool, error)
	startStandby(ctx context.Context) error
	notify(ctx context.Context, title, message string, urgent bool)
}

type watchdog struct {
	platform
	now   func() time.Time
	sleep func(time.Duration)
}

func (w *watchdog) run(ctx context.Context) error {
	current, err := w.loadState(ctx)
	if err != nil {
		return fmt.Errorf("load state: %w", err)
	}
	for deadline := w.now().Add(stopWait); ; {
		var act action
		if act, current, err = w.step(ctx, current); err != nil {
			return err
		}
		if (act != actStop && act != actGiveUp) || !w.now().Before(deadline) {
			return nil
		}
		w.sleep(stopInterval)
	}
}

func (w *watchdog) step(ctx context.Context, current state) (action, state, error) {
	seen, err := w.observe(ctx, current)
	if err != nil {
		return actNone, current, err
	}
	act, next := decide(current, seen)
	if act == actStandby {
		return act, next, w.failOver(ctx, next, seen.ServerStopped)
	}
	if next != current {
		// 手を打つ前に残します。あとにすると、残せなかったときに毎分再起動して、
		// 立ち上がる途中のサーバを落とし続けます。
		if err := w.saveState(ctx, next); err != nil {
			return act, current, fmt.Errorf("save state: %w", err)
		}
	}

	switch act {
	case actRestart:
		w.notify(ctx, "地震通知のサーバが止まっています",
			fmt.Sprintf("Lightsail の%s。再起動します。%d 分で戻らなければ予備 (Fargate) に切り替えます。", silence(seen), int(restartGrace.Minutes())), false)
		server, err := w.serverState(ctx)
		if err == nil {
			err = w.restartServer(ctx, server)
		}
		if err != nil {
			// 再起動できなくても、期限が来れば予備に切り替わります。
			log.Printf("restart: %v", err)
		}
	case actStop:
		if current.Phase != phaseStopping {
			w.notify(ctx, "地震通知のサーバが戻りません",
				"再起動しても Lightsail が戻りません。止めて予備 (Fargate) に切り替えます。", true)
		}
		if err := w.stopServer(ctx); err != nil {
			log.Printf("stop: %v", err)
		}
	case actGiveUp:
		w.notify(ctx, "Lightsail に戻せません",
			"予備 (Fargate) が 0 台になりましたが、Lightsail が動き出しません。もう一度予備に切り替えます。", true)
		if err := w.stopServer(ctx); err != nil {
			log.Printf("stop: %v", err)
		}
	case actDuplicate, actStopAgain:
		if act == actDuplicate {
			w.notify(ctx, "地震通知が二重に動いています",
				"予備 (Fargate) に切り替えたあとも Lightsail が動いています。Lightsail を止めます。", true)
		}
		if err := w.stopServer(ctx); err != nil {
			log.Printf("stop: %v", err)
		}
	case actRecovered:
		w.notify(ctx, "地震通知のサーバが戻りました", "Lightsail は再起動で直りました。止まっていた間の地震は通知されていません。", false)
	case actReturned:
		w.notify(ctx, "地震通知を Lightsail に戻しました", "予備 (Fargate) は 0 台です。監視を再開します。", false)
	}
	return act, next, nil
}

// failOver は予備を起動できてから状態を進めます。失敗したら次の1分でやり直します。
func (w *watchdog) failOver(ctx context.Context, next state, serverStopped bool) error {
	if err := w.startStandby(ctx); err != nil {
		w.notify(ctx, "地震通知が止まっています", "予備 (Fargate) を起動できません。1 分後にやり直します。", true)
		return fmt.Errorf("start standby: %w", err)
	}
	if err := w.saveState(ctx, next); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	message := "予備 (Fargate) を起動しました。1〜2 分で通知が再開します。止まっていた間の地震は通知されていません。Lightsail に戻すのは手動です。"
	if !serverStopped {
		message += "Lightsail が止まったことは確かめられていません。動いていれば、同じ地震が 2 回通知されます。"
	}
	w.notify(ctx, "地震通知を予備に切り替えました", message, true)
	return nil
}

func (w *watchdog) observe(ctx context.Context, current state) (observation, error) {
	seen := observation{Now: w.now()}
	var err error
	if seen.Beat, err = w.beat(ctx); err != nil {
		// 記録を読めないのは DynamoDB の側の問題なので、止まったとはみなしません。
		return seen, fmt.Errorf("read heartbeat: %w", err)
	}
	switch current.Phase {
	case phaseStopping:
		seen.ServerStopped = w.serverStopped(ctx)
	case phaseFailedOver, phaseReturning:
		if seen.StandbyWanted, err = w.standbyWanted(ctx); err != nil {
			return seen, fmt.Errorf("read standby: %w", err)
		}
		seen.ServerStopped = seen.StandbyWanted && w.serverStopped(ctx)
	}
	return seen, nil
}

func (w *watchdog) serverStopped(ctx context.Context) bool {
	server, err := w.serverState(ctx)
	if err != nil {
		log.Printf("server state: %v", err)
	}
	return server == "stopped"
}

func silence(seen observation) string {
	if seen.Beat.IsZero() {
		return "生存記録がありません"
	}
	return fmt.Sprintf("生存記録が %d 分ありません", int(seen.Now.Sub(seen.Beat).Minutes()))
}

func main() {
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		log.Fatalf("load AWS config: %v", err)
	}
	p, err := newAWSPlatform(cfg)
	if err != nil {
		log.Fatal(err)
	}
	w := &watchdog{platform: p, now: time.Now, sleep: time.Sleep}
	lambda.Start(w.run)
}
