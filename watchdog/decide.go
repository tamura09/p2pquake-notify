package main

import "time"

const (
	// beatStale を過ぎて生存記録が無ければ止まったとみなします。記録は毎分なので、
	// デプロイの入れ替え (数秒) や早朝の OS の再起動 (1〜2分) では超えません。
	beatStale = 3 * time.Minute
	// restartGrace は、再起動してから記録が戻るのを待つ時間です。
	restartGrace = 3 * time.Minute
	// stopGrace を過ぎても Lightsail の停止を確かめられなければ、二重に通知するほうが
	// 何も届かないよりよいので、予備を起動します。
	stopGrace = 3 * time.Minute
	// returnGrace は、人が予備を止めてから Lightsail が動き出すまで待つ時間です。
	returnGrace = 5 * time.Minute
)

// phase は監視がいまどこまで手を打ったか。DynamoDB に残し、毎分の実行で引き継ぎます。
type phase string

const (
	phaseOK         phase = "ok"
	phaseRestarted  phase = "restarted"
	phaseStopping   phase = "stopping"
	phaseFailedOver phase = "failed_over"
	phaseReturning  phase = "returning"
)

type state struct {
	Phase phase
	Since time.Time
}

// observation は1回の実行で見えたもの。
type observation struct {
	Now           time.Time
	Beat          time.Time // 生存記録が無ければゼロ値
	ServerStopped bool      // Lightsail が stopped だと確かめられた (見る必要があるときだけ)
	StandbyWanted bool      // 予備の desired count が 1 以上
}

type action string

const (
	actNone      action = ""
	actRestart   action = "restart"
	actStop      action = "stop"
	actStandby   action = "standby"
	actRecovered action = "recovered"
	actReturned  action = "returned"
	actGiveUp    action = "give_up"
	actDuplicate action = "duplicate"
	actStopAgain action = "stop_again"
)

// decide は次に打つ手と、打てたときの状態を返します。
//
// 上流の障害では動きません。見ているのはプロセスが生きているかだけで、受信が
// 止まっていることは Grafana のアラートが知らせます。予備に替えても直らないためです。
func decide(s state, o observation) (action, state) {
	alive := !o.Beat.IsZero() && o.Now.Sub(o.Beat) < beatStale
	switch s.Phase {
	case phaseRestarted:
		if alive {
			return actRecovered, state{phaseOK, o.Now}
		}
		if o.Now.Sub(s.Since) >= restartGrace {
			return actStop, state{phaseStopping, o.Now}
		}
	case phaseStopping:
		// ここで記録が戻っていても引き返しません。停止はもう頼んだあとです。
		if o.ServerStopped || o.Now.Sub(s.Since) >= stopGrace {
			return actStandby, state{phaseFailedOver, o.Now}
		}
		return actStop, s
	case phaseFailedOver, phaseReturning:
		// 戻すのは人です。予備を 0 台にして Lightsail を起動すると、監視に戻ります。
		// 予備を止めたのに Lightsail が動き出さなければ、どちらも動いていないので、
		// また予備に切り替えます。
		switch {
		case o.StandbyWanted:
			s.Phase = phaseFailedOver
			// 止めきれなかった Lightsail が動き続けると、同じ地震が2回通知されます。
			// 止まるまで毎分頼み直します。生存記録だけが書けずに通知は動いている
			// こともあるので、記録が無くても頼みます。
			switch {
			case o.ServerStopped:
			case alive:
				return actDuplicate, s
			default:
				return actStopAgain, s
			}
		case alive:
			return actReturned, state{phaseOK, o.Now}
		case s.Phase == phaseFailedOver:
			return actNone, state{phaseReturning, o.Now}
		case o.Now.Sub(s.Since) >= returnGrace:
			return actGiveUp, state{phaseStopping, o.Now}
		}
	default:
		if !alive {
			return actRestart, state{phaseRestarted, o.Now}
		}
	}
	return actNone, s
}
