package run

import (
	"marketsub/jcdlog"
	"time"
)

func fastBooktickerCallback(msg []byte, recvTime time.Time) {
	jcdlog.LogString(jcdlog.Debug,
		"recvTime="+recvTime.Format("2006-01-02T15:04:05.000000Z"),
		string(msg))
}
