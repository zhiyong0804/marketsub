package run

import (
	"marketsub/jcdlog"
	"marketsub/spot_stream"
	"marketsub/util"
	"strconv"
	"strings"
	"time"

	"github.com/valyala/fastjson"
)

func wsBooktickerCallback(msg []byte, recvTime time.Time) {
	jcdlog.LogString(jcdlog.Debug,
		"recvTime="+recvTime.Format("2006-01-02T15:04:05.000000Z"),
		"BN_WS",
		"msg="+string(msg))
}

var sendC chan any

func sbeBooktickerCallback(bd *spot_stream.BestBidAskStreamEvent, recvTime time.Time) {

	jcdlog.LogString(jcdlog.Debug,
		"recvTime="+recvTime.Format("2006-01-02T15:04:05.000000Z"),
		"BN_SBE_TICKER",
		"symbol="+string(bd.Symbol),
		"evenTime="+strconv.FormatInt(bd.EventTime, 10),
		"updateId="+strconv.FormatInt(bd.BookUpdateId, 10),
		"askPrice="+util.Int64toStringWithExponent(bd.AskPrice, int(bd.PriceExponent)),
		"askQty="+util.Int64toStringWithExponent(bd.AskQty, int(bd.QtyExponent)),
		"bidPrice="+util.Int64toStringWithExponent(bd.BidPrice, int(bd.PriceExponent)),
		"bidQty="+util.Int64toStringWithExponent(bd.BidQty, int(bd.QtyExponent)),
	)

	if bd.BookUpdateId%1000 == 0 {
		params := map[string]string{
			"id":     strconv.FormatInt(bd.BookUpdateId, 10),
			"method": "time",
		}

		sendC <- params
	}
}

func callbackWsApi(msg []byte, recvTime time.Time) {
	data, err := fastjson.ParseBytes(msg)
	if err != nil {
		jcdlog.LogString(jcdlog.Error, "msg=callbackWsApi failed", "err="+err.Error())
		return
	}

	bnTime := strconv.FormatInt(data.GetInt64("result", "serverTime"), 10)

	if bnTime == "0" {
		jcdlog.LogString(jcdlog.Debug, "msg=callbackWsApi", "res="+string(msg))
		return
	}

	id := string(data.GetStringBytes("id"))
	timeAddUpdateID := strings.Split(id, "-")

	if len(timeAddUpdateID) != 2 {
		jcdlog.LogString(jcdlog.Debug, "msg=callbackWsApi", "res="+string(msg))
		return
	}

	endTime := strconv.FormatInt(recvTime.UnixMicro(), 10)

	jcdlog.LogString(jcdlog.Debug,
		"msg=callbackWsApi",
		"updateId="+timeAddUpdateID[1],
		"startTime="+timeAddUpdateID[0],
		"endTime="+endTime,
		"bnTime="+bnTime)
}
