package run

import (
	"marketsub/jcdlog"
	"marketsub/spot_stream"
	"marketsub/util"
	"strconv"
	"strings"
	"sync/atomic"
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
var side int64 = 0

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
		wsApiSend(bd.BookUpdateId)
	}
}

func wsApiSend(updateId int64) {

	apiMsg := map[string]any{}

	if Config.WsAPIGetBNTime {
		apiMsg["method"] = "time"
		apiMsg["id"] = strconv.FormatInt(time.Now().UnixMicro(), 10) + "-" + strconv.FormatInt(updateId, 10) + "-t"
	} else {
		apiMsg["method"] = "order.place"
		apiMsg["id"] = strconv.FormatInt(time.Now().UnixMicro(), 10) + "-" + strconv.FormatInt(updateId, 10) + "-o"

		sideStr := "BUY"
		if atomic.LoadInt64(&side) == 1 {
			sideStr = "SELL"
			atomic.StoreInt64(&side, 0)
		} else {
			atomic.StoreInt64(&side, 1)
		}

		params := map[string]string{
			"symbol":    "USDCUSDT",
			"side":      sideStr,
			"type":      "MARKET",
			"quantity":  "6",
			"timestamp": strconv.FormatInt(time.Now().UnixMilli(), 10),
		}
		apiMsg["params"] = params
	}
	sendC <- apiMsg
}

func callbackWsApi(msg []byte, recvTime time.Time) {

	jcdlog.LogString(jcdlog.Debug, "msg=callbackWsApi", "res="+string(msg))

	data, err := fastjson.ParseBytes(msg)
	if err != nil {
		jcdlog.LogString(jcdlog.Error, "msg=callbackWsApi failed", "err="+err.Error())
		return
	}

	id := string(data.GetStringBytes("id"))
	timeAddUpdateID := strings.Split(id, "-")

	if len(timeAddUpdateID) != 3 {
		jcdlog.LogString(jcdlog.Debug, "msg=callbackWsApi", "res="+string(msg))
		return
	}

	startTime := timeAddUpdateID[0]
	updateID := timeAddUpdateID[1]
	endTime := strconv.FormatInt(recvTime.UnixMicro(), 10)
	bnTime := ""
	method := timeAddUpdateID[2]

	if method == "t" {
		bnTime = strconv.FormatInt(data.GetInt64("result", "serverTime"), 10)
	} else if method == "o" {
		bnTime = strconv.FormatInt(data.GetInt64("result", "transactTime"), 10)
	} else {
		return
	}

	jcdlog.LogString(jcdlog.Debug,
		"msg=callbackWsApi",
		"method="+method,
		"updateId="+updateID,
		"startTime="+startTime,
		"endTime="+endTime,
		"bnTime="+bnTime)
}
