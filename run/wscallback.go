package run

import (
	"marketsub/jcdlog"
	"marketsub/spot_stream"
	"marketsub/util"
	"strconv"
	"time"
)

func wsBooktickerCallback(msg []byte, recvTime time.Time) {
	jcdlog.LogString(jcdlog.Debug,
		"recvTime="+recvTime.Format("2006-01-02T15:04:05.000000Z"),
		"BN_WS",
		"msg="+string(msg))
}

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
}
