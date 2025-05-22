package run

import (
	"context"
	"log"
	"marketsub/g"
	"marketsub/jcdlog"
	"sort"
	"strconv"
	"strings"
)

func Start(ctx context.Context) {

	ed25519ApiKey := "qSZZOvsd3bfI40jCOpQTQc6aND8ZoFHDYFHNX1NmVQFQwcRsqASycWFFVANsawFr"

	spotExchange, err := NewBinanceSpotExchange(ctx, "", ed25519ApiKey)
	if err != nil {
		jcdlog.LogString(jcdlog.Info, "msg=NewBinanceSpotExchange err="+err.Error())
		g.StopServer("system will stop,NewBinanceSpotExchange err=" + err.Error() + "	serverId=" + g.ServerId + "	serverIp=" + g.ServerIp)
		return
	}
	symbols := spotExchange.GetSymbols()
	sort.Strings(symbols)
	symbolstrs := strings.Join(symbols, ",")
	symbolen := len(symbols)
	jcdlog.LogString(jcdlog.Info, "msg=SubFastWsStreams symbols="+symbolstrs, "len="+strconv.Itoa(symbolen))

	// err = spotExchange.SubFastWsStreams([]string{""}, symbols, "", 1, wsBooktickerCallback, false, true)
	// if err != nil {
	// 	msg := "system will stop,SubFastWsStreams err=" + err.Error() +
	// 		"	serverId=" + g.ServerId + "	serverIp=" + g.ServerIp
	// 	jcdlog.LogString(jcdlog.Info, msg)
	// 	g.StopServer(msg)
	// 	return
	// }

	sendC, _, err = spotExchange.SubApi(callbackWsApi)
	if err != nil {
		msg := "system will stop,SubFastWsStreams err=" + err.Error() +
			"	serverId=" + g.ServerId + "	serverIp=" + g.ServerIp
		jcdlog.LogString(jcdlog.Info, msg)
		g.StopServer(msg)
		return
	}

	err = spotExchange.SubHightSBEBestPriceStream([]string{""}, []string{"BTCUSDT"}, "", 8, sbeBooktickerCallback, true)
	if err != nil {
		msg := "system will stop,SubFastWsStreams err=" + err.Error() +
			"	serverId=" + g.ServerId + "	serverIp=" + g.ServerIp
		jcdlog.LogString(jcdlog.Info, msg)
		g.StopServer(msg)
		return
	}
	jcdlog.LogString(jcdlog.Info, "msg=SubFastWsStreams succeed ")
	log.Println("msg=SubFastWsStreams succeed ")
}
