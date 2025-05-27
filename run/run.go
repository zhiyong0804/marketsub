package run

import (
	"context"
	"fmt"
	"log"
	"marketsub/g"
	"marketsub/jcdlog"
	"os"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v2"
)

type cfg struct {
	SbeTicker        bool   `yaml:"sbe_ticker"`
	WsDepthAndTrade  bool   `yaml:"ws_depth_and_trade"`
	WsAPI            bool   `yaml:"ws_api"`
	AllSymbols       bool   `yaml:"all_symbols"`
	OnlySymbol       string `yaml:"only_symbol"`
	SbeServiceIp     string `yaml:"sbe_service_ip"`
	WsServiceIp      string `yaml:"ws_service_ip"`
	WsAPIServiceIP   string `yaml:"wsapi_service_ip"`
	WsAPIGetBNTime   bool   `yaml:"wsapi_get_bn_time"`
	Ed25519ApiKey    string `yaml:"ed25519_api_key"`
	Ed25519ApiSecret string `yaml:"ed25519_api_secret"`
	ClientCount      int    `yaml:"client_count"`
}

var Config *cfg

func Start(ctx context.Context) {

	InitConfig()

	spotExchange, err := NewBinanceSpotExchange(ctx, "", Config.Ed25519ApiKey, Config.Ed25519ApiSecret)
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

	subSymbols := symbols
	if !Config.AllSymbols {
		subSymbols = []string{Config.OnlySymbol}
	}

	if Config.WsDepthAndTrade {
		err = spotExchange.SubFastWsStreams([]string{""}, subSymbols, Config.WsServiceIp, Config.ClientCount, wsBooktickerCallback, false, true)
		if err != nil {
			msg := "system will stop,SubFastWsStreams err=" + err.Error() +
				"	serverId=" + g.ServerId + "	serverIp=" + g.ServerIp
			jcdlog.LogString(jcdlog.Info, msg)
			g.StopServer(msg)
			return
		}
	}

	if Config.SbeTicker {
		err = spotExchange.SubHightSBEBestPriceStream([]string{""}, subSymbols, Config.SbeServiceIp, Config.ClientCount, sbeBooktickerCallback, true)
		if err != nil {
			msg := "system will stop,SubFastWsStreams err=" + err.Error() +
				"	serverId=" + g.ServerId + "	serverIp=" + g.ServerIp
			jcdlog.LogString(jcdlog.Info, msg)
			g.StopServer(msg)
			return
		}
	}

	if Config.WsAPI {
		sendC, _, err = spotExchange.SubApi(Config.WsAPIServiceIP, callbackWsApi)
		if err != nil {
			msg := "system will stop,SubApi err=" + err.Error() +
				"	serverId=" + g.ServerId + "	serverIp=" + g.ServerIp
			jcdlog.LogString(jcdlog.Info, msg)
			g.StopServer(msg)
			return
		}
	}

	jcdlog.LogString(jcdlog.Info, "msg=SubFastWsStreams succeed ")
	log.Println("msg=SubFastWsStreams succeed ")
}

func InitConfig() {
	// 从yaml文件中读取配置
	fileConfig, err := os.ReadFile("./cfg.yaml")
	if err != nil {
		panic(err)
	}
	err = yaml.Unmarshal(fileConfig, &Config)
	if err != nil {
		panic(err)
	}

	Config.Ed25519ApiSecret = "-----BEGIN PRIVATE KEY-----\n" + Config.Ed25519ApiSecret + "\n-----END PRIVATE KEY-----"

	jcdlog.LogString(jcdlog.Debug, fmt.Sprintf("msg=InitConfig cfg=%+v", Config))
}
