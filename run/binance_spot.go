package run

import (
	"context"
	"crypto/ed25519"
	"crypto/md5"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"marketsub/g"
	"marketsub/jcdhttp"
	"marketsub/jcdlog"
	"marketsub/jcdws"
	"marketsub/sbews"
	"marketsub/spot_stream"
	"marketsub/util"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/valyala/fastjson"
)

type BinanceSpotExchange struct {
	ctx              context.Context
	ed25519ApiKey    string
	ed25519ApiSecret ed25519.PrivateKey // ed25519私钥
	localIP          string             //绑定的本地IP,如果为空，则证明是单ip模式
	symbolsInitFlag  bool               // 交易对信息是否初始化
	baseHTTPUrl      string             // baseUrl
	baseStreamUrl    string             // 行情流地址
	exchangeInfoHash string             // 交易所信息hash
	symbols          []string           //所有交易对
}

func NewBinanceSpotExchange(ctx context.Context, localIP, ed25519ApiKey, ed25519ApiSecretStr string) (*BinanceSpotExchange, error) {
	exchange := &BinanceSpotExchange{
		ctx:              ctx,
		localIP:          localIP,
		ed25519ApiKey:    ed25519ApiKey,
		symbolsInitFlag:  false,
		baseHTTPUrl:      "https://api.binance.com",
		baseStreamUrl:    "wss://stream.binance.com:443",
		exchangeInfoHash: "",
	}

	if ed25519ApiSecretStr != "" {
		block, _ := pem.Decode([]byte(ed25519ApiSecretStr))
		if block == nil {
			return nil, errors.New("ed25519PrivateKey error")
		}
		priv, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, err
		}
		exchange.ed25519ApiSecret = priv.(ed25519.PrivateKey)
	}

	err := exchange.init()
	if err != nil {
		jcdlog.LogString(jcdlog.Error, "BinanceSpotExchange init error	error="+err.Error())
		return nil, err
	}
	return exchange, nil
}
func (e *BinanceSpotExchange) init() error {
	// 初始化交易规范
	var err error
	for i := 0; i < 3; i++ {
		err = e.syncSymbolInfo()
		if err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		jcdlog.LogString(jcdlog.Error, "msg=syncSymbolInfo error	error="+err.Error())
		return err
	}
	//定时同步交易对信息
	go func() {
		interval := 60
		jcdlog.LogString(jcdlog.Info, "msg=syncSymbolInfo	interval="+strconv.Itoa(int(interval)))
		ticker := time.NewTicker(time.Second * time.Duration(interval))
		for {
			select {
			case <-e.ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				e.syncSymbolInfo()
			}
		}
	}()
	return nil
}

// syncSymbolInfo 同步交易规范
func (e *BinanceSpotExchange) syncSymbolInfo() error {
	start := time.Now()
	jcdlog.LogString(jcdlog.Info, "msg=syncSymbolInfo start")

	httpClient := jcdhttp.NewHttpClientWithIP(e.localIP)
	req := httpClient.Req
	resp := httpClient.Resp
	defer httpClient.Drop()

	urlPath := e.baseHTTPUrl + "/api/v3/exchangeInfo"
	req.SetRequestURI(urlPath)
	req.Header.SetMethod("GET")

	err := httpClient.Client.DoTimeout(req, resp, 20*time.Second)
	if err != nil {
		jcdlog.LogString(jcdlog.Error, "msg=syncSymbolInfo failed", "err="+err.Error())
		return err
	}

	data, err := fastjson.ParseBytes(resp.Body())
	if err != nil {
		jcdlog.LogString(jcdlog.Error, "msg=syncSymbolInfo failed", "err="+err.Error())
		return err
	}

	arrs := data.GetArray("symbols")
	symbols := make([]string, 0, len(arrs))
	for _, s := range arrs {
		if string(s.GetStringBytes("status")) != "TRADING" {
			continue
		}
		symbols = append(symbols, string(s.GetStringBytes("symbol")))

	}
	if len(symbols) == 0 {
		return errors.New("no trading symbols")
	}

	//检查交易规范是否变化
	b := e.checkExchangeInfo(symbols)
	cost := time.Since(start).Milliseconds()
	jcdlog.LogString(jcdlog.Info, "msg=syncSymbolInfo succeed	change="+strconv.FormatBool(b)+"	len="+strconv.Itoa(len(symbols))+"	cost(ms)="+util.Int64ToString(cost))
	if !b {
		//没有变化
		return nil
	}
	if e.symbolsInitFlag {
		// tg通知
		msg := "system will restart because of exchangeInfo changed" +
			"	serverId=" + g.ServerId
		jcdlog.LogString(jcdlog.Warning, msg)
		g.RestartServer(msg)
	} else {
		e.symbolsInitFlag = true
		e.symbols = make([]string, 0, len(symbols))
		e.symbols = append(e.symbols, symbols...)
	}
	return nil
}
func (e *BinanceSpotExchange) GetSymbols() []string {
	return e.symbols
}

func (e *BinanceSpotExchange) checkExchangeInfo(symbols []string) bool {
	sort.Strings(symbols)
	hashv := fmt.Sprintf("%x", md5.Sum([]byte(strings.Join(symbols, ","))))
	if hashv == e.exchangeInfoHash {
		return false
	}
	jcdlog.LogString(jcdlog.Warning, "checkExchangeInfo newHash!!! symbols="+strings.Join(symbols, ","))
	e.exchangeInfoHash = hashv
	return true
}

func (e *BinanceSpotExchange) wsHeartFunc(conn *websocket.Conn) {
	err := conn.WriteControl(websocket.PingMessage, []byte{}, time.Now().Add(10*time.Second))
	if err != nil {
		jcdlog.LogString(jcdlog.Warning, "msg=Send Ping error	error="+err.Error())
	}
}
func (e *BinanceSpotExchange) wsErrorHandler(err error) {
	jcdlog.LogString(jcdlog.Warning, "msg=ws error	error="+err.Error())
}
func (e *BinanceSpotExchange) loginAndSub(writeC chan any) {
	if e.ed25519ApiSecret == nil {
		jcdlog.LogString(jcdlog.Error, "msg=loginAndSub ed25519ApiSecret is nil, please set ed25519ApiSecretStr in config")
		return
	}

	params := map[string]string{
		"apiKey":    e.ed25519ApiKey,
		"timestamp": strconv.FormatInt(time.Now().UnixMilli(), 10),
	}

	// 计算签名
	params["signature"] = util.GetED25519Base64SignStr([]byte(util.GetAndEqJionString(params)), e.ed25519ApiSecret)

	loginMsg := map[string]any{
		"id":     "login",
		"method": "session.logon",
		"params": params,
	}

	writeC <- loginMsg
}

func (e *BinanceSpotExchange) SubFastWsStreams(localIPs, symbols []string, remoteIpPort string, dupCountPerIp int, callback func([]byte, time.Time), useDataDomain, isGoroutine bool) error {
	url := e.baseStreamUrl + "/stream?streams="
	streams := make([]string, 0, len(symbols))
	for _, symbol := range symbols {
		sl := strings.ToLower(symbol)
		streams = append(streams, fmt.Sprintf("%s@trade/%s@depth20@100ms", sl, sl))
	}
	checkSlowestIp := 120 // 高速行情时检查最慢IP间隔 s
	// 1. WebSocket服务器地址。
	// 2. 订阅的频道列表。
	// 4. 每个连接的频道数量（防止单个连接订阅的频道数量超过限制）
	// 5. 登录并订阅的函数
	// 6. 心跳函数
	// 7. 心跳时间
	// 8. 是否使用协程处理消息
	// 9. 本地IP列表
	// 10. 每个本地IP的连接数量
	// 11 数据处理回调函数
	if !useDataDomain {
		return jcdws.OpenHightWs(
			e.ctx,
			url,
			streams,
			200,
			dupCountPerIp,
			nil,
			e.wsHeartFunc,
			60*time.Second,
			isGoroutine,
			localIPs,
			remoteIpPort,
			checkSlowestIp,
			callback,
			e.wsErrorHandler)
	} else {
		err := jcdws.OpenHightWs(
			e.ctx,
			url,
			streams,
			200,
			dupCountPerIp,
			nil,
			e.wsHeartFunc,
			60*time.Second,
			isGoroutine,
			localIPs,
			remoteIpPort,
			checkSlowestIp,
			callback,
			e.wsErrorHandler)
		if err != nil {
			return err
		}

		//使用data-stream.binance.vision再订阅一遍
		url = "wss://data-stream.binance.vision/stream?streams="
		return jcdws.OpenHightWs(
			e.ctx,
			url,
			streams,
			200,
			dupCountPerIp,
			nil,
			e.wsHeartFunc,
			60*time.Second,
			isGoroutine,
			localIPs,
			remoteIpPort,
			checkSlowestIp,
			callback,
			e.wsErrorHandler)
	}
}
func (e *BinanceSpotExchange) SubHightSBEBestPriceStream(localIPs, symbols []string, remoteIpPort string, dupCountPerIp int, callback func(*spot_stream.BestBidAskStreamEvent, time.Time), isGoroutine bool) error {
	baseurl := "wss://stream-sbe.binance.com/stream?streams="
	streams := make([]string, 0, len(symbols))
	for _, symbol := range symbols {
		streams = append(streams, strings.ToLower(symbol)+"@bestBidAsk")
	}
	return sbews.OpenHightSBEBestPriceWs(e.ctx, baseurl, e.ed25519ApiKey, streams, 400, dupCountPerIp, nil, e.wsHeartFunc, 20*time.Second,
		isGoroutine, localIPs, remoteIpPort, 120, callback, e.wsErrorHandler)
}
func (e *BinanceSpotExchange) SubApi(remoteIpPort string, callcheck func([]byte, time.Time)) (sendC chan any, stopC chan any, err error) {
	// 1. WebSocket服务器地址。
	// 2. 订阅的频道列表。
	// 4. 每个连接的频道数量（防止单个连接订阅的频道数量超过限制）
	// 5. 登录并订阅的函数
	// 6. 心跳函数
	// 7. 心跳时间
	// 8. 是否使用协程处理消息
	// 9. 本地IP列表
	// 10. 每个本地IP的连接数量
	// 11 数据处理回调函数
	return jcdws.OpenWs(
		e.ctx,
		"wss://ws-api.binance.com:443/ws-api/v3?timeUnit=MICROSECOND",
		"",
		remoteIpPort,
		e.loginAndSub,
		e.wsHeartFunc,
		60*time.Second,
		callcheck,
		e.wsErrorHandler,
		true)
}
