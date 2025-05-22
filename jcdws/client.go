package jcdws

import (
	"context"
	"crypto/tls"
	"log"
	"marketsub/jcdlog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
	jsoniter "github.com/json-iterator/go"
	"github.com/rs/xid"
)

func newWsClient(urlString, localIP, remoteIpPort string) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		Proxy:           http.ProxyFromEnvironment,
		ReadBufferSize:  16777216,
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}

	// 指定本地ip地址
	if localIP != "" {
		dialer.NetDial = func(network, addr string) (net.Conn, error) {
			lAddr, err := net.ResolveTCPAddr(network, localIP+":0")
			if err != nil {
				return nil, err
			}
			dialer := net.Dialer{
				LocalAddr: lAddr,
			}
			return dialer.Dial(network, addr)
		}
	}

	// 指定解析服务器ip
	if remoteIpPort != "" {
		u, err := url.Parse(urlString)
		if err != nil {
			return nil, err
		}
		u.Host = remoteIpPort
		urlString = u.String()
	}

	conn, _, err := dialer.Dial(urlString, nil)
	if err != nil {
		return conn, err
	}
	return conn, nil
}

func OpenWs(
	ctx context.Context,
	urlString string,
	loginAndSub func(writeC chan any),
	wsHeartFunc func(conn *websocket.Conn),
	heartTime time.Duration,
	callback func(msg []byte, recvTime time.Time),
	errHandler func(err error),
	isGoroutine bool,
) (writeC chan any, stopC chan any, err error) {

	var (
		conn       *websocket.Conn = nil
		flag       bool            = false
		pingTicker *time.Ticker    = time.NewTicker(heartTime)
	)

	writeC = make(chan any, 512)
	stopC = make(chan any)
	wsid := xid.New().String()
	logsuffix := "wsid=" + wsid
	// 写入数据与资源控制
	go func() {
		defer func() {
			//jcdlog.LogString(jcdlog.Info, "msg=close conn  stop ticker", logsuffix)
			log.Println("msg=close conn  stop ticker " + logsuffix)
			if conn != nil {
				conn.Close()
			}
			if pingTicker != nil {
				pingTicker.Stop()
			}
		}()

		for {
			select {
			case <-ctx.Done():
				flag = true
				if conn != nil {
					conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				}
				return
			case msg := <-writeC:
				if conn != nil {

					msgMap := msg.(map[string]string)
					nowID := strconv.FormatInt(time.Now().UnixMicro(), 10) + "-" + msgMap["id"]
					msgMap["id"] = nowID

					msgByte, _ := jsoniter.Marshal(msgMap)
					err := conn.WriteMessage(websocket.TextMessage, msgByte)
					if err != nil {
						if flag {
							return
						} else if msg != nil {
							jcdlog.LogString(jcdlog.Warning, "msg=Send WS error	error="+err.Error()+"	message="+string(msgByte), logsuffix)
							go errHandler(err)
						} else {
							jcdlog.LogString(jcdlog.Warning, "msg=Send WS error	error="+err.Error()+"	message=nil", logsuffix)
							go errHandler(err)
						}
						//time.Sleep(200 * time.Millisecond)
						//writeC <- msg
					}
				}
			case <-pingTicker.C:
				if conn != nil {
					wsHeartFunc(conn)
				}
			case <-stopC:
				jcdlog.LogString(jcdlog.Info, "msg=Active Close WS", logsuffix)
				flag = true
				if conn != nil {
					conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				}
				return
			}
		}
	}()

	connect := func() (err error) {
		for i := 0; i < 3; i++ {
			conn, err = newWsClient(urlString, "", "")
			if err == nil {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if err != nil {
			return
		}

		if loginAndSub != nil {
			loginAndSub(writeC)
		}

		return
	}

	err = connect()
	if err != nil {
		jcdlog.LogString(jcdlog.Warning, "msg=Ws Connected Fail err="+err.Error(), logsuffix)
		return
	} else {
		jcdlog.LogString(jcdlog.Info, "msg=Ws Connected Succeed", logsuffix)
	}

	// 读取消息。不做任何的资源控制
	go func() {

		if isGoroutine {
			for {
				_, message, err := conn.ReadMessage()
				if err != nil {
					if flag {
						return
					} else {
						jcdlog.LogString(jcdlog.Warning, "msg=Read WS error	error="+err.Error(), logsuffix)
						go errHandler(err)
						for {
							err = connect()
							if err != nil {
								jcdlog.LogString(jcdlog.Warning, "msg=Ws Connected Fail err="+err.Error(), logsuffix)
								time.Sleep(1 * time.Second)
								continue
							}
							jcdlog.LogString(jcdlog.Info, "msg=Ws Reconnected Succeed", logsuffix)
							break
						}
						continue
					}
				}
				recvt := time.Now()
				go callback(message, recvt)
			}
		} else {
			for {
				_, message, err := conn.ReadMessage()
				if err != nil {
					if flag {
						return
					} else {
						jcdlog.LogString(jcdlog.Warning, "msg=Read WS error	error="+err.Error(), logsuffix)
						go errHandler(err)
						for {
							err = connect()
							if err != nil {
								jcdlog.LogString(jcdlog.Warning, "msg=Ws Reconnected Fail", logsuffix)
								time.Sleep(1 * time.Second)
								continue
							}
							jcdlog.LogString(jcdlog.Info, "msg=Ws Reconnected Succeed", logsuffix)
							break
						}
						continue
					}
				}
				recvt := time.Now()
				callback(message, recvt)
			}
		}

	}()

	return
}
