package sbews

import (
	"marketsub/jcdlog"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/xid"
)

// 一维数组转二维数组 size为二维数组中一维数组的长度
func Arr2Arr[T any](arr []T, size int) [][]T {

	if len(arr) < size {
		return [][]T{arr}
	}
	length := len(arr) / size
	slices := make([][]T, length+1)
	i := 0
	for {
		if len(arr)-size < 1 {
			slices[i] = arr
			break
		}
		slices[i] = arr[:size]
		i++
		arr = arr[size:]
	}
	return slices
}

func newWsClient(urlString, apiKey, localIP, remoteIpPort string) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		Proxy:            http.ProxyFromEnvironment,
		ReadBufferSize:   16777216,
		HandshakeTimeout: 45 * time.Second,
		TLSClientConfig:  &tls.Config{InsecureSkipVerify: true},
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

	//添加微秒时间，只有现货才可以
	u, err := url.Parse(urlString)
	if err != nil {
		return nil, err
	}
	values := u.Query()
	if values.Has("timeUnit") {
		values.Set("timeUnit", "microsecond")
	} else {
		values.Add("timeUnit", "microsecond")
	}
	u.RawQuery = values.Encode()
	// 指定解析服务器ip
	if remoteIpPort != "" {
		u.Host = remoteIpPort
	}
	urlString = u.String()
	reqHeader := http.Header{}
	reqHeader.Set("X-MBX-APIKEY", apiKey)
	fmt.Println(urlString, apiKey, "localIP:", localIP)
	conn, resp, err := dialer.Dial(urlString, reqHeader)
	if err != nil {
		buf, _ := io.ReadAll(resp.Body)
		fmt.Println("err:", err, "resp:", resp.StatusCode, string(buf))
		resp.Body.Close()
		return conn, err
	}
	return conn, nil
}

func OpenWs(
	ctx context.Context,
	apiKey string,
	urlString string,
	loginAndSub func(writeC chan []byte),
	wsHeartFunc func(conn *websocket.Conn),
	heartTime time.Duration,
	callback func(msg []byte, recvTime time.Time),
	errHandler func(err error),
	isGoroutine bool,
) (writeC chan []byte, stopC chan any, err error) {

	var (
		conn       *websocket.Conn = nil
		flag       bool            = false
		pingTicker *time.Ticker    = time.NewTicker(heartTime)
	)

	writeC = make(chan []byte, 512)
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
			case msgByte := <-writeC:
				if conn != nil {
					err := conn.WriteMessage(websocket.TextMessage, msgByte)
					if err != nil {
						if flag {
							return
						} else if len(msgByte) != 0 {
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
			conn, err = newWsClient(urlString, apiKey, "", "")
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
		jcdlog.LogString(jcdlog.Warning, "msg=Ws Connected Fail err="+err.Error(), urlString, logsuffix)
		return
	} else {
		jcdlog.LogString(jcdlog.Info, "msg=Ws Connected Succeed", urlString, logsuffix)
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
