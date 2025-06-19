package sbews

import (
	"bytes"
	"context"
	"log"
	"marketsub/jcdlog"
	"marketsub/spot_stream"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/xid"
	"golang.org/x/sys/unix"
)

/* ===================================================== 启用计分重连 ===================================================== */

type FastUpdateID struct {
	updateID int64
	cache    [16]int64 //16个缓存，防止漏数据
	l        *sync.Mutex
}

func NewUpdateID() *FastUpdateID {
	return &FastUpdateID{
		updateID: 0,
		cache:    [16]int64{0},
		l:        new(sync.Mutex),
	}
}

// 返回是否是之前没有的数据以及是否是新的数据
func (s *FastUpdateID) Set(v int64) (bool, bool) {
	s.l.Lock()
	defer s.l.Unlock()
	if s.updateID < v {
		s.updateID = v
		s.cache[v&15] = v
		return true, true
	}
	//s.updateID >= v
	l := s.updateID - v
	if l == 0 || l > 16 {
		return false, false //相差超过16的数据丢弃
	}
	i := v & 15 //v%16 认为updateId是连续递增的
	if s.cache[i] != v {
		s.cache[i] = v
		return true, false
	}

	return false, false
}

// 参数说明：
// wsID: WebSocket连接ID。
// urlString: WebSocket服务器地址。
// localIP: 本地IP地址,端口随机。
// remoteIpPort: 远程IP地址和端口号，格式：ip:port
// loginAndSub: 登录和订阅WebSocket消息的函数。
// wsHeartFunc: 心跳函数，用于发送心跳消息到WebSocket连接。
// heartTime: 心跳时间间隔。
// callback: 处理接收到的WebSocket消息的回调函数。
// isGoroutine: 是否使用goroutine异步处理接收到的消息。
// 返回值：
// writeC: 写入消息的通道。
// stopC: 停止连接的通道。
// err: 错误信息，如果连接成功则为nil。
func OpenWsWithIp(
	ctx context.Context,
	urlString string,
	apiKey string,
	localIP string,
	remoteIpPort string,
	loginAndSub func(writeC chan []byte),
	wsHeartFunc func(conn *websocket.Conn),
	heartTime time.Duration,
	callback func(localIP string, msg []byte, recvTime time.Time),
	errHandler func(err error),
	isGoroutine bool,
) (writeC chan []byte, stopC chan struct{}, err error) {

	var (
		conn       *websocket.Conn
		flag       bool
		pingTicker = time.NewTicker(heartTime)
	)

	writeC = make(chan []byte, 512)
	stopC = make(chan struct{})
	wsid := xid.New().String()
	logsuffix := "wsid=" + wsid + "	localip=" + localIP

	// 写入数据与资源控制
	go func() {
		defer func() {
			jcdlog.LogString(jcdlog.Info, "msg=close conn  stop ticker", logsuffix)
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
			conn, err = newWsClient(urlString, apiKey, localIP, remoteIpPort)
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
				recvt := time.Unix(0, monotonicTime().Microseconds()*1000)
				go callback(localIP, message, recvt)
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
				recvt := time.Unix(0, monotonicTime().Microseconds()*1000)
				callback(localIP, message, recvt)
			}
		}

	}()

	return
}

/* ===================================================== 启用计分重连 ===================================================== */

func OpenWsWithIpandID(
	ctx context.Context,
	urlString string,
	apiKey string,
	localIP string,
	remoteIpPort string,
	wsID string,
	loginAndSub func(writeC chan []byte),
	wsHeartFunc func(conn *websocket.Conn),
	heartTime time.Duration,
	callback func(localIP, wdID string, msg []byte, recvTime time.Time),
	errHandler func(err error),
	isGoroutine bool,
) (writeC chan []byte, stopC chan struct{}, err error) {

	var (
		conn       *websocket.Conn
		flag       bool
		pingTicker = time.NewTicker(heartTime)
	)

	writeC = make(chan []byte, 512)
	stopC = make(chan struct{})
	logsuffix := "wsid=" + wsID + "	localip=" + localIP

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
			conn, err = newWsClient(urlString, apiKey, localIP, remoteIpPort)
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
				// recvt := time.Now()
				recvt := time.Unix(0, monotonicTime().Microseconds()*1000)
				go callback(localIP, wsID, message, recvt)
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
				// recvt := time.Now()
				recvt := time.Unix(0, monotonicTime().Microseconds()*1000)

				callback(localIP, wsID, message, recvt)
			}
		}

	}()

	return
}

// OpenHightSBEBestPriceWs  高速WebSocket连接。和OpenFastWs类似，但不同的是OpenFastWs计分重连是以ip为单位的，而OpenHightWs计分重连是以ip+index为单位的。
// urlString: WebSocket服务器地址。
// streams: 频道列表。
// streamCountPerConn: 每个ws连接包含多少个stream。
// dupCountPerStream: 每个stream连接多少次
// loginAndSub: 登录并订阅的函数。
// wsHeartFunc: WebSocket心跳函数。
// heartTime: 心跳时间。
// isGoroutine: 是否在新的goroutine中执行。
// localIPs: 本地ip列表。可以只有一个，也可以有多个。
// connCountPerLocalIP: 每个本地ip的连接数。
// callback: 处理接收到的WebSocket消息的回调函数。
func OpenHightSBEBestPriceWs(
	ctx context.Context,
	urlString string,
	apiKey string,
	streams []string,
	streamCountPerConn int,
	dupCountPerIp int,
	loginAndSub func(writeC chan []byte),
	wsHeartFunc func(conn *websocket.Conn),
	heartTime time.Duration,
	isGoroutine bool,
	localIPs []string,
	remoteIpPort string,
	checkSlowestInterval int,
	callback func(data *spot_stream.BestBidAskStreamEvent, recvTime time.Time),
	errHandler func(err error),
) error {

	var (
		id2StopCMap             = make(map[string][]chan struct{}) // wsid到停止通道列表的映射。
		id2ScoresMap            = make(map[string]*atomic.Int64)   // wsid到分数的映射。
		symbolToFastUpdateIDMap = make(map[string]*FastUpdateID)   // 交易对到FastUpdateID的映射。
		scoresUnResetFlag       = &atomic.Bool{}                   //ip分数是否未处于重置状态
	)
	scoresUnResetFlag.Store(false) //默认处于重置状态

	// 初始化map的键
	for _, st := range streams {
		symbolToFastUpdateIDMap[strings.ToUpper(strings.Split(st, "@")[0])] = NewUpdateID()
	}

	// 封装 计分回调函数
	scoringCallback := func(localIP, wsID string, msg []byte, recvTime time.Time) {
		//jcdlog.LogString(jcdlog.Debug, "msg=scoringCallback", "wsID="+wsID, "msg="+string(msg))
		//fmt.Println("scoringCallback", wsID)
		// 解析更新ID
		// 判断是否是该频道的最新消息
		// 判断该频道是否是计分频道
		reader := bytes.NewReader(msg)
		var header spot_stream.SbeGoMessageHeader
		m := spot_stream.NewSbeGoMarshaller()
		header.Decode(m, reader)
		data := &spot_stream.BestBidAskStreamEvent{}
		err := data.Decode(m, reader, header.Version, header.BlockLength, false)
		if err != nil {
			//fmt.Println("decode error", err)
			return
		}
		symbol := string(data.Symbol)
		isScoringMsg := symbol == "BTCUSDT"
		//jcdlog.LogString(jcdlog.Debug, "msg=scoringCallback", "wsID="+wsID, "updateID="+strconv.Itoa(int(updateID)), "stream="+string(stream))
		ok, newer := symbolToFastUpdateIDMap[symbol].Set(data.BookUpdateId)
		if ok {
			if newer && isScoringMsg {
				if scoresUnResetFlag.Load() {
					//jcdlog.LogString(jcdlog.Debug, "msg=scoringCallback", "wsID="+wsID, "add store")
					id2ScoresMap[wsID].Add(1)
				}
			}
			//只执行最新updateid的数据
			//jcdlog.LogString(jcdlog.Debug, "msg=scoringCallback", "wsID="+wsID, "callback")
			callback(data, recvTime)
		}
	}

	// 打开WebSocket连接,并将wsID和停止通道添加到map中
	streamss := Arr2Arr(streams, streamCountPerConn)
	for _, localIP := range localIPs {
		for i := 0; i < dupCountPerIp; i++ {
			wsid := localIP + "-" + strconv.FormatInt(int64(i), 10) + "-" + xid.New().String() //ip必须放前面，后面重连时要用
			id2ScoresMap[wsid] = &atomic.Int64{}
			for _, urlstreams := range streamss {
				url := urlString + strings.Join(urlstreams, "/")
				_, stopC, err := OpenWsWithIpandID(
					ctx,
					url,
					apiKey,
					localIP,
					remoteIpPort,
					wsid,
					loginAndSub,
					wsHeartFunc,
					heartTime,
					scoringCallback,
					errHandler,
					isGoroutine,
				)
				if err != nil {
					jcdlog.LogString(jcdlog.Error, "msg=OpenWsWithIpandID err:"+err.Error())
					return err
				}
				id2StopCMap[wsid] = append(id2StopCMap[wsid], stopC)
			}
		}
	}

	// 启动检测，找出最慢的ip，断开对应的所有ws连接，重新打开
	if dupCountPerIp > 1 && len(id2ScoresMap) > 0 && checkSlowestInterval > 0 {
		jcdlog.LogString(jcdlog.Debug, "msg=start the check slowest")
		go func() {
			ticker := time.NewTicker(time.Second * time.Duration(checkSlowestInterval))
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					// 找出最慢的ip
					//jcdlog.LogString(jcdlog.Debug, "msg=find the slowest id")
					slowestId := ""
					slowestScores := int64(math.MaxInt64)
					for id, score := range id2ScoresMap {
						scoresInt64 := score.Load()
						if scoresInt64 == 0 {
							continue
						}
						//jcdlog.LogString(jcdlog.Debug, "msg=cur score="+strconv.FormatInt(scoresInt64, 10), "id="+id)
						if slowestScores > scoresInt64 {
							slowestScores = scoresInt64
							slowestId = id
						}
					}

					//jcdlog.LogString(jcdlog.Debug, "msg=the slowest id is "+slowestId)
					//重启最慢的ws
					if slowestId == "" {
						continue
					}

					// 关闭找出最慢的ip对应的ws连接，并重新打开
					sc, ok := id2StopCMap[slowestId]
					if !ok {
						continue
					}
					//jcdlog.LogString(jcdlog.Debug, "msg=stop the slowest id", "slowestId="+slowestId)
					for _, c := range sc {
						c <- struct{}{}
					}
					time.Sleep(time.Second)
					id2StopCMap[slowestId] = make([]chan struct{}, 0)
					ip := strings.Split(slowestId, "-")[0]
					//jcdlog.LogString(jcdlog.Debug, "msg=restart the slowest id", "slowestId="+slowestId, "ip="+ip)
					//重新打开
					for _, urlstreams := range streamss {
						url := urlString + strings.Join(urlstreams, "/")
						_, stopC, err := OpenWsWithIpandID(
							ctx,
							url,
							apiKey,
							ip,
							remoteIpPort,
							slowestId,
							loginAndSub,
							wsHeartFunc,
							heartTime,
							scoringCallback,
							errHandler,
							isGoroutine,
						)
						if err != nil {
							//jcdlog.LogString(jcdlog.Error, "msg=OpenWsWithIpandID err:"+err.Error())
							continue
						}
						id2StopCMap[slowestId] = append(id2StopCMap[slowestId], stopC)
					}

					// id分数重置为0
					scoresUnResetFlag.Store(false)
					for id := range id2ScoresMap {
						id2ScoresMap[id].Store(0)
					}
					scoresUnResetFlag.Store(true)

				}
			}
		}()
	}

	//ws全部启动完之后,localIpToScoresMap全部初始化为0
	scoresUnResetFlag.Store(true)

	return nil
}
func monotonicTime() time.Duration {
	ts := unix.Timespec{}
	unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts)
	return time.Duration(ts.Sec)*time.Second + time.Duration(ts.Nsec)
}
