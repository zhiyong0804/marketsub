package jcdws

import (
	"bytes"
	"context"
	"log"
	"marketsub/jcdlog"
	"marketsub/util"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	jsoniter "github.com/json-iterator/go"
	"github.com/rs/xid"
	"github.com/valyala/fastjson"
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

/* ===================================================== 启用计分重连 ===================================================== */

func OpenWsWithIpandID(
	ctx context.Context,
	urlString string,
	localIP string,
	remoteIpPort string,
	wsID string,
	loginAndSub func(writeC chan any),
	wsHeartFunc func(conn *websocket.Conn),
	heartTime time.Duration,
	callback func(localIP, wdID string, msg []byte, recvTime time.Time),
	errHandler func(err error),
	isGoroutine bool,
) (writeC chan any, stopC chan struct{}, err error) {

	var (
		conn       *websocket.Conn
		flag       bool
		pingTicker = time.NewTicker(heartTime)
	)
	urlString = urlString + "&timeUnit=microsecond" //微秒时间
	writeC = make(chan any, 512)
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
			case msg := <-writeC:
				if conn != nil {
					msgByte, _ := jsoniter.Marshal(msg)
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
			conn, err = newWsClient(urlString, localIP, remoteIpPort)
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
				recvt := time.Now()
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
				recvt := time.Now()
				callback(localIP, wsID, message, recvt)
			}
		}

	}()

	return
}

// OpenHightWs  高速WebSocket连接。和OpenFastWs类似，但不同的是OpenFastWs计分重连是以ip为单位的，而OpenHightWs计分重连是以ip+index为单位的。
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
func OpenHightWs(
	ctx context.Context,
	urlString string,
	streams []string,
	streamCountPerConn int,
	dupCountPerIp int,
	loginAndSub func(writeC chan any),
	wsHeartFunc func(conn *websocket.Conn),
	heartTime time.Duration,
	isGoroutine bool,
	localIPs []string,
	remoteIpPort string,
	checkSlowestInterval int,
	callback func(data []byte, recvTime time.Time),
	errHandler func(err error),
) error {

	var (
		id2StopCMap          = make(map[string][]chan struct{}) // wsid到停止通道列表的映射。
		id2ScoresMap         = make(map[string]*atomic.Int64)   // wsid到分数的映射。
		btFastUpdateIDMap    = make(map[string]*FastUpdateID)   // 最优挂单频道到FastUpdateID的映射。
		tradeFastUpdateIDMap = make(map[string]*FastUpdateID)   // 逐笔交易频道到FastUpdateID的映射。
		depthFastUpdateIDMap = make(map[string]*FastUpdateID)   // 深度频道到FastUpdateID的映射。
		scoresUnResetFlag    = &atomic.Bool{}                   //ip分数是否未处于重置状态
	)
	scoresUnResetFlag.Store(false) //默认处于重置状态

	// 初始化map的键
	for _, s := range streams {
		arr := strings.Split(s, "/")
		if len(arr) != 2 {
			panic("streams format err")
		}
		// btFastUpdateIDMap[arr[0]] = NewUpdateID()
		tradeFastUpdateIDMap[arr[0]] = NewUpdateID()
		depthFastUpdateIDMap[arr[1]] = NewUpdateID()
	}

	// 封装 计分回调函数
	scoringCallback := func(localIP, wsID string, msg []byte, recvTime time.Time) {
		//jcdlog.LogString(jcdlog.Debug, "msg=scoringCallback", "wsID="+wsID, "msg="+string(msg))
		// 解析更新ID
		// 判断是否是该频道的最新消息
		// 判断该频道是否是计分频道
		data, err := fastjson.ParseBytes(msg)
		if err != nil {
			jcdlog.LogString(jcdlog.Debug, "msg=scoringCallback ParseBytes err", "wsID="+wsID, "msg="+string(msg))
			return
		}

		streamName := data.GetStringBytes("stream")

		if bytes.HasSuffix(streamName, []byte("@bookTicker")) {
			//最优挂单
			updateID := data.GetInt64("data", "u")
			symbol := string(data.GetStringBytes("data", "s"))
			ok, newer := btFastUpdateIDMap[string(streamName)].Set(updateID)
			if ok {
				if newer && symbol == "BTCUSDT" {
					//计分频道
					if scoresUnResetFlag.Load() {
						//jcdlog.LogString(jcdlog.Debug, "msg=scoringCallback", "wsID="+wsID, "add store")
						id2ScoresMap[wsID].Add(1)
					}
				}
				//只执行最新updateid的数据
				callback(msg, recvTime)
			}
		} else if bytes.HasSuffix(data.GetStringBytes("stream"), []byte("@trade")) {
			//逐笔交易
			updateID := data.GetInt64("data", "t") // 交易ID
			ok, _ := tradeFastUpdateIDMap[string(streamName)].Set(updateID)
			if ok {
				//只执行最新updateid的数据
				callback(msg, recvTime)
			}
		} else {
			//深度行情
			updateID := data.GetInt64("data", "lastUpdateId") // 交易ID
			ok, _ := depthFastUpdateIDMap[string(streamName)].Set(updateID)
			if ok {
				//只执行最新updateid的数据
				callback(msg, recvTime)
			}
		}
	}

	// 打开WebSocket连接,并将wsID和停止通道添加到map中
	streamss := util.Arr2Arr(streams, streamCountPerConn)
	for _, localIP := range localIPs {
		for i := 0; i < dupCountPerIp; i++ {
			wsid := localIP + "-" + strconv.FormatInt(int64(i), 10) + "-" + xid.New().String() //ip必须放前面，后面重连时要用
			id2ScoresMap[wsid] = &atomic.Int64{}
			for _, urlstreams := range streamss {
				url := urlString + strings.Join(urlstreams, "/")
				_, stopC, err := OpenWsWithIpandID(
					ctx,
					url,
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
	if len(id2ScoresMap) > 0 && checkSlowestInterval > 0 {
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
					//jcdlog.LogString(jcdlog.Debug, "msg=start the slowest id", "slowestId="+slowestId, "ip="+ip)
					//重新打开
					for _, urlstreams := range streamss {
						url := urlString + strings.Join(urlstreams, "/")
						_, stopC, err := OpenWsWithIpandID(
							ctx,
							url,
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
