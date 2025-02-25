package g

import (
	"log"
	"os"

	"github.com/kardianos/service"
)

const UpdateBtUseGoroutine bool = true //当接收到新的bookticker数据时，是否使用goroutine 更新book。经测试，使用goroutine 更新book时，性能更高

const Version string = "MarketSubService v1.0.0"

var MarketSub service.Service
var ServerId string //服务id
var ServerIp string //服务ip
func StopServer(reason string) {
	log.Println(reason)
	pid := os.Getpid()
	p, err := os.FindProcess(pid)
	if err != nil {
		log.Fatalln("FindProcess err:", err)
	}
	if err := p.Signal(os.Interrupt); err != nil {
		log.Fatalln("Signal err:", err)
	}
	//将服务标记为已停止
	err = MarketSub.Stop()
	if err != nil {
		log.Println("Stop err:", err)
	}
}
func RestartServer(reason string) {
	log.Println(reason)
	err := MarketSub.Restart()
	if err != nil {
		log.Println("Restart err:", err)
	}
}
