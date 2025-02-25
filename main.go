package main

import (
	"context"
	"fmt"
	"log"
	"marketsub/g"
	"marketsub/jcdhttp"
	"marketsub/jcdlog"
	"marketsub/run"
	"marketsub/util"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/kardianos/service"
)

//行情订阅服务

type program struct {
	slgCtx       context.Context
	slgCtxCancle context.CancelFunc
	logCtx       context.Context
	logCancle    context.CancelFunc
}

func (p *program) Start(s service.Service) error {
	// Start should not block. Do the actual work async.
	log.Println("msg=server Start")
	p.run()
	return nil
}
func (p *program) run() {
	p.slgCtx, p.slgCtxCancle = context.WithCancel(context.Background())
	p.logCtx, p.logCancle = context.WithCancel(context.Background())
	//初始化
	jcdhttp.HTTPInit(false, "")
	jcdlog.LogInit(p.logCtx, jcdlog.MyLogLevel("DEBUG"))

	//启动策略
	go run.Start(p.slgCtx)
}

func (p *program) Stop(s service.Service) error {
	log.Println("msg=server Stop")
	//Strategy exit
	p.slgCtxCancle() //行情和其他策略任务停止
	log.Println("msg=p.slgCtxCancle")
	log.Println("msg=wait 2s...")
	time.Sleep(time.Second * 2)
	log.Println("msg=p.logCancle")
	p.logCancle()
	jcdlog.WaitRelease()
	log.Println("service exit")
	return nil
}

func printVersion() {
	fmt.Println(g.Version)
}

// printUsage 显示帮助
func printUsage() {
	fmt.Println(g.Version)
	fmt.Println("usage:")
	fmt.Println("    marketsub command")
	fmt.Println("")
	fmt.Println("command:")
	fmt.Println("     -v, version   print the version ")
	fmt.Println("     -h, help      show help ")
	fmt.Println("     install       install and start the service ")
	fmt.Println("     uninstall     stop and uninstall the service ")
	fmt.Println("     start         start the service ")
	fmt.Println("     restart       restart the service ")
	fmt.Println("     stop          stop the service ")
}

func main() {
	func() {
		_, file, _, _ := runtime.Caller(1)
		jcdlog.ProjectRootPath = filepath.ToSlash(filepath.Dir(file))
	}()
	//note:在服务模式下运行程序，不能使用相对路径进行文件的读写，一定要使用绝对路径
	//一定要将目录切换到当前程序目录
	os.Chdir(util.AppPath())

	svcConfig := &service.Config{
		Name:        "MarketSubService",
		DisplayName: "MarketSubService",
		Description: "MarketSubService",
	}

	prg := &program{}
	s, err := service.New(prg, svcConfig)
	if err != nil {
		log.Fatal(err)
		return
	}
	g.MarketSub = s

	strCmdArg := ""
	if len(os.Args) > 1 {
		strCmdArg = os.Args[1]
	}

	switch strCmdArg {
	case "start":
		err = s.Start()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
		log.Printf("%s service success\n", strCmdArg)

	case "stop":
		err = s.Stop()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
		log.Printf("%s service success\n", strCmdArg)
	case "restart":
		err = s.Restart()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
		log.Printf("%s service success\n", strCmdArg)
	case "install":
		err = s.Install()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
		log.Printf("%s service success\n", strCmdArg)
		//安装后启动
		err = s.Start()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
		log.Printf("start service success\n")
	case "uninstall":
		//获取当前状态
		status, err := s.Status()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
		//如果程序正在运行，先关闭
		if status == service.StatusRunning {
			err = s.Stop()
			if err != nil {
				log.Fatal(err.Error())
				return
			}
			log.Printf("stop service success\n")
		}
		//删除
		err = s.Uninstall()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
		log.Printf("%s service success\n", strCmdArg)
	case "-h":
		printUsage()
	case "help":
		printUsage()
	case "-v":
		printVersion()
	case "version":
		printVersion()
	case "":
		err = s.Run()
		if err != nil {
			log.Fatal(err.Error())
			return
		}
	default:
		printUsage()
	}
}
