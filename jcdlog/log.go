package jcdlog

import (
	"archive/zip"
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type MyLogLevel string // 日志级别

const (
	Debug    MyLogLevel = "DEBUG"
	Info     MyLogLevel = "INFO"
	Warning  MyLogLevel = "WARNING"
	Error    MyLogLevel = "ERROR"
	Critical MyLogLevel = "CRITICAL"
)

var (
	debugLogC       = make(chan string, 10000)
	infoLogC        = make(chan string, 10000)
	warningLogC     = make(chan string, 10000)
	errorLogC       = make(chan string, 10000)
	criticalLogC    = make(chan string, 10000)
	isInit          = false
	setLogLevel     = Debug
	ProjectRootPath = ""
)

func buildString(logL MyLogLevel, msg ...string) string {
	builder := strings.Builder{}
	builder.WriteString("\n")
	// builder.WriteString(time.Now().UTC().Format("2006-01-02T15:04:05.000000Z"))
	// builder.WriteString("\t")
	// builder.WriteString(string(logL))
	// builder.WriteString("\t")

	// _, file, line, _ := runtime.Caller(2)
	// relativePath, err := filepath.Rel(ProjectRootPath, file)
	// if err != nil {
	// 	log.Fatal(err)
	// }
	//builder.WriteString(relativePath + ":" + strconv.Itoa(line))
	for _, s := range msg {
		builder.WriteString(s)
		builder.WriteString("\t")
	}
	return builder.String()
}
func LogString(logL MyLogLevel, msg ...string) {
	if !isInit {
		return
	}

	switch logL {
	case Debug:
		switch setLogLevel {
		case Debug:
			s := buildString(logL, msg...)
			debugLogC <- s
		}
	case Info:
		switch setLogLevel {
		case Debug:
			s := buildString(logL, msg...)
			debugLogC <- s
			infoLogC <- s
		case Info:
			s := buildString(logL, msg...)
			infoLogC <- s
		}
	case Warning:
		switch setLogLevel {
		case Debug:
			s := buildString(logL, msg...)
			debugLogC <- s
			infoLogC <- s
			warningLogC <- s
		case Info:
			s := buildString(logL, msg...)
			infoLogC <- s
			warningLogC <- s
		case Warning:
			s := buildString(logL, msg...)
			warningLogC <- s
		}
	case Error:
		switch setLogLevel {
		case Debug:
			s := buildString(logL, msg...)
			debugLogC <- s
			infoLogC <- s
			warningLogC <- s
			errorLogC <- s
		case Info:
			s := buildString(logL, msg...)
			infoLogC <- s
			warningLogC <- s
			errorLogC <- s
		case Warning:
			s := buildString(logL, msg...)
			warningLogC <- s
			errorLogC <- s
		case Error:
			s := buildString(logL, msg...)
			errorLogC <- s
		}
	case Critical:
		switch setLogLevel {
		case Debug:
			s := buildString(logL, msg...)
			debugLogC <- s
			infoLogC <- s
			warningLogC <- s
			errorLogC <- s
			criticalLogC <- s
		case Info:
			s := buildString(logL, msg...)
			infoLogC <- s
			warningLogC <- s
			errorLogC <- s
			criticalLogC <- s
		case Error:
			s := buildString(logL, msg...)
			warningLogC <- s
			errorLogC <- s
			criticalLogC <- s
		case Warning:
			s := buildString(logL, msg...)
			errorLogC <- s
			criticalLogC <- s
		case Critical:
			s := buildString(logL, msg...)
			criticalLogC <- s
		}
	}
}
func appPath() string {
	prog := os.Args[0]
	p, err := filepath.Abs(prog)
	if err != nil {
		return "."
	}
	return filepath.Dir(p)
}

/* ==================================== 日志记录器初始化 ==================================== */
func LogInit(ctx context.Context, curLevel MyLogLevel) {
	setLogLevel = curLevel
	isInit = true
	dirPath := appPath() + "/logs"
	_, err := os.Stat(dirPath)
	if os.IsNotExist(err) {
		err = os.MkdirAll(dirPath, 0755)
		if err != nil {
			log.Panic(err)
		}
	} else if err != nil {
		log.Panic(err)
	}

	debugPath := dirPath + "/debug.log"
	infoPath := dirPath + "/info.log"
	warningPath := dirPath + "/warning.log"
	errorPath := dirPath + "/error.log"
	criticalPath := dirPath + "/critical.log"

	debugF, _ := os.OpenFile(debugPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	infoF, _ := os.OpenFile(infoPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	warningF, _ := os.OpenFile(warningPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	errorF, _ := os.OpenFile(errorPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	criticalF, _ := os.OpenFile(criticalPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)

	debugLwriter := bufio.NewWriterSize(debugF, 16384)
	infoLwriter := bufio.NewWriterSize(infoF, 16384)
	warningLwriter := bufio.NewWriterSize(warningF, 16384)
	errorLwriter := bufio.NewWriterSize(errorF, 16384)
	criticalLwriter := bufio.NewWriterSize(criticalF, 16384)
	go func() {
		limitSize := int64(1024 * 1024 * 1024)
		ticker := time.NewTicker(time.Second)
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				log.Println("jcdlog: log ctx.done")
				// 日志资源释放
				debugLwriter.Flush()
				infoLwriter.Flush()
				errorLwriter.Flush()
				warningLwriter.Flush()
				criticalLwriter.Flush()
				debugF.Close()
				infoF.Close()
				errorF.Close()
				warningF.Close()
				criticalF.Close()
				return
			case msg := <-debugLogC:
				debugLwriter.WriteString(msg)
				if debugLwriter.Available() < 1024 {
					debugLwriter.Flush()
				}
			case msg := <-infoLogC:
				infoLwriter.WriteString(msg)
				if infoLwriter.Available() < 1024 {
					infoLwriter.Flush()
				}
			case msg := <-warningLogC:
				warningLwriter.WriteString(msg)
				if warningLwriter.Available() < 1024 {
					warningLwriter.Flush()
				}
			case msg := <-errorLogC:
				errorLwriter.WriteString(msg)
				if errorLwriter.Available() < 1024 {
					errorLwriter.Flush()
				}
			case msg := <-criticalLogC:
				criticalLwriter.WriteString(msg)
				criticalLwriter.Flush()

			case <-ticker.C:
				debugLwriter.Flush()
				infoLwriter.Flush()
				errorLwriter.Flush()
				warningLwriter.Flush()
				criticalLwriter.Flush()

				fileMsg, err := debugF.Stat()
				if err != nil {
					log.Fatal(err)
				}
				if fileMsg.Size() > limitSize {
					debugF.Close()
					newName := reName(debugPath)
					go compressFile(newName)

					debugF, _ = os.OpenFile(debugPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
					debugLwriter = bufio.NewWriterSize(debugF, 16384)
				}

				fileMsg, err = infoF.Stat()
				if err != nil {
					log.Fatal(err)
				}
				if fileMsg.Size() > limitSize {
					infoF.Close()
					newName := reName(infoPath)
					go compressFile(newName)

					infoF, _ = os.OpenFile(infoPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
					infoLwriter = bufio.NewWriterSize(infoF, 16384)
				}

				fileMsg, err = warningF.Stat()
				if err != nil {
					log.Fatal(err)
				}
				if fileMsg.Size() > limitSize {
					warningF.Close()
					newName := reName(warningPath)
					go compressFile(newName)

					warningF, _ = os.OpenFile(warningPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
					warningLwriter = bufio.NewWriterSize(warningF, 16384)
				}

				fileMsg, err = errorF.Stat()
				if err != nil {
					log.Fatal(err)
				}
				if fileMsg.Size() > limitSize {
					errorF.Close()
					newName := reName(errorPath)
					go compressFile(newName)
					errorF, _ = os.OpenFile(errorPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
					errorLwriter = bufio.NewWriterSize(errorF, 16384)
				}

				fileMsg, err = criticalF.Stat()
				if err != nil {
					log.Fatal(err)
				}
				if fileMsg.Size() > limitSize {
					criticalF.Close()
					newName := reName(criticalPath)
					go compressFile(newName)

					criticalF, _ = os.OpenFile(criticalPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
					criticalLwriter = bufio.NewWriterSize(criticalF, 16384)
				}
			}
		}
	}()
}
func WaitRelease() {
	time.Sleep(time.Second)
	dirPath := appPath() + "/logs"
	debugPath := dirPath + "/debug.log"
	infoPath := dirPath + "/info.log"
	warningPath := dirPath + "/warning.log"
	errorPath := dirPath + "/error.log"
	criticalPath := dirPath + "/critical.log"
	var wg sync.WaitGroup
	wg.Add(5)
	go func() {
		compressFile(reName(debugPath))
		wg.Done()
	}()
	go func() {
		compressFile(reName(infoPath))
		wg.Done()
	}()
	go func() {
		compressFile(reName(errorPath))
		wg.Done()
	}()
	go func() {
		compressFile(reName(warningPath))
		wg.Done()
	}()
	go func() {
		compressFile(reName(criticalPath))
		wg.Done()
	}()
	wg.Wait()

	log.Println("jcdlog: log close")
}
func reName(oldName string) (newName string) {
	t := time.Now().Format("2006-01-02T15-04-05")
	newName = oldName[:len(oldName)-4] + t + ".log"
	os.Rename(oldName, newName)
	return
}

func compressFile(sourceFile string) error {
	// 创建一个新的ZIP文件
	zipFile := sourceFile + ".zip"
	zipF, err := os.Create(zipFile)
	if err != nil {
		fmt.Println("压缩文件异常;error=" + err.Error())
		return err
	}
	defer zipF.Close()

	// 创建一个新的ZIP写入器
	zipWriter := zip.NewWriter(zipF)
	defer zipWriter.Close()

	// 打开要压缩的文件
	srcF, err := os.Open(sourceFile)
	if err != nil {
		fmt.Println("压缩文件异常;error=" + err.Error())
		return err
	}

	// 获取文件的基本名称
	baseName := filepath.Base(sourceFile)

	// 创建ZIP文件中的一个新条目
	w, err := zipWriter.Create(baseName)
	if err != nil {
		fmt.Println("压缩文件异常;error=" + err.Error())
		return err
	}

	// 将文件内容写入ZIP条目
	_, err = io.Copy(w, srcF)
	if err != nil {
		fmt.Println("压缩文件异常;error=" + err.Error())
		return err
	}

	// 确保ZIP写入器关闭并刷新所有数据
	err = zipWriter.Close()
	if err != nil {
		fmt.Println("压缩文件异常;error=" + err.Error())
		return err
	}

	srcF.Close()
	err = os.Remove(sourceFile)
	if err != nil {
		fmt.Println("压缩后删除文件异常;error=" + err.Error())
		return err
	}
	return nil
}
