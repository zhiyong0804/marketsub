package jcdhttp

import (
	"marketsub/jcdlog"
	"net"
	"os"
	"strings"
	"time"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpproxy"
)

var _fasthttpclient *fasthttp.Client

type HTTPClient struct {
	Req    *fasthttp.Request
	Resp   *fasthttp.Response
	Client *fasthttp.Client
}

// 获取一个快速的http客户端，在不使用时，记得手动调用Drop函数
func NewHttpClient() *HTTPClient {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	return &HTTPClient{
		Req:    req,
		Resp:   resp,
		Client: _fasthttpclient,
	}
}

func NewHttpClientWithIP(localIP string) *HTTPClient {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()

	fsclient := &fasthttp.Client{
		ReadTimeout:  time.Second * 5,
		WriteTimeout: time.Second * 5,
	}

	if localIP != "" {
		fsclient.DialTimeout = func(addr string, timeout time.Duration) (net.Conn, error) {
			network := "tcp"
			lAddr, err := net.ResolveTCPAddr(network, localIP+":0")
			if err != nil {
				return nil, err
			}
			dialer := net.Dialer{
				LocalAddr: lAddr,
				Timeout:   timeout,
			}
			return dialer.Dial(network, addr)
		}
	}

	return &HTTPClient{
		Req:    req,
		Resp:   resp,
		Client: fsclient,
	}

}

func (h *HTTPClient) Drop() {
	fasthttp.ReleaseRequest(h.Req)
	fasthttp.ReleaseResponse(h.Resp)
}

func HTTPInit(IsProxy bool, ProxyUrl string) {

	_fasthttpclient = &fasthttp.Client{
		ReadTimeout:  time.Second * 5,
		WriteTimeout: time.Second * 5,
	}

	if IsProxy {

		address := ProxyUrl

		if err := os.Setenv("HTTP_PROXY", address); err != nil {
			jcdlog.LogString(jcdlog.Error, "msg= Set HTTP Proxy Error	error="+err.Error())
		}
		if err := os.Setenv("HTTPS_PROXY", address); err != nil {
			jcdlog.LogString(jcdlog.Error, "msg= Set HTTP Proxy Error	error="+err.Error())
		}

		url := strings.TrimPrefix(address, "https://")
		url = strings.TrimPrefix(url, "http://")

		_fasthttpclient.Dial = fasthttpproxy.FasthttpHTTPDialer(url)
	}
}
