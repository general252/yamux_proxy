package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
	"golang.org/x/net/websocket"
)

func handleStream(stream *yamux.Stream) {
	const BufferSize = 4096

	go func() {
		buff := make([]byte, BufferSize)

		for {
			time.Sleep(time.Second * 1)

			binary.BigEndian.PutUint64(buff, uint64(time.Now().UnixMilli()))

			if _, err := stream.Write(buff); err != nil {
				log.Println("write:", err)
				break
			}
		}
	}()

	buf := make([]byte, BufferSize)
	for {
		n, err := stream.Read(buf)
		if err != nil {
			log.Println("read:", err)
			return
		}

		t := binary.BigEndian.Uint64(buf)

		log.Printf("read [%v]: %d %v", stream.StreamID(), n, time.Since(time.UnixMilli(int64(t))))
	}
}

func newStream(session *yamux.Session, target string) {

	// 发起 stream
	stream, err := session.OpenStream()
	if err != nil {
		log.Println("open stream:", err)
		return
	}
	defer func() {
		_ = stream.Close()
	}()
	log.Println("open stream")

	// 发送 CONNECT 请求
	connect := fmt.Sprintf("CONNECT %v\r\n", target)
	_, err = stream.Write([]byte(connect))
	if err != nil {
		log.Println("write:", err)
		return
	}

	// 处理 stream 数据
	handleStream(stream)
}

func tunnel(conn *websocket.Conn, target string) {
	log.Println("tunnel start")
	defer log.Println("tunnel end")

	// 承载 yamux 数据, binary frame
	conn.PayloadType = websocket.BinaryFrame

	session, err := yamux.Server(conn, yamux.DefaultConfig())
	if err != nil {
		log.Println("create session:", err)
		return
	}
	defer func() {
		_ = session.Close()
	}()

	var wg sync.WaitGroup

	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			newStream(session, target)
		}()
	}

	wg.Wait()
}

func tcpServer(listener net.Listener) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println(err)
			return
		}

		go func() {
			_, _ = io.Copy(conn, conn)
		}()
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds | log.Lshortfile)

	// TCP server
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{
		IP: net.IPv4(127, 0, 0, 1),
	})
	if err != nil {
		log.Println(err)
		return
	}
	defer func() {
		_ = listener.Close()
	}()

	go tcpServer(listener)

	var target = fmt.Sprintf("tcp://%v", listener.Addr().String())
	log.Println(target)

	// websocket server
	s := websocket.Server{
		Handler: func(conn *websocket.Conn) {
			tunnel(conn, target)
		},
		Handshake: func(*websocket.Config, *http.Request) error {
			return nil
		},
	}

	if false {
		go func() {
			time.Sleep(time.Second)
			websocketClientDemo()
		}()
	}

	http.Handle("/tunnel", s)
	_ = http.ListenAndServe(":8080", nil)
}

// 模拟 yamux_proxy 的功能
func websocketClientDemo() {

	// 连接 websocket server
	conn, err := websocket.Dial("ws://127.0.0.1:8080/tunnel", "", "http://localhost/")
	if err != nil {
		log.Println(err)
		return
	}
	defer func() {
		_ = conn.Close()
	}()

	// 创建 yamux session
	session, err := yamux.Client(conn, yamux.DefaultConfig())
	if err != nil {
		log.Println(err)
		return
	}

	defer func() {
		_ = session.Close()
	}()

	// 处理 yamux stream, 解析 CONNECT 请求, 并转发到目标 TCP 服务器
	handleYaMuxStream := func(stream *yamux.Stream) {
		defer func() {
			_ = stream.Close()
			log.Println("close stream")
		}()

		var buffer bytes.Buffer
		tmpBuffer := make([]byte, 1)
		for i := 0; i < 200; i++ {
			n, err := stream.Read(tmpBuffer)
			if err != nil {
				return
			}
			if n == 0 {
				return
			}

			buffer.Write(tmpBuffer[:n])
			if strings.Contains(buffer.String(), "\r\n") {
				break
			}
		}

		// CONNECT tcp://192.168.6.66:8080\r\n
		target := buffer.String()
		log.Println(target)

		ip := strings.ReplaceAll(strings.ReplaceAll(target, "\r\n", ""), "CONNECT tcp://", "")
		log.Println(ip)

		tcpConn, err := net.Dial("tcp4", ip)
		if err != nil {
			log.Println(err)
			return
		}

		defer func() {
			_ = tcpConn.Close()
		}()

		go func() {
			_, _ = io.Copy(tcpConn, stream)
		}()

		_, _ = io.Copy(stream, tcpConn)
	}

	for {
		stream, err := session.AcceptStream()
		if err != nil {
			log.Println(err)
			return
		}

		go handleYaMuxStream(stream)
	}
}
