package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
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

	http.Handle("/tunnel", s)
	_ = http.ListenAndServe(":8080", nil)
}
