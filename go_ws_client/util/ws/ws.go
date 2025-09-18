package ws

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"axis.to/hl-orderbook-test/log"
	"github.com/coder/websocket"
)

type OnConnectFunc = func(ctx context.Context)
type OnMessageFunc = func(ctx context.Context, msgType websocket.MessageType, msg []byte)
type OnDisconnectFunc = func(ctx context.Context)

type Client struct {
	conn    *websocket.Conn
	writeCh chan message
}

type message struct {
	msgType websocket.MessageType
	data    []byte
}

func New() *Client {
	return &Client{
		conn:    nil,
		writeCh: make(chan message, 1024),
	}
}

func (wc *Client) Connect(
	ctx context.Context,
	uri string,
	onConnect OnConnectFunc,
	onMessage OnMessageFunc,
	onDisconnect OnDisconnectFunc,
) error {
	err := wc.dial(ctx, uri)
	if err != nil {
		return err
	}

	onConnect(ctx)

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		err := wc.writePump(ctx)
		logger.Debug("writePump", log.String("error", err.Error()))
		cancel(err)
	}()

	go func() {
		defer wg.Done()
		err := wc.readPump(ctx, onMessage)
		logger.Debug("readPump", log.String("error", err.Error()))
		cancel(err)
	}()

	wg.Wait()

	onDisconnect(ctx)
	wc.conn.Close(websocket.StatusNormalClosure, "")
	wc.conn = nil

	return ctx.Err()
}

func (wc *Client) dial(ctx context.Context, uri string) error {
	ctxTimeout, cancel := context.WithTimeout(ctx, time.Second*10)
	defer cancel()

	opt := &websocket.DialOptions{
		HTTPClient:   &http.Client{},
		HTTPHeader:   http.Header{},
		Subprotocols: []string{},
	}
	conn, _, err := websocket.Dial(ctxTimeout, uri, opt)
	if err != nil {
		return err
	}

	conn.SetReadLimit(32768 * 64)

	wc.conn = conn
	return nil
}

func (wc *Client) WriteText(data []byte) {
	wc.writeCh <- message{
		msgType: websocket.MessageText,
		data:    data,
	}
}

func (wc *Client) WriteBinary(data []byte) {
	wc.writeCh <- message{
		msgType: websocket.MessageBinary,
		data:    data,
	}
}

func (wc *Client) writePump(ctx context.Context) error {
	for {
		select {
		case msg := <-wc.writeCh:
			ctxTimeout, cancel := context.WithTimeout(ctx, time.Second*10)
			defer cancel()

			err := wc.conn.Write(ctxTimeout, msg.msgType, msg.data)
			if err != nil {
				return fmt.Errorf("write message error: %w", err)
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (wc *Client) readPump(ctx context.Context, onMessage OnMessageFunc) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		msgType, msg, err := wc.conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("read message error: %w", err)
		}

		onMessage(ctx, msgType, msg)
	}
}
