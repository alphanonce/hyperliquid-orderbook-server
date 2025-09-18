package driver

import (
	"context"
	"iter"
	"slices"
	"time"

	"github.com/coder/websocket"

	"axis.to/hl-orderbook-test/log"
	"axis.to/hl-orderbook-test/util/ws"
	"axis.to/hl-orderbook-test/ws_api"
)

const (
	HyperliquidWsApiUri             = "wss://api.hyperliquid.xyz/ws"
	HyperliquidWsOrderbookServerUri = "ws://localhost:8001/ws"

	subscriptionCoin = "BTC"

	// Websocket connection will be closed by server in cause of inactivity after 60s
	// https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/timeouts-and-heartbeats
	wsHeartbeatPeriod = 10 * time.Second
)

type Hyperliquid struct {
	uri        string
	wsClient   *ws.Client
	orderbooks chan Orderbook
	logger     *log.Logger
}

func NewHyperliquid(uri string) *Hyperliquid {
	return &Hyperliquid{
		uri:        uri,
		wsClient:   ws.New(),
		orderbooks: make(chan Orderbook, 1024),
		logger: log.NewDefault().
			With(log.String("uri", uri)).
			With(log.String("package", "driver")).
			With(log.String("driver", "hyperliquid")),
	}
}

func (d *Hyperliquid) Run(ctx context.Context) error {
	err := d.wsClient.Connect(ctx, d.uri, d.onConnect, d.onMessage, d.onDisconnect)
	return err
}

func (d *Hyperliquid) onConnect(ctx context.Context) {
	if d.uri == HyperliquidWsApiUri {
		go func() {
			err := startHeartbeat(ctx, wsHeartbeatPeriod, d.wsClient)
			d.logger.Debug("ping heartbeat", log.String("error", err.Error()))
		}()
	}

	d.subscribeL2Book()
}

func startHeartbeat(ctx context.Context, period time.Duration, client *ws.Client) error {
	taskFn := func() error {
		ws_api.Ping(client)
		return nil
	}
	return startPeriodicTask(ctx, period, taskFn)
}

func startPeriodicTask(ctx context.Context, period time.Duration, taskFn func() error) error {
	tk := time.NewTicker(period)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			err := taskFn()
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (d *Hyperliquid) subscribeL2Book() {
	ws_api.SubscribeL2Book(d.wsClient, ws_api.L2BookSubscription{Coin: subscriptionCoin})
}

func (d *Hyperliquid) onMessage(ctx context.Context, msgType websocket.MessageType, data []byte) {
	if msgType != websocket.MessageText {
		d.logger.Error("invalid message type", log.String("type", msgType.String()))
		return
	}

	channel, err := ws_api.GetChannel(data)
	if err != nil {
		d.logger.Error(
			"failed to parse channel",
			log.String("data", string(data)),
			log.String("error", err.Error()),
		)
		return
	}

	switch channel {
	case ws_api.ChannelPong:
		// do nothing
	case ws_api.ChannelSubscriptionResponse:
		// do nothing
	case ws_api.ChannelL2Book:
		err := d.onL2BookMessage(data)
		if err != nil {
			d.logger.Error(
				"failed to handle message",
				log.String("data", string(data)),
				log.String("error", err.Error()),
				log.String("channel", channel),
			)
		}
	case ws_api.ChannelError:
		d.logger.Error(
			"got error message",
			log.String("data", string(data)),
			log.String("channel", channel),
		)
	default:
		d.logger.Error(
			"unknown channel",
			log.String("data", string(data)),
			log.String("channel", channel),
		)
	}
}

func (d *Hyperliquid) onL2BookMessage(data []byte) error {
	now := time.Now()

	wsBook, err := ws_api.GetL2BookSubscriptionData(data)
	if err != nil {
		return err
	}

	d.orderbooks <- convertWsBookToOrderbook(wsBook, now)

	return nil
}

func convertWsBookToOrderbook(wsBook ws_api.WsBook, commonTs time.Time) Orderbook {
	return Orderbook{
		Market:   wsBook.Coin,
		Asks:     slices.Collect(convertIter(slices.Values(wsBook.AskLevels))),
		Bids:     slices.Collect(convertIter(slices.Values(wsBook.BidLevels))),
		LocalTs:  wsBook.Time,
		CommonTs: commonTs,
	}
}

func convertIter(it iter.Seq[ws_api.WsLevel]) iter.Seq[OrderbookUnit] {
	return func(yield func(OrderbookUnit) bool) {
		for wsLevel := range it {
			if !yield(convertWsLevelToOrderbookUnit(wsLevel)) {
				return
			}
		}
	}
}

func convertWsLevelToOrderbookUnit(wsLevel ws_api.WsLevel) OrderbookUnit {
	return OrderbookUnit{
		Price:    wsLevel.Px,
		Quantity: wsLevel.Sz,
	}
}

func (d *Hyperliquid) onDisconnect(ctx context.Context) {
	d.unsubscribeL2Book()
}

func (d *Hyperliquid) unsubscribeL2Book() {
	ws_api.UnsubscribeL2Book(d.wsClient, ws_api.L2BookSubscription{Coin: subscriptionCoin})
}

func (d *Hyperliquid) Orderbooks() <-chan Orderbook {
	return d.orderbooks
}
