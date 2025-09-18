package ws_api

import (
	"axis.to/hl-orderbook-test/util/ws"
)

// https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/timeouts-and-heartbeats

func Ping(client *ws.Client) {
	client.WriteText([]byte(`{"method": "ping"}`))
}
