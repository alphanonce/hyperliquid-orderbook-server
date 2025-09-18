package ws_api

import (
	"axis.to/hl-orderbook-test/util/ws"
)

// https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions

const (
	subscriptionTypeL2Book = "l2Book"
)

type L2BookSubscription struct {
	Coin string `json:"coin"`
}

func SubscribeL2Book(client *ws.Client, msg L2BookSubscription) {
	s := struct {
		Type string `json:"type"`
		L2BookSubscription
	}{
		Type:               subscriptionTypeL2Book,
		L2BookSubscription: msg,
	}
	subscribe(client, s)
}

func UnsubscribeL2Book(client *ws.Client, msg L2BookSubscription) {
	s := struct {
		Type string `json:"type"`
		L2BookSubscription
	}{
		Type:               subscriptionTypeL2Book,
		L2BookSubscription: msg,
	}
	unsubscribe(client, s)
}

func GetL2BookSubscriptionData(data []byte) (WsBook, error) {
	return getSubscriptionData[WsBook](data)
}
