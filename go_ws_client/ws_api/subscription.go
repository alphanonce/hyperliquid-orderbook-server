package ws_api

import (
	"encoding/json"
	"fmt"

	"axis.to/hl-orderbook-test/util/ws"
)

// https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions

const (
	subscriptionMethod   = "subscribe"
	unsubscriptionMethod = "unsubscribe"
)

// subscription request

type subscriptionMessage[T any] struct {
	Method       string `json:"method"`
	Subscription T      `json:"subscription"`
}

func subscribe[T any](client *ws.Client, subscription T) {
	msg := subscriptionMessage[T]{
		Method:       subscriptionMethod,
		Subscription: subscription,
	}
	data, _ := json.Marshal(msg)
	client.WriteText(data)
}

func unsubscribe[T any](client *ws.Client, subscription T) {
	msg := subscriptionMessage[T]{
		Method:       unsubscriptionMethod,
		Subscription: subscription,
	}
	data, _ := json.Marshal(msg)
	client.WriteText(data)
}

// subscription response

type subscriptionResponse[T any] struct {
	commonResponse
	Data T `json:"data"`
}

func getSubscriptionData[T any](data []byte) (T, error) {
	var res subscriptionResponse[T]
	err := json.Unmarshal(data, &res)
	if err != nil {
		var zero T
		return zero, fmt.Errorf("failed to parse %T response: %w", res.Data, err)
	}
	return res.Data, err
}
