package ws_api

import (
	"encoding/json"
	"fmt"
)

const (
	ChannelPong = "pong"

	ChannelSubscriptionResponse = "subscriptionResponse"
	ChannelL2Book               = subscriptionTypeL2Book
	ChannelError                = "error"
)

type commonResponse struct {
	Channel string `json:"channel"`
}

func GetChannel(data []byte) (string, error) {
	var res commonResponse
	err := json.Unmarshal(data, &res)
	if err != nil {
		return "", fmt.Errorf("failed to parse 'channel': %w", err)
	}
	return res.Channel, err
}
