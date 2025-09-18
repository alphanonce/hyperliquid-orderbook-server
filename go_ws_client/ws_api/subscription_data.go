package ws_api

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions#data-type-definitions

type WsBook struct {
	Coin      string
	BidLevels []WsLevel
	AskLevels []WsLevel
	Time      time.Time
}

func (b *WsBook) UnmarshalJSON(data []byte) error {
	var wsBook struct {
		Coin   string      `json:"coin"`
		Levels [][]WsLevel `json:"levels"`
		Time   int64       `json:"time"`
	}

	err := json.Unmarshal(data, &wsBook)
	if err != nil {
		return err
	}

	if len(wsBook.Levels) != 2 {
		return fmt.Errorf("invalid l2Book format")
	}

	b.Coin = wsBook.Coin
	b.BidLevels = wsBook.Levels[0]
	b.AskLevels = wsBook.Levels[1]
	b.Time = time.UnixMilli(wsBook.Time)
	return nil
}

type WsLevel struct {
	Px float64
	Sz float64
	N  int
}

func (l *WsLevel) UnmarshalJSON(data []byte) error {
	var wsLevel struct {
		Px string `json:"px"`
		Sz string `json:"sz"`
		N  int    `json:"n"`
	}

	err := json.Unmarshal(data, &wsLevel)
	if err != nil {
		return err
	}

	px, err := strconv.ParseFloat(wsLevel.Px, 64)
	if err != nil {
		return fmt.Errorf("failed to parse px: %w", err)
	}

	sz, err := strconv.ParseFloat(wsLevel.Sz, 64)
	if err != nil {
		return fmt.Errorf("failed to parse sz: %w", err)
	}

	l.Px = px
	l.Sz = sz
	l.N = wsLevel.N
	return nil
}
