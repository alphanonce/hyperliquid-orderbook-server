package driver

import "time"

type Market = string

type Orderbook struct {
	Market   Market
	Asks     []OrderbookUnit
	Bids     []OrderbookUnit
	LocalTs  time.Time
	CommonTs time.Time
}

type OrderbookUnit struct {
	Price    float64
	Quantity float64
}
