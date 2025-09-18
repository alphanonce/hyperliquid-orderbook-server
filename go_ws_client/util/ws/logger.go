package ws

import "axis.to/hl-orderbook-test/log"

var logger *log.Logger

func init() {
	logger = log.NewDefault().With(log.String("package", "util/ws"))
}
