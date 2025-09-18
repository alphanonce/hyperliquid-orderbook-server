package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"axis.to/hl-orderbook-test/driver"
	"axis.to/hl-orderbook-test/log"
)

var logger *log.Logger

func init() {
	logger = log.NewDefault().With(log.String("package", "main"))
}

func setupSignalHandler(cancel context.CancelCauseFunc) {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)

	go func() {
		sig := <-c
		logger.Info("Received signal", log.String("signal", sig.String()))
		cancel(fmt.Errorf("shutdown triggered by signal %s", sig))
	}()
}

func main() {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	setupSignalHandler(cancel)

	var wg sync.WaitGroup
	wg.Add(3)
	tsStart := time.Now()

	d1 := driver.NewHyperliquid(driver.HyperliquidWsApiUri)
	orderbooks1 := d1.Orderbooks()
	d2 := driver.NewHyperliquid(driver.HyperliquidWsOrderbookServerUri)
	orderbooks2 := d2.Orderbooks()

	go func() {
		defer wg.Done()

		err := d1.Run(ctx)
		logger.Debug("Hyperliquid driver - api", log.String("error", err.Error()))
		cancel(err)
	}()

	go func() {
		defer wg.Done()

		err := d2.Run(ctx)
		logger.Debug("Hyperliquid driver - node", log.String("error", err.Error()))
		cancel(err)
	}()

	go func() {
		defer wg.Done()

		err := compareOrderbooks(ctx, orderbooks1, orderbooks2)
		logger.Debug("compare orderbooks", log.String("error", err.Error()))
		cancel(err)
	}()

	wg.Wait()
	tsEnd := time.Now()

	err := context.Cause(ctx)
	logger.Info(
		"shutdown",
		log.String("error", err.Error()),
		log.Time("ts_start", tsStart),
		log.Time("ts_end", tsEnd),
		log.Duration("duration", tsEnd.Sub(tsStart)),
		log.Int64("duration_ts", tsEnd.Sub(tsStart).Nanoseconds()),
	)
}

func compareOrderbooks(
	ctx context.Context,
	orderbooks1 <-chan driver.Orderbook,
	orderbooks2 <-chan driver.Orderbook,
) error {
	ob1, err := getOrderbook(ctx, orderbooks1)
	if err != nil {
		return err
	}
	ob2, err := getOrderbook(ctx, orderbooks2)
	if err != nil {
		return err
	}

	n1 := 0
	duration1 := time.Duration(0)
	n2 := 0
	duration2 := time.Duration(0)
	nMatched := 0

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			logger.Debug(
				"stat",
				log.Int("matched", nMatched),
				log.Int("n1", n1),
				log.Duration("avg_latency1", duration1/time.Duration(n1)),
				log.Int64("avg_latency_ts_1", duration1.Nanoseconds()/int64(n1)),
				log.Float64("channel_used1", float64(len(orderbooks1))/float64(cap(orderbooks1))),
				log.Int("n2", n2),
				log.Duration("avg_latency2", duration2/time.Duration(n2)),
				log.Int64("avg_latency_ts_2", duration2.Nanoseconds()/int64(n2)),
				log.Float64("channel_used2", float64(len(orderbooks2))/float64(cap(orderbooks2))),
			)
		default:
		}

		x := ob1.LocalTs.Compare(ob2.LocalTs)

		if x == 0 {
			nMatched++
			if !isOrderbookEqual(ob1, ob2) {
				return fmt.Errorf("orderbooks are not equal: ob1=%v, ob2=%v", ob1, ob2)
			}
		}

		if x <= 0 {
			n1++
			duration1 += ob1.CommonTs.Sub(ob2.LocalTs)
			ob, err := getOrderbook(ctx, orderbooks1)
			if err != nil {
				return err
			}
			ob1 = ob
		}

		if x >= 0 {
			n2++
			duration2 += ob2.CommonTs.Sub(ob2.LocalTs)
			ob, err := getOrderbook(ctx, orderbooks2)
			if err != nil {
				return err
			}
			ob2 = ob
		}
	}
}

func getOrderbook(
	ctx context.Context,
	orderbooks <-chan driver.Orderbook,
) (driver.Orderbook, error) {
	select {
	case <-ctx.Done():
		return driver.Orderbook{}, ctx.Err()
	case wsBook := <-orderbooks:
		return wsBook, nil
	}
}

func isOrderbookEqual(ob1, ob2 driver.Orderbook) bool {
	return ob1.Market == ob2.Market &&
		slices.Equal(ob1.Asks, ob2.Asks) &&
		slices.Equal(ob1.Bids, ob2.Bids) &&
		ob1.LocalTs.Equal(ob2.LocalTs)
}
