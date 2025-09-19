package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"axis.to/hl-orderbook-test/driver"
	"axis.to/hl-orderbook-test/log"
	"axis.to/hl-orderbook-test/util/record"
)

const (
	apiRecordsFilename  = "driver1.csv"
	nodeRecordsFilename = "driver2.csv"
	resultsFilename     = "results.txt"
)

var (
	logger  *log.Logger
	dataDir string
)

func init() {
	logger = log.NewDefault().With(log.String("package", "main"))

	dataDir = path.Join("data", time.Now().Format("2006-01-02_15-04-05"))
	err := os.MkdirAll(dataDir, 0755)
	if err != nil {
		panic(fmt.Errorf("failed to create data directory: %w", err))
	}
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

type stat struct {
	n1        int
	duration1 time.Duration
	n2        int
	duration2 time.Duration
	nMatched  int
}

func compareOrderbooks(
	ctx context.Context,
	orderbooks1 <-chan driver.Orderbook,
	orderbooks2 <-chan driver.Orderbook,
) error {
	in1, in2, err := createWriters(apiRecordsFilename, nodeRecordsFilename)
	defer func() {
		err := in1.Close()
		if err != nil {
			logger.Error("Failed to close CSV writer for driver 1", log.String("error", err.Error()))
		} else {
			logger.Info("Closed CSV writer for driver 1")
		}
	}()
	defer func() {
		err := in2.Close()
		if err != nil {
			logger.Error("Failed to close CSV writer for driver 2", log.String("error", err.Error()))
		} else {
			logger.Info("Closed CSV writer for driver 2")
		}
	}()

	ob1, err := getOrderbook(ctx, orderbooks1)
	if err != nil {
		return err
	}
	ob2, err := getOrderbook(ctx, orderbooks2)
	if err != nil {
		return err
	}

	var s stat
	defer func() {
		logger.Info("Writing stats to file")

		var b strings.Builder
		b.WriteString(fmt.Sprintf("Matched messages: %d\n", s.nMatched))
		b.WriteString("Driver 1:\n")
		b.WriteString(fmt.Sprintf("- # messages: %d\n", s.n1))
		b.WriteString(fmt.Sprintf("- average latency (ns): %d\n", s.duration1.Nanoseconds()/int64(s.n1)))
		b.WriteString("Driver 2:\n")
		b.WriteString(fmt.Sprintf("- # messages: %d\n", s.n2))
		b.WriteString(fmt.Sprintf("- average latency (ns): %d\n", s.duration2.Nanoseconds()/int64(s.n2)))
		data := []byte(b.String())

		path := path.Join(dataDir, resultsFilename)
		err := os.WriteFile(path, data, 0644)
		if err != nil {
			logger.Error("Failed to write to stats file", log.String("error", err.Error()))
		} else {
			logger.Info("Closed writer for results")
		}
	}()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			args := []any{
				log.Int("matched", s.nMatched),
				log.Int("n1", s.n1),
				log.Float64("channel_used1", float64(len(orderbooks1))/float64(cap(orderbooks1))),
				log.Int("n2", s.n2),
				log.Float64("channel_used2", float64(len(orderbooks2))/float64(cap(orderbooks2))),
			}
			if s.n1 > 0 {
				args = append(args, log.Int64("avg_latency_ns_1", s.duration1.Nanoseconds()/int64(s.n1)))
			}
			if s.n2 > 0 {
				args = append(args, log.Int64("avg_latency_ns_2", s.duration2.Nanoseconds()/int64(s.n2)))
			}
			logger.Debug("stat", args...)
		default:
		}

		x := ob1.LocalTs.Compare(ob2.LocalTs)

		if x == 0 {
			s.nMatched++
			if !isOrderbookEqual(ob1, ob2) {
				return fmt.Errorf("orderbooks are not equal: ob1=%v, ob2=%v", ob1, ob2)
			}
		}

		if x <= 0 {
			s.n1++
			s.duration1 += ob1.CommonTs.Sub(ob1.LocalTs)

			err := in1.WriteTimestamps(ob1.LocalTs, ob1.CommonTs)
			if err != nil {
				return fmt.Errorf("failed to write timestamps to CSV for driver 1: %w", err)
			}

			ob, err := getOrderbook(ctx, orderbooks1)
			if err != nil {
				return err
			}
			ob1 = ob
		}

		if x >= 0 {
			s.n2++
			s.duration2 += ob2.CommonTs.Sub(ob2.LocalTs)

			err := in2.WriteTimestamps(ob2.LocalTs, ob2.CommonTs)
			if err != nil {
				return fmt.Errorf("failed to write timestamps to CSV for driver 1: %w", err)
			}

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

func createWriters(filename1, filename2 string) (*record.Writer, *record.Writer, error) {
	in1, err := record.NewWriter(path.Join(dataDir, filename1))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create CSV writer for driver 1: %w", err)
	}

	in2, err := record.NewWriter(path.Join(dataDir, filename2))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create CSV writer for driver 2: %w", err)
	}

	return in1, in2, nil
}
