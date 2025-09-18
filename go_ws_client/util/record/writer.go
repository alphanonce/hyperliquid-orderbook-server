package record

import (
	"encoding/csv"
	"os"
	"strconv"
	"sync"
	"time"
)

type Writer struct {
	file   *os.File
	writer *csv.Writer
	mutex  sync.Mutex
}

func NewWriter(filename string) (*Writer, error) {
	file, err := os.Create(filename)
	if err != nil {
		return nil, err
	}

	writer := csv.NewWriter(file)

	header := []string{"common_ts", "local_ts"}
	err = writer.Write(header)
	if err != nil {
		file.Close()
		return nil, err
	}

	return &Writer{
		file:   file,
		writer: writer,
	}, nil
}

func (o *Writer) WriteTimestamps(localTs, commonTs time.Time) error {
	o.mutex.Lock()
	defer o.mutex.Unlock()

	record := []string{
		strconv.FormatInt(localTs.UnixNano(), 10),
		strconv.FormatInt(commonTs.UnixNano(), 10),
	}
	return o.writer.Write(record)
}

func (o *Writer) Close() error {
	o.mutex.Lock()
	defer o.mutex.Unlock()

	o.writer.Flush()
	err := o.writer.Error()
	if err != nil {
		o.file.Close()
		return err
	}
	return o.file.Close()
}
