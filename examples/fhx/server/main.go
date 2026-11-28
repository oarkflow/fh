// Example FHX/1 server for importing order CSV files.
// The fixed owner is suitable only for a local demo. Production applications
// should return the stable identity established by authentication middleware.
package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"strconv"

	"github.com/oarkflow/fh"
	fhx "github.com/oarkflow/fh/pkg/exchange"
)

const maxOrderUpload = 8 << 20

func main() {
	flags := flag.NewFlagSet("fhx-server", flag.ExitOnError)
	addr := flags.String("addr", "127.0.0.1:8080", "HTTP listen address")
	dataDir := flags.String("data", "./.fhx-data", "directory for durable exchange state")
	_ = flags.Parse(os.Args[1:])

	store, err := fhx.OpenFileStore(*dataDir, fhx.StoreLimits{})
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	app := fh.New(
		fh.WithStreamRequestBody(true),
		fh.WithMaxRequestBodySize(12<<20), // includes FHX framing and JSON overhead
	)
	app.Exchange("/exchange/orders", fh.ExchangeConfig{
		Store:            store,
		Owner:            func(fh.Ctx) string { return "local-demo-user" },
		MaxUploadBytes:   maxOrderUpload,
		MaxDownloadBytes: 2 << 20,
	}, summarizeOrders)

	log.Printf("Server ready: waiting for order CSV exchanges on http://%s/exchange/orders", *addr)
	log.Printf("Durable exchange state directory: %s", *dataDir)
	if err := app.ListenWithGracefulShutdown(*addr); err != nil {
		log.Fatal(err)
	}
}

type skuTotals struct {
	units        int64
	revenueCents int64
}

// summarizeOrders validates the upload and creates a deterministic response.
// It has no external side effects, so it is safe for FHX to invoke again if a
// process stops before it stores the completed response.
func summarizeOrders(_ context.Context, operation string, upload io.Reader, download io.Writer) error {
	if operation != "summarize-orders" {
		return fmt.Errorf("unsupported operation %q", operation)
	}
	log.Printf("Received order import; validating CSV and calculating totals")
	reader := csv.NewReader(upload)
	reader.FieldsPerRecord = 3
	header, err := reader.Read()
	if err != nil {
		return fmt.Errorf("read CSV header: %w", err)
	}
	if len(header) != 3 || header[0] != "sku" || header[1] != "quantity" || header[2] != "unit_price_cents" {
		return errors.New("expected CSV header: sku,quantity,unit_price_cents")
	}

	totals := make(map[string]skuTotals)
	for row := 2; ; row++ {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read CSV row %d: %w", row, err)
		}
		if record[0] == "" {
			return fmt.Errorf("CSV row %d has an empty SKU", row)
		}
		quantity, err := strconv.ParseInt(record[1], 10, 64)
		if err != nil || quantity <= 0 {
			return fmt.Errorf("CSV row %d quantity must be a positive integer", row)
		}
		unitPrice, err := strconv.ParseInt(record[2], 10, 64)
		if err != nil || unitPrice < 0 {
			return fmt.Errorf("CSV row %d unit_price_cents must be a non-negative integer", row)
		}
		t := totals[record[0]]
		t.units += quantity
		t.revenueCents += quantity * unitPrice
		totals[record[0]] = t
	}

	writer := csv.NewWriter(download)
	if err := writer.Write([]string{"sku", "units", "revenue_cents"}); err != nil {
		return err
	}
	skus := make([]string, 0, len(totals))
	for sku := range totals {
		skus = append(skus, sku)
	}
	sort.Strings(skus)
	for _, sku := range skus {
		t := totals[sku]
		if err := writer.Write([]string{sku, strconv.FormatInt(t.units, 10), strconv.FormatInt(t.revenueCents, 10)}); err != nil {
			return err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return err
	}
	log.Printf("Order import complete: summarized %d SKUs", len(skus))
	return nil
}
