// Example FHX/1 order importer. The fixed owner below is only for this local
// demo; production applications should bind exchanges to an authenticated
// principal (see docs/fhx.md).
package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/oarkflow/fh"
	fhx "github.com/oarkflow/fh/pkg/exchange"
)

const maxOrderUpload = 8 << 20

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "server":
		serve(os.Args[2:])
	case "client":
		importOrders(os.Args[2:])
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: go run ./examples/fhx {server|client} [flags]")
	fmt.Fprintln(os.Stderr, "Run `go run ./examples/fhx client -h` for client options.")
	os.Exit(2)
}

func serve(args []string) {
	flags := flag.NewFlagSet("server", flag.ExitOnError)
	addr := flags.String("addr", "127.0.0.1:8080", "HTTP listen address")
	dataDir := flags.String("data", "./.fhx-data", "directory for durable exchange state")
	_ = flags.Parse(args)

	store, err := fhx.OpenFileStore(*dataDir, fhx.StoreLimits{})
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	app := fh.New(
		fh.WithStreamRequestBody(true),
		fh.WithMaxRequestBodySize(12<<20), // includes FHX frame and JSON encoding overhead
	)
	app.Exchange("/exchange/orders", fh.ExchangeConfig{
		Store:            store,
		Owner:            func(fh.Ctx) string { return "local-demo-user" },
		MaxUploadBytes:   maxOrderUpload,
		MaxDownloadBytes: 2 << 20,
	}, summarizeOrders)

	log.Printf("FHX order exchange listening at http://%s/exchange/orders", *addr)
	log.Fatal(app.ListenWithGracefulShutdown(*addr))
}

type skuTotals struct {
	units        int64
	revenueCents int64
}

// summarizeOrders is a pure transformation, so a server restart can safely
// invoke it again before the terminal response is committed.
func summarizeOrders(_ context.Context, operation string, upload io.Reader, download io.Writer) error {
	if operation != "summarize-orders" {
		return fmt.Errorf("unsupported operation %q", operation)
	}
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
	return writer.Error()
}

func importOrders(args []string) {
	flags := flag.NewFlagSet("client", flag.ExitOnError)
	url := flags.String("url", "http://127.0.0.1:8080/exchange/orders", "FHX exchange URL")
	input := flags.String("input", "examples/fhx/orders.csv", "CSV orders to upload")
	output := flags.String("output", "orders-summary.csv", "summary report output file")
	codecName := flags.String("codec", "json", "wire codec: json or binary")
	_ = flags.Parse(args)

	codec := fhx.CodecJSON
	switch *codecName {
	case "json":
	case "binary":
		codec = fhx.CodecBinary
	default:
		log.Fatalf("unsupported codec %q (choose json or binary)", *codecName)
	}

	source, err := os.Open(*input)
	if err != nil {
		log.Fatal(err)
	}
	defer source.Close()

	client := fhx.NewClient(*url, &http.Client{Timeout: 2 * time.Minute})
	client.Codec = codec
	session, err := client.NewSessionFromReader("summarize-orders", source, maxOrderUpload)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := retry(ctx, "upload", session.Upload); err != nil {
		log.Fatal(err)
	}
	log.Printf("upload accepted; exchange ID %s", session.ID)

	partsDir := *output + ".fhx-parts"
	if err := os.MkdirAll(partsDir, 0700); err != nil {
		log.Fatal(err)
	}
	var cursor uint64
	for {
		var nextPart uint64 = cursor
		newCursor, err := session.Download(ctx, cursor, func(_ context.Context, chunk []byte) error {
			nextPart++
			return savePart(partsDir, nextPart, chunk)
		})
		cursor = newCursor
		if err == nil {
			break
		}
		log.Printf("download interrupted after chunk %d; reconnecting: %v", cursor, err)
		if err = waitRetry(ctx, 1); err != nil {
			log.Fatal(err)
		}
	}
	if err := assemble(partsDir, *output); err != nil {
		log.Fatal(err)
	}
	log.Printf("report saved to %s (download checkpoint %d)", *output, cursor)
}

func retry(ctx context.Context, label string, operation func(context.Context) error) error {
	for attempt := 0; ; attempt++ {
		if err := operation(ctx); err == nil {
			return nil
		} else if attempt >= 4 {
			return fmt.Errorf("%s failed after reconnect attempts: %w", label, err)
		} else {
			log.Printf("%s interrupted; retrying: %v", label, err)
			if waitErr := waitRetry(ctx, attempt); waitErr != nil {
				return waitErr
			}
		}
	}
}

func waitRetry(ctx context.Context, attempt int) error {
	delay := time.Duration(1<<min(attempt, 4)) * 250 * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func savePart(dir string, sequence uint64, payload []byte) error {
	file, err := os.CreateTemp(dir, ".fhx-part-*")
	if err != nil {
		return err
	}
	tmp := file.Name()
	defer os.Remove(tmp)
	if _, err = file.Write(payload); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	name := filepath.Join(dir, fmt.Sprintf("%020d.part", sequence))
	return os.Rename(tmp, name)
}

func assemble(partsDir, output string) error {
	parts, err := filepath.Glob(filepath.Join(partsDir, "*.part"))
	if err != nil {
		return err
	}
	sort.Strings(parts)
	tmp := output + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	for _, part := range parts {
		chunk, readErr := os.Open(part)
		if readErr != nil {
			_ = file.Close()
			return readErr
		}
		_, copyErr := io.Copy(file, chunk)
		closeErr := chunk.Close()
		if copyErr != nil || closeErr != nil {
			_ = file.Close()
			return errors.Join(copyErr, closeErr)
		}
	}
	if err = file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, output)
}
