// Example FHX/1 client for the order import server in ../server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"time"

	fhx "github.com/oarkflow/fh/pkg/exchange"
)

const maxOrderUpload = 8 << 20

func main() {
	flags := flag.NewFlagSet("fhx-client", flag.ExitOnError)
	url := flags.String("url", "http://127.0.0.1:8080/exchange/orders", "FHX exchange URL")
	input := flags.String("input", "examples/fhx/orders.csv", "CSV orders to upload")
	output := flags.String("output", "orders-summary.csv", "summary report output file")
	codecName := flags.String("codec", "json", "wire codec: json or binary")
	_ = flags.Parse(os.Args[1:])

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
	info, err := source.Stat()
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Opening %s (%d bytes)", *input, info.Size())
	log.Printf("Creating FHX exchange for operation %q", "summarize-orders")
	client := fhx.NewClient(*url, &http.Client{Timeout: 2 * time.Minute})
	client.Codec = codec
	session, err := client.NewSessionFromReader("summarize-orders", source, maxOrderUpload)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	log.Printf("Uploading request using %s frames; the server checkpoints accepted chunks", *codecName)
	if err := retry(ctx, "upload", session.Upload); err != nil {
		log.Fatal(err)
	}
	log.Printf("Request accepted (exchange ID %s); waiting for the report", session.ID)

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
		log.Printf("Connection stopped after response chunk %d; reconnecting from that checkpoint (%v)", cursor, err)
		if err = waitRetry(ctx, 1); err != nil {
			log.Fatal(err)
		}
	}
	if err := assemble(partsDir, *output); err != nil {
		log.Fatal(err)
	}
	log.Printf("Done: report saved to %s (%d response chunks processed)", *output, cursor)
}

func retry(ctx context.Context, label string, operation func(context.Context) error) error {
	for attempt := 0; ; attempt++ {
		if err := operation(ctx); err == nil {
			return nil
		} else if attempt >= 4 {
			return fmt.Errorf("%s failed after reconnect attempts: %w", label, err)
		} else {
			log.Printf("%s connection failed; retrying the same exchange: %v", label, err)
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

// Store each chunk under its sequence number. If a connection is interrupted,
// replaying that sequence safely replaces the identical local chunk.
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
