// Example program runs a PROFILE query with stdout trace export.
// Usage:
//
//	CLOUDSDK_CORE_PROJECT=... CLOUDSDK_SPANNER_INSTANCE=... DATABASE_ID=... \
//	  go run ./example/query --sql 'SELECT 1'
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/apstndb/spannerotel/interceptor"
	"github.com/apstndb/spannerotel/tracing"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
)

var sql = flag.String("sql", "SELECT 1", "")

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatalln(err)
	}
}

func run(ctx context.Context) error {
	flag.Parse()

	tp, err := tracing.NewTracerProvider(tracing.Config{
		Exporter:     tracing.ExporterStdout,
		PrettyStdout: true,
	})
	if err != nil {
		return err
	}
	tracing.InstallOpenCensusBridge()

	traceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := tracing.Shutdown(shutdownCtx, tp); err != nil {
			log.Printf("trace shutdown: %v", err)
		}
	}()

	databaseStr := fmt.Sprintf("projects/%s/instances/%s/databases/%s",
		os.Getenv("CLOUDSDK_CORE_PROJECT"),
		os.Getenv("CLOUDSDK_SPANNER_INSTANCE"),
		os.Getenv("DATABASE_ID"),
	)
	client, err := spanner.NewClientWithConfig(traceCtx, databaseStr, spanner.ClientConfig{
		SessionPoolConfig: spanner.SessionPoolConfig{
			MaxOpened: 1,
			MinOpened: 1,
		},
	}, option.WithGRPCDialOption(grpc.WithChainStreamInterceptor(
		interceptor.StreamInterceptor(interceptor.WithDefaultDecorators()),
	)))
	if err != nil {
		return err
	}
	defer client.Close()

	return client.Single().Query(traceCtx, spanner.NewStatement(*sql)).Do(func(*spanner.Row) error { return nil })
}
