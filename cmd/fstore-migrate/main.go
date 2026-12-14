//go:build fstore

// Offline migration of vecdb's old FStore KV format to Blob journals.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"example.com/vector-storage/internal/vector"
)

func main() {
	var o vector.FStoreOptions
	flag.StringVar(&o.Master, "master", "", "FMaster endpoint")
	flag.StringVar(&o.Pool, "pool", "", "ordinary FStore pool")
	flag.StringVar(&o.Bucket, "bucket", "", "original bucket name")
	flag.IntVar(&o.WriteBlockBytes, "block-bytes", 65536, "append size in bytes")
	flag.DurationVar(&o.Timeout, "timeout", 5*time.Second, "FStore RPC timeout")
	namespace := flag.String("namespace", "", "legacy vecdb namespace")
	apply := flag.Bool("apply", false, "publish verified Blob roots, requires all namespace and bucket writers stopped")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected arguments")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	r, err := vector.MigrateFStore(ctx, o, *namespace, *apply)
	fmt.Printf("apply=%t pending_at_start=%d rows=%d bytes=%d already_published=%d published=%d\n", *apply, r.Domains, r.Rows, r.Bytes, r.Existing, r.Published)
	if err != nil {
		log.Fatal(err)
	}
}
