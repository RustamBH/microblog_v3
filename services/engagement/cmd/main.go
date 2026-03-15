package cmd

import (
	"context"
	"log"
	"time"
)

func main() {
	relay := outbox.NewRelay(repo, producer, 5*time.Second, 100)
	relay.Start()
	defer relay.Stop()

	tp, err := tracing.InitTracer("microblog-api", "http://jaeger:14268/api/traces")
	if err != nil {
		log.Fatal(err)
	}
	defer tp.Shutdown(context.Background())
}
