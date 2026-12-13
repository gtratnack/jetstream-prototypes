// Orchestrator: consumes UI commands from the COMMANDS stream and publishes
// domain events to the EVENTS stream.
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Order struct {
	OrderID string `json:"order_id"`
	Item    string `json:"item"`
	Qty     int    `json:"qty"`
	TS      string `json:"ts,omitempty"`
}

func main() {
	url := getenv("NATS_URL", nats.DefaultURL)
	nkey, err := nats.NkeyOptionFromSeed(getenv("NATS_NKEY", "../secrets/orchestrator.nk"))
	if err != nil {
		log.Fatalf("nkey (run scripts/gen-keys.sh first): %v", err)
	}
	nc, err := nats.Connect(url, nats.Name("orchestrator-go"), nkey)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatalf("jetstream: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	cons, err := js.CreateOrUpdateConsumer(ctx, "COMMANDS", jetstream.ConsumerConfig{
		Durable:       "orchestrator",
		FilterSubject: "cmd.*.order.place",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxDeliver:    5,
	})
	if err != nil {
		log.Fatalf("consumer (did the setup service create COMMANDS?): %v", err)
	}

	cc, err := cons.Consume(func(msg jetstream.Msg) { handle(ctx, js, msg) })
	if err != nil {
		log.Fatalf("consume: %v", err)
	}
	defer cc.Stop()

	log.Printf("orchestrator running against %s", url)
	<-ctx.Done()
	log.Println("shutting down")
}

func handle(ctx context.Context, js jetstream.JetStream, msg jetstream.Msg) {
	var o Order
	if err := json.Unmarshal(msg.Data(), &o); err != nil || o.OrderID == "" {
		log.Printf("bad command, dropping: %v", err)
		_ = msg.Term() // never redeliver a poison message
		return
	}
	// cmd.<userId>.order.place: NATS permissions guarantee the sender is that user,
	// so the subject is trustworthy where the payload is not.
	user := strings.Split(msg.Subject(), ".")[1]
	o.TS = time.Now().UTC().Format(time.RFC3339Nano)

	// order.placed is the fact; inventory.reserve is the follow-up work item.
	for _, subj := range []string{"evt." + user + ".order.placed", "evt." + user + ".inventory.reserve"} {
		if err := publish(ctx, js, subj, o); err != nil {
			log.Printf("publish %s failed: %v (will redeliver)", subj, err)
			_ = msg.Nak()
			return
		}
	}
	_ = msg.Ack()
	log.Printf("handled order %s for user %s", o.OrderID, user)
}

func publish(ctx context.Context, js jetstream.JetStream, subject string, o Order) error {
	data, _ := json.Marshal(o)
	// Msg-Id makes a redelivered command idempotent: EVENTS drops the duplicate publish.
	_, err := js.Publish(ctx, subject, data, jetstream.WithMsgID(o.OrderID+":"+subject))
	return err
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
