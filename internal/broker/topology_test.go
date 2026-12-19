package broker

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestEventPulseTopologyIsValid(t *testing.T) {
	if err := EventPulseTopology().Validate(); err != nil {
		t.Fatal(err)
	}
}

func validTopology() TopologyConfig {
	return TopologyConfig{
		Exchanges: []ExchangeConfig{{Name: "ex", Kind: amqp.ExchangeTopic, Durable: true}},
		Queues:    []QueueConfig{{Name: "q", Durable: true}},
		Bindings:  []BindingConfig{{QueueName: "q", ExchangeName: "ex", RoutingKey: "a.#"}},
	}
}

func TestTopologyValidateAccepts(t *testing.T) {
	tests := map[string]func(*TopologyConfig){
		"as is":               func(*TopologyConfig) {},
		"empty topology":      func(c *TopologyConfig) { *c = TopologyConfig{} },
		"exclusive transient": func(c *TopologyConfig) { c.Queues[0] = QueueConfig{Name: "q", Exclusive: true} },
		"quorum queue":        func(c *TopologyConfig) { c.Queues[0].Args = amqp.Table{amqp.QueueTypeArg: "quorum"} },
		"two keys, same pair": func(c *TopologyConfig) {
			c.Bindings = append(c.Bindings, BindingConfig{QueueName: "q", ExchangeName: "ex", RoutingKey: "b.#"})
		},
		"headers bindings by args": func(c *TopologyConfig) { headerBindings(c) },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			c := validTopology()
			mutate(&c)
			if err := c.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
		})
	}
}

func headerBindings(c *TopologyConfig) {
	c.Exchanges[0].Kind = amqp.ExchangeHeaders
	c.Bindings = []BindingConfig{
		{QueueName: "q", ExchangeName: "ex", Args: amqp.Table{"x-match": "all", "type": "click"}},
		{QueueName: "q", ExchangeName: "ex", Args: amqp.Table{"x-match": "all", "type": "view"}},
	}
}

func TestTopologyValidateRejects(t *testing.T) {
	long := strings.Repeat("x", maxShortString+1)
	tests := []struct {
		name   string
		mutate func(*TopologyConfig)
		want   string
	}{
		{"unnamed exchange", func(c *TopologyConfig) { c.Exchanges[0].Name = "" }, "name is required"},
		{"unnamed queue", func(c *TopologyConfig) { c.Queues[0].Name = "" }, "name is required"},
		{"long name", func(c *TopologyConfig) { c.Queues[0].Name = long }, "longer than"},
		{"reserved exchange", func(c *TopologyConfig) { c.Exchanges[0].Name = "amq.mine" }, "reserved"},
		{"reserved queue", func(c *TopologyConfig) { c.Queues[0].Name = "amq.q" }, "reserved"},
		{"bad kind", func(c *TopologyConfig) { c.Exchanges[0].Kind = "topics" }, "unsupported kind"},
		{"duplicate exchange", func(c *TopologyConfig) { c.Exchanges = append(c.Exchanges, c.Exchanges[0]) }, "declared more than once"},
		{"duplicate queue", func(c *TopologyConfig) { c.Queues = append(c.Queues, c.Queues[0]) }, "declared more than once"},
		{"duplicate binding", func(c *TopologyConfig) { c.Bindings = append(c.Bindings, c.Bindings[0]) }, "declared more than once"},
		{"transient shared queue", func(c *TopologyConfig) { c.Queues[0].Durable = false }, "must be durable or exclusive"},
		{"unknown queue type", func(c *TopologyConfig) { c.Queues[0].Args = amqp.Table{amqp.QueueTypeArg: "quorom"} }, "must be classic, quorum, or stream"},
		{"non-string queue type", func(c *TopologyConfig) { c.Queues[0].Args = amqp.Table{amqp.QueueTypeArg: 1} }, "must be classic, quorum, or stream"},
		{"exclusive quorum", func(c *TopologyConfig) {
			c.Queues[0].Exclusive = true
			c.Queues[0].Args = amqp.Table{amqp.QueueTypeArg: "quorum"}
		}, "quorum queues must be durable"},
		{"auto-delete stream", func(c *TopologyConfig) {
			c.Queues[0].AutoDelete = true
			c.Queues[0].Args = amqp.Table{amqp.QueueTypeArg: "stream"}
		}, "stream queues must be durable"},
		{"binding to undeclared exchange", func(c *TopologyConfig) { c.Bindings[0].ExchangeName = "other" }, `exchange "other" is not declared`},
		{"binding to undeclared queue", func(c *TopologyConfig) { c.Bindings[0].QueueName = "other" }, `queue "other" is not declared`},
		{"long routing key", func(c *TopologyConfig) { c.Bindings[0].RoutingKey = long }, "routing key is longer"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := validTopology()
			tt.mutate(&c)
			err := c.Validate()
			if err == nil {
				t.Fatal("Validate accepted an invalid topology")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not mention %q", err, tt.want)
			}
		})
	}
}

func TestTopologyValidateReportsAllProblems(t *testing.T) {
	c := validTopology()
	c.Exchanges[0].Kind = "nope"
	c.Queues[0].Durable = false
	c.Bindings[0].QueueName = "missing"
	err := c.Validate()
	for _, want := range []string{"unsupported kind", "must be durable", `queue "missing"`} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %q", err, want)
		}
	}
}

func TestNewClientRejectsInvalidConfig(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	good := ClientConfig{URL: "amqp://localhost/", Backoff: Backoff{Base: time.Second, Max: time.Minute}}
	tests := map[string]func(*ClientConfig){
		"no url":           func(c *ClientConfig) { c.URL = "" },
		"zero backoff":     func(c *ClientConfig) { c.Backoff.Base = 0 },
		"base above max":   func(c *ClientConfig) { c.Backoff.Max = time.Millisecond },
		"invalid topology": func(c *ClientConfig) { c.Topology = TopologyConfig{Queues: []QueueConfig{{Name: ""}}} },
	}
	if _, err := NewClient(good, logger); err != nil {
		t.Fatalf("NewClient(valid) = %v", err)
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			cfg := good
			mutate(&cfg)
			if c, err := NewClient(cfg, logger); err == nil || c != nil {
				t.Fatalf("NewClient accepted invalid config: client=%v err=%v", c, err)
			}
		})
	}
}
