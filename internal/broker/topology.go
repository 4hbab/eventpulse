package broker

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

// TopologyConfig is the declarative description of the exchanges, queues and
// bindings an EventPulse process needs. It is declared on every new session,
// before the session becomes ready.
//
// Declarations are contracts shared by every producer and consumer.
// Redeclaring an entity with the same properties is a no-op; redeclaring it
// with different properties fails with PRECONDITION_FAILED and closes the
// channel. "Declare it again" never means "change it", so every property is
// spelled out here rather than left to defaults.
type TopologyConfig struct {
	Exchanges []ExchangeConfig
	Queues    []QueueConfig
	Bindings  []BindingConfig
}

type ExchangeConfig struct {
	Name       string
	Kind       string // direct, fanout, topic, or headers
	Durable    bool
	AutoDelete bool
	Internal   bool
	Args       amqp.Table
}

type QueueConfig struct {
	Name       string
	Durable    bool
	AutoDelete bool
	Exclusive  bool
	Args       amqp.Table
}

type BindingConfig struct {
	QueueName    string
	ExchangeName string
	RoutingKey   string
	Args         amqp.Table
}

// EventsExchange is the exchange tracking events are published to.
const EventsExchange = "events.topic"

// EventPulseTopology is the single definition of EventPulse's broker
// topology, declared by every session of every EventPulse process.
func EventPulseTopology() TopologyConfig {
	return TopologyConfig{
		Exchanges: []ExchangeConfig{
			{Name: EventsExchange, Kind: amqp.ExchangeTopic, Durable: true},
		},
		Queues: []QueueConfig{
			{Name: "test-queue", Durable: true},
		},
		Bindings: []BindingConfig{
			{QueueName: "test-queue", ExchangeName: EventsExchange, RoutingKey: "event.#"},
		},
	}
}

var exchangeKinds = map[string]bool{
	amqp.ExchangeDirect:  true,
	amqp.ExchangeFanout:  true,
	amqp.ExchangeTopic:   true,
	amqp.ExchangeHeaders: true,
}

var queueTypes = map[string]bool{"classic": true, "quorum": true, "stream": true}

// Validate checks the topology without contacting RabbitMQ, reporting every
// problem it finds. It catches mistakes that would otherwise surface as a
// channel exception on every reconnect attempt.
func (t TopologyConfig) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	exchanges := map[string]bool{}
	for i, ex := range t.Exchanges {
		where := fmt.Sprintf("exchange %d (%q)", i, ex.Name)
		if err := checkName(ex.Name); err != nil {
			add("%s: %w", where, err)
		}
		if exchanges[ex.Name] {
			add("%s: declared more than once", where)
		}
		exchanges[ex.Name] = true
		if !exchangeKinds[ex.Kind] {
			add("%s: unsupported kind %q (want direct, fanout, topic, or headers)", where, ex.Kind)
		}
	}

	queues := map[string]bool{}
	for i, q := range t.Queues {
		where := fmt.Sprintf("queue %d (%q)", i, q.Name)
		if err := checkName(q.Name); err != nil {
			add("%s: %w", where, err)
		}
		if queues[q.Name] {
			add("%s: declared more than once", where)
		}
		queues[q.Name] = true

		// RabbitMQ 4 refuses transient non-exclusive queues by default
		// (deprecated feature transient_nonexcl_queues).
		if !q.Durable && !q.Exclusive {
			add("%s: must be durable or exclusive; RabbitMQ 4 rejects transient shared queues", where)
		}

		qtype := "classic"
		if v, ok := q.Args[amqp.QueueTypeArg]; ok {
			s, isString := v.(string)
			if !isString || !queueTypes[s] {
				add("%s: %s must be classic, quorum, or stream, got %v", where, amqp.QueueTypeArg, v)
			}
			qtype = s
		}
		if qtype == "quorum" || qtype == "stream" {
			if !q.Durable || q.Exclusive || q.AutoDelete {
				add("%s: %s queues must be durable, not exclusive, and not auto-delete", where, qtype)
			}
		}
	}

	bindings := map[string]bool{}
	for i, b := range t.Bindings {
		where := fmt.Sprintf("binding %d (%s -> %s %q)", i, b.ExchangeName, b.QueueName, b.RoutingKey)
		if !exchanges[b.ExchangeName] {
			add("%s: exchange %q is not declared in this topology", where, b.ExchangeName)
		}
		if !queues[b.QueueName] {
			add("%s: queue %q is not declared in this topology", where, b.QueueName)
		}
		if len(b.RoutingKey) > maxShortString {
			add("%s: routing key is longer than %d bytes", where, maxShortString)
		}
		// Bindings with arguments (headers exchanges) differ by their
		// arguments, so only argument-free bindings can be exact duplicates.
		if len(b.Args) == 0 {
			key := b.ExchangeName + "\x00" + b.QueueName + "\x00" + b.RoutingKey
			if bindings[key] {
				add("%s: declared more than once", where)
			}
			bindings[key] = true
		}
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("invalid topology: %w", err)
	}
	return nil
}

func checkName(name string) error {
	switch {
	case name == "":
		// Server-named entities change on every declaration, so they
		// cannot be part of a topology that is redeclared on reconnect.
		return errors.New("name is required")
	case len(name) > maxShortString:
		return fmt.Errorf("name is longer than %d bytes", maxShortString)
	case strings.HasPrefix(name, "amq."):
		return errors.New(`names starting with "amq." are reserved by RabbitMQ`)
	}
	return nil
}

// SetupTopology validates cfg, then declares exchanges, queues and bindings
// in that order. Any failure is returned; a declaration failure has usually
// closed ch as well.
func SetupTopology(ch *amqp.Channel, cfg TopologyConfig, logger *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}

	for _, ex := range cfg.Exchanges {
		if err := ch.ExchangeDeclare(ex.Name, ex.Kind, ex.Durable, ex.AutoDelete, ex.Internal, false, ex.Args); err != nil {
			return declareError("exchange", ex.Name, err)
		}
		logger.Debug("exchange declared", "name", ex.Name, "kind", ex.Kind)
	}

	for _, q := range cfg.Queues {
		if _, err := ch.QueueDeclare(q.Name, q.Durable, q.AutoDelete, q.Exclusive, false, q.Args); err != nil {
			return declareError("queue", q.Name, err)
		}
		logger.Debug("queue declared", "name", q.Name)
	}

	for _, b := range cfg.Bindings {
		if err := ch.QueueBind(b.QueueName, b.RoutingKey, b.ExchangeName, false, b.Args); err != nil {
			return fmt.Errorf("binding queue %s to exchange %s with key %q: %w", b.QueueName, b.ExchangeName, b.RoutingKey, err)
		}
		logger.Debug("queue bound", "queue", b.QueueName, "exchange", b.ExchangeName, "routing_key", b.RoutingKey)
	}

	logger.Debug("topology declared")
	return nil
}

// declareError explains PRECONDITION_FAILED, the most common and most
// confusing declaration failure.
func declareError(kind, name string, err error) error {
	var amqpErr *amqp.Error
	if errors.As(err, &amqpErr) && amqpErr.Code == amqp.PreconditionFailed {
		return fmt.Errorf("declaring %s %s: an existing %s with this name has different properties; "+
			"RabbitMQ will not change it in place. Delete it (in development: make rabbit-reset) "+
			"or use a new name: %w", kind, name, kind, err)
	}
	return fmt.Errorf("declaring %s %s: %w", kind, name, err)
}

// TeardownTopology deletes cfg's queues and exchanges, which also removes
// their bindings. It is for tests and development tooling only: durable
// topology is shared and must never be deleted because one process exits.
// It attempts every deletion and returns all failures.
func TeardownTopology(ch *amqp.Channel, cfg TopologyConfig, logger *slog.Logger) error {
	var errs []error
	for _, q := range cfg.Queues {
		if _, err := ch.QueueDelete(q.Name, false, false, false); err != nil {
			errs = append(errs, fmt.Errorf("deleting queue %s: %w", q.Name, err))
		}
	}
	for _, ex := range cfg.Exchanges {
		if err := ch.ExchangeDelete(ex.Name, false, false); err != nil {
			errs = append(errs, fmt.Errorf("deleting exchange %s: %w", ex.Name, err))
		}
	}
	logger.Debug("topology torn down", "errors", len(errs))
	return errors.Join(errs...)
}
