// Package natsutil holds shared JetStream connection and stream/consumer
// setup used by both the capture and apply sides.
package natsutil

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/PouletteMC/surfeed/internal/config"
)

// Connect dials NATS and returns both the low-level connection (kept open
// for reconnect handling / metrics) and a JetStream context. Disconnects,
// reconnects, and permanent closure are logged loudly — leaf/hub network
// outages are an expected, ordinary occurrence in this architecture and
// operators need them visible, not swallowed.
func Connect(cfg config.NATSConn, name string, log *slog.Logger) (*nats.Conn, jetstream.JetStream, error) {
	opts := []nats.Option{
		nats.Name(name),
		nats.MaxReconnects(-1), // reconnect forever; leaf/hub outages are expected, not fatal
		nats.ReconnectWait(2 * time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Warn("nats disconnected", "error", err)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Warn("nats reconnected", "url", nc.ConnectedUrl())
		}),
		nats.ClosedHandler(func(*nats.Conn) {
			log.Error("nats connection permanently closed")
		}),
	}
	if cfg.CredsFile != "" {
		opts = append(opts, nats.UserCredentials(cfg.CredsFile))
	}
	if cfg.TLSCACert != "" {
		opts = append(opts, nats.RootCAs(cfg.TLSCACert))
	}
	if cfg.TLSCert != "" && cfg.TLSKey != "" {
		opts = append(opts, nats.ClientCert(cfg.TLSCert, cfg.TLSKey))
	}

	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("natsutil: connecting to %s: %w", cfg.URL, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("natsutil: creating jetstream context: %w", err)
	}
	return nc, js, nil
}

// EnsureStream creates the replication stream if it doesn't exist yet. If
// it already exists, it's returned as-is rather than updated in place —
// deliberately, because in a leaf-node deployment a replica's stream by
// this name is expected to be a pre-provisioned *mirror* of the hub's
// stream (see deploy/nats), and blindly reconciling its config here would
// silently strip the mirror and turn it into an ordinary empty stream.
// File storage with no age/size limit is the default for a freshly created
// stream: JetStream is the durable buffer replicas drain from, so pruning
// it independently of what replicas have consumed would defeat the point.
func EnsureStream(ctx context.Context, js jetstream.JetStream, streamName string, subjectPrefix string) (jetstream.Stream, error) {
	if stream, err := js.Stream(ctx, streamName); err == nil {
		return stream, nil
	} else if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, fmt.Errorf("natsutil: looking up stream %s: %w", streamName, err)
	}

	cfg := jetstream.StreamConfig{
		Name:      streamName,
		Subjects:  []string{subjectPrefix + ".>"},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy,
		Discard:   jetstream.DiscardOld,
	}
	stream, err := js.CreateStream(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("natsutil: creating stream %s: %w", streamName, err)
	}
	return stream, nil
}

// EnsureConsumer creates (or reuses) a durable pull consumer for a replica.
// AckExplicit + no per-message delivery limit reordering: consumers deliver
// in stream order, which apply relies on for versionstamp ordering.
func EnsureConsumer(ctx context.Context, stream jetstream.Stream, durableName string) (jetstream.Consumer, error) {
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       durableName,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		MaxAckPending: 1, // one in-flight message: apply must not ack out of versionstamp order
	})
	if err != nil {
		return nil, fmt.Errorf("natsutil: ensuring consumer %s: %w", durableName, err)
	}
	return cons, nil
}

// LastMsgOnSubject returns the most recent message published to subject
// within stream, or ok=false if none exists yet.
func LastMsgOnSubject(ctx context.Context, js jetstream.JetStream, streamName, subject string) (raw []byte, ok bool, err error) {
	stream, err := js.Stream(ctx, streamName)
	if err != nil {
		return nil, false, fmt.Errorf("natsutil: looking up stream %s: %w", streamName, err)
	}
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("natsutil: fetching last message on %s: %w", subject, err)
	}
	return msg.Data, true, nil
}
