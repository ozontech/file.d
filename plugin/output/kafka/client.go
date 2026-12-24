package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/xoauth"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

type KafkaClient interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Close()
}

func NewClient(ctx context.Context, c *Config, l *zap.Logger, tokenSource xoauth.TokenSource) (*kgo.Client, error) {
	opts := cfg.GetKafkaClientOptions(c, l, tokenSource)
	opts = append(opts, []kgo.Opt{
		kgo.DefaultProduceTopic(c.DefaultTopic),
		kgo.MaxBufferedRecords(c.BatchSize_),
		kgo.ProducerBatchMaxBytes(int32(c.MaxMessageBytes_)),
		kgo.ProducerLinger(1 * time.Millisecond),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordRetries(1),
	}...)

	switch c.Compression {
	case "none":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.NoCompression()))
	case "gzip":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	case "snappy":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.SnappyCompression()))
	case "lz4":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.Lz4Compression()))
	case "zstd":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.ZstdCompression()))
	}

	switch c.Ack {
	case "no":
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	case "leader":
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	case "all-isr":
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("can't create kafka client: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	err = client.Ping(pingCtx)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("can't connect to kafka: %w", err)
	}

	return client, nil
}
