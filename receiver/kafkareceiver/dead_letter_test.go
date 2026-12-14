// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package kafkareceiver

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/kafka/kafkatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver/internal/metadatatest"
)

func TestNewDeadLetterRecord(t *testing.T) {
	ts := time.UnixMilli(1700000000123)
	source := &kgo.Record{
		Topic:     "otlp_logs",
		Partition: 3,
		Offset:    42,
		Timestamp: ts,
		Key:       []byte("key"),
		Value:     []byte("value"),
		Headers:   []kgo.RecordHeader{{Key: "tenant", Value: []byte("a")}},
	}

	got := newDeadLetterRecord("otlp_logs.dlq", source, errors.New("rejected"))

	assert.Equal(t, "otlp_logs.dlq", got.Topic)
	assert.Equal(t, source.Key, got.Key)
	assert.Equal(t, source.Value, got.Value)
	assert.True(t, got.Timestamp.IsZero(), "the broker should assign the produce time")
	assert.Equal(t, []kgo.RecordHeader{
		{Key: "tenant", Value: []byte("a")},
		{Key: deadLetterHeaderSourceTopic, Value: []byte("otlp_logs")},
		{Key: deadLetterHeaderSourcePartition, Value: []byte("3")},
		{Key: deadLetterHeaderSourceOffset, Value: []byte("42")},
		{Key: deadLetterHeaderSourceTimestamp, Value: []byte("1700000000123")},
		{Key: deadLetterHeaderError, Value: []byte("rejected")},
	}, got.Headers)
	assert.Len(t, source.Headers, 1, "the source record must not be modified")

	// The error header is capped without splitting a multi-byte character.
	long := newDeadLetterRecord("dlq", source, errors.New("a"+strings.Repeat("é", deadLetterMaxErrorBytes)))
	errHeader := long.Headers[len(long.Headers)-1].Value
	assert.Len(t, errHeader, deadLetterMaxErrorBytes-1)
	assert.True(t, utf8.Valid(errHeader))
}

// TestHandleMessageDeadLetter checks which failures go to the dead-letter topic
// and that a failed produce leaves the record unmarked even with on_error.
func TestHandleMessageDeadLetter(t *testing.T) {
	attrs := attribute.NewSet(
		attribute.String("topic", "otlp_logs"),
		attribute.Int64("partition", 0),
	)
	permanent := consumererror.NewPermanent(errors.New("refused"))
	transient := errors.New("unavailable")
	mixed := errors.Join(permanent, transient)

	cases := []struct {
		name         string
		marking      MessageMarking
		dlqTopic     string
		err          error
		wantErr      bool
		deadLettered int64
		failed       int64
		dropped      int64
	}{
		{
			name:         "permanent failure is dead-lettered and marked",
			marking:      MessageMarking{After: true, OnPermanentErrorDeadLetter: true},
			err:          permanent,
			deadLettered: 1,
		},
		{
			name:    "mixed failure is not dead-lettered",
			marking: MessageMarking{After: true, OnPermanentErrorDeadLetter: true},
			err:     mixed,
			wantErr: true,
		},
		{
			name:    "retryable failure still follows on_error",
			marking: MessageMarking{After: true, OnError: true, OnPermanentErrorDeadLetter: true},
			err:     transient,
			dropped: 1,
		},
		{
			name:     "failed produce leaves the record unmarked despite on_error",
			marking:  MessageMarking{After: true, OnError: true, OnPermanentErrorDeadLetter: true},
			dlqTopic: "missing",
			err:      permanent,
			wantErr:  true,
			failed:   1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, clientConfig := kafkatest.NewCluster(t, kfake.SeedTopics(1, "otlp_logs", "otlp_logs.dlq"))
			set, tel, _ := mustNewSettings(t)
			cfg := createDefaultConfig().(*Config)
			cfg.ClientConfig = clientConfig
			cfg.MessageMarking = tc.marking
			cfg.ErrorBackOff.Enabled = false
			cfg.DeadLetter.Topic = tc.dlqTopic
			cfg.DeadLetter.Timeout = time.Second
			cfg.DeadLetter.Producer.AllowAutoTopicCreation = false

			c, err := newFranzKafkaConsumer(cfg, set, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { c.telemetryBuilder.Shutdown() })
			c.deadLetter, err = kgo.NewClient(
				kgo.SeedBrokers(clientConfig.Brokers...),
				kgo.RecordDeliveryTimeout(cfg.DeadLetter.Timeout),
			)
			require.NoError(t, err)
			t.Cleanup(c.deadLetter.Close)

			partition := &pc{
				ctx:       t.Context(),
				attrs:     attrs,
				logger:    set.Logger,
				telemetry: newPartitionTelemetry(c.telemetryBuilder, attrs),
			}
			c.consumeMessage = func(context.Context, *kgo.Record, attribute.Set, *partitionTelemetry) error {
				return tc.err
			}

			got := c.handleMessage(partition, &kgo.Record{Topic: "otlp_logs", Value: []byte("payload")})
			if tc.wantErr {
				require.Error(t, got)
				assert.False(t, isEntirelyPermanent(got), "the error must not pause the partition as permanent")
			} else {
				require.NoError(t, got)
			}

			assertCounter(t, tel, "otelcol_kafka_receiver_records_dead_lettered", attrs, tc.deadLettered,
				metadatatest.AssertEqualKafkaReceiverRecordsDeadLettered)
			assertCounter(t, tel, "otelcol_kafka_receiver_dead_letter_produce_failed", attrs, tc.failed,
				metadatatest.AssertEqualKafkaReceiverDeadLetterProduceFailed)
			assertCounter(t, tel, "otelcol_kafka_receiver_records_dropped", attrs, tc.dropped,
				metadatatest.AssertEqualKafkaReceiverRecordsDropped)
		})
	}
}

// TestDeadLetterKeepsPartitionMoving runs the consumer end to end: a record
// that fails permanently is produced to the dead-letter topic with its key,
// value and headers, and the next record on the partition is still consumed.
func TestDeadLetterKeepsPartitionMoving(t *testing.T) {
	topic := "otlp_logs"
	dlqTopic := topic + ".dlq"
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic, dlqTopic))
	cfg.ConsumerConfig.GroupID = t.Name()
	cfg.MessageMarking = MessageMarking{After: true, OnPermanentErrorDeadLetter: true}
	cfg.ErrorBackOff.Enabled = false

	var consumed atomic.Int64
	settings, _, _ := mustNewSettings(t)
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessageFunc, error) {
		return func(_ context.Context, r *kgo.Record, _ attribute.Set, _ *partitionTelemetry) error {
			consumed.Add(1)
			if string(r.Value) == "bad" {
				return consumererror.NewPermanent(errors.New("cannot unmarshal"))
			}
			return nil
		}, nil
	}

	c, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, c.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, c.Shutdown(context.Background())) }) //nolint:usetesting

	require.NoError(t, kafkaClient.ProduceSync(t.Context(),
		&kgo.Record{Topic: topic, Key: []byte("k"), Value: []byte("bad"), Headers: []kgo.RecordHeader{{Key: "tenant", Value: []byte("a")}}},
		&kgo.Record{Topic: topic, Value: []byte("good")},
	).FirstErr())

	require.Eventually(t, func() bool { return consumed.Load() == 2 }, 10*time.Second, 10*time.Millisecond,
		"the record after the failed one should be consumed")

	reader, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.ClientConfig.Brokers...),
		kgo.ConsumeTopics(dlqTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fetches := reader.PollRecords(ctx, 1)
	require.NoError(t, fetches.Err())
	records := fetches.Records()
	require.Len(t, records, 1)
	assert.Equal(t, []byte("k"), records[0].Key)
	assert.Equal(t, []byte("bad"), records[0].Value)
	headers := map[string]string{}
	for _, h := range records[0].Headers {
		headers[h.Key] = string(h.Value)
	}
	assert.Equal(t, "a", headers["tenant"])
	assert.Equal(t, topic, headers[deadLetterHeaderSourceTopic])
	assert.Equal(t, "0", headers[deadLetterHeaderSourceOffset])
	assert.Contains(t, headers[deadLetterHeaderError], "cannot unmarshal")
}

func assertCounter(
	t *testing.T,
	tel *componenttest.Telemetry,
	name string,
	attrs attribute.Set,
	want int64,
	assertFn func(*testing.T, *componenttest.Telemetry, []metricdata.DataPoint[int64], ...metricdatatest.Option),
) {
	t.Helper()
	if want == 0 {
		_, err := tel.GetMetric(name)
		require.Error(t, err, "%s should not be reported", name)
		return
	}
	assertFn(t, tel, []metricdata.DataPoint[int64]{{Attributes: attrs, Value: want}}, metricdatatest.IgnoreTimestamp())
}
