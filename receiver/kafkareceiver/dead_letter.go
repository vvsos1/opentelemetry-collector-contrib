// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package kafkareceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver"

import (
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Headers added to records produced to the dead-letter topic.
const (
	deadLetterHeaderSourceTopic     = "otel.dlq.source.topic"
	deadLetterHeaderSourcePartition = "otel.dlq.source.partition"
	deadLetterHeaderSourceOffset    = "otel.dlq.source.offset"
	deadLetterHeaderSourceTimestamp = "otel.dlq.source.timestamp"
	deadLetterHeaderError           = "otel.dlq.error"

	// deadLetterMaxErrorBytes caps the error header so a long error message
	// cannot push the record over the producer's max message size.
	deadLetterMaxErrorBytes = 1024
)

// newDeadLetterRecord returns a copy of record for topic with the same key,
// value, and headers, plus headers describing the source record and the
// failure. The timestamp is left unset so the broker assigns the produce time.
func newDeadLetterRecord(topic string, record *kgo.Record, cause error) *kgo.Record {
	errMsg := cause.Error()
	if len(errMsg) > deadLetterMaxErrorBytes {
		errMsg = strings.ToValidUTF8(errMsg[:deadLetterMaxErrorBytes], "")
	}
	headers := append(slices.Clip(record.Headers),
		kgo.RecordHeader{Key: deadLetterHeaderSourceTopic, Value: []byte(record.Topic)},
		kgo.RecordHeader{Key: deadLetterHeaderSourcePartition, Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
		kgo.RecordHeader{Key: deadLetterHeaderSourceOffset, Value: []byte(strconv.FormatInt(record.Offset, 10))},
		kgo.RecordHeader{Key: deadLetterHeaderSourceTimestamp, Value: []byte(strconv.FormatInt(record.Timestamp.UnixMilli(), 10))},
		kgo.RecordHeader{Key: deadLetterHeaderError, Value: []byte(errMsg)},
	)
	return &kgo.Record{Topic: topic, Key: record.Key, Value: record.Value, Headers: headers}
}
