/*
 * Copyright (c) 2018 VMware, Inc.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of this software and
 * associated documentation files (the "Software"), to deal in the Software without restriction, including
 * without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is furnished to do
 * so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial
 * portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT
 * NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
 * WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE
 * SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */
package config

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/ODudek/go-kcl/logger"
)

func TestConfig(t *testing.T) {
	kclConfig := NewKinesisClientLibConfig("appName", "StreamName", "us-west-2", "workerId").
		WithFailoverTimeMillis(500).
		WithMaxRecords(100).
		WithInitialPositionInStream(TRIM_HORIZON).
		WithIdleTimeBetweenReadsInMillis(20).
		WithCallProcessRecordsEvenForEmptyRecordList(true).
		WithEnhancedFanOutConsumerName("fan-out-consumer")

	assert.Equal(t, "appName", kclConfig.ApplicationName)
	assert.Equal(t, 500, kclConfig.FailoverTimeMillis)

	assert.True(t, kclConfig.EnableEnhancedFanOutConsumer)
	assert.Equal(t, "fan-out-consumer", kclConfig.EnhancedFanOutConsumerName)

	assert.Equal(t, false, kclConfig.EnableLeaseStealing)
	assert.Equal(t, 5000, kclConfig.LeaseStealingIntervalMillis)
	assert.Equal(t, 2000, kclConfig.LeaseAcquisitionIntervalMillis)

	contextLogger := kclConfig.Logger.WithFields(logger.Fields{"key1": "value1"})
	contextLogger.Debugf("Starting with default logger")
	contextLogger.Infof("Default logger is awesome")
}

func TestConfigLeaseStealing(t *testing.T) {
	kclConfig := NewKinesisClientLibConfig("appName", "StreamName", "us-west-2", "workerId").
		WithFailoverTimeMillis(500).
		WithMaxRecords(100).
		WithInitialPositionInStream(TRIM_HORIZON).
		WithIdleTimeBetweenReadsInMillis(20).
		WithCallProcessRecordsEvenForEmptyRecordList(true).
		WithLeaseStealing(true).
		WithLeaseStealingIntervalMillis(10000)

	assert.Equal(t, "appName", kclConfig.ApplicationName)
	assert.Equal(t, 500, kclConfig.FailoverTimeMillis)
	assert.Equal(t, true, kclConfig.EnableLeaseStealing)
	assert.Equal(t, 10000, kclConfig.LeaseStealingIntervalMillis)

	contextLogger := kclConfig.Logger.WithFields(logger.Fields{"key1": "value1"})
	contextLogger.Debugf("Starting with default logger")
	contextLogger.Infof("Default logger is awesome")
}

func TestConfigDefaultEnhancedFanOutConsumerName(t *testing.T) {
	kclConfig := NewKinesisClientLibConfig("appName", "StreamName", "us-west-2", "workerId")

	assert.Equal(t, "appName", kclConfig.ApplicationName)
	assert.False(t, kclConfig.EnableEnhancedFanOutConsumer)
	assert.Equal(t, "appName", kclConfig.EnhancedFanOutConsumerName)
}

func TestEmptyEnhancedFanOutConsumerName(t *testing.T) {
	assert.PanicsWithValue(t, "Non-empty value expected for EnhancedFanOutConsumerName, actual: ", func() {
		NewKinesisClientLibConfig("app", "stream", "us-west-2", "worker").WithEnhancedFanOutConsumerName("")
	})
}

func TestConfigWithEnhancedFanOutConsumerARN(t *testing.T) {
	kclConfig := NewKinesisClientLibConfig("app", "stream", "us-west-2", "worker").
		WithEnhancedFanOutConsumerARN("consumer:arn")

	assert.True(t, kclConfig.EnableEnhancedFanOutConsumer)
	assert.Equal(t, "consumer:arn", kclConfig.EnhancedFanOutConsumerARN)
}

func TestEmptyEnhancedFanOutConsumerARN(t *testing.T) {
	assert.PanicsWithValue(t, "Non-empty value expected for EnhancedFanOutConsumerARN, actual: ", func() {
		NewKinesisClientLibConfig("app", "stream", "us-west-2", "worker").WithEnhancedFanOutConsumerARN("")
	})
}

func TestWithMaxLeasesToStealAtOneTime(t *testing.T) {
	kclConfig := NewKinesisClientLibConfig("appName", "StreamName", "us-west-2", "workerId")
	assert.Equal(t, 0, kclConfig.MaxLeasesToStealAtOneTime, "default: no cap beyond the share")

	assert.Equal(t, 3, kclConfig.WithMaxLeasesToStealAtOneTime(3).MaxLeasesToStealAtOneTime)
	assert.Equal(t, 0, kclConfig.WithMaxLeasesToStealAtOneTime(0).MaxLeasesToStealAtOneTime, "0 is valid")
	assert.Panics(t, func() { kclConfig.WithMaxLeasesToStealAtOneTime(-1) })
}

func TestWithStreamARN(t *testing.T) {
	for _, tc := range []struct{ arn, region, stream string }{
		{"arn:aws:kinesis:us-west-2:123456789012:stream/orders", "us-west-2", "orders"},
		{"arn:aws-cn:kinesis:cn-north-1:123456789012:stream/orders", "cn-north-1", "orders"},
		{"arn:aws-us-gov:kinesis:us-gov-west-1:123456789012:stream/orders", "us-gov-west-1", "orders"},
		{"arn:aws-iso-b:kinesis:us-isob-east-1:123456789012:stream/orders", "us-isob-east-1", "orders"},
		{"arn:aws:kinesis:us-west-2:000000000000:stream/Orders_v1.2-eu", "us-west-2", "Orders_v1.2-eu"},
	} {
		t.Run(tc.arn, func(t *testing.T) {
			kclConfig := NewKinesisClientLibConfig("app", tc.stream, tc.region, "worker")
			assert.Empty(t, kclConfig.StreamARN, "the stream is identified by its name by default")

			assert.Same(t, kclConfig, kclConfig.WithStreamARN(tc.arn))
			assert.Equal(t, tc.arn, kclConfig.StreamARN)
			assert.Equal(t, tc.stream, kclConfig.StreamName)
		})
	}
}

func TestWithStreamARN_Rejected(t *testing.T) {
	const malformed = "StreamARN must be arn:<partition>:kinesis:<region>:<account>:stream/<name>, actual: "
	for name, tc := range map[string]struct{ arn, message string }{
		"empty":            {"", "Non-empty value expected for StreamARN, actual: "},
		"blank":            {" ", "Non-empty value expected for StreamARN, actual:  "},
		"stream name":      {"stream", malformed},
		"other partition":  {"arn:gcp:kinesis:us-west-2:123456789012:stream/stream", malformed},
		"other service":    {"arn:aws:firehose:us-west-2:123456789012:stream/stream", malformed},
		"no region":        {"arn:aws:kinesis::123456789012:stream/stream", malformed},
		"no account":       {"arn:aws:kinesis:us-west-2::stream/stream", malformed},
		"short account":    {"arn:aws:kinesis:us-west-2:12345678901:stream/stream", malformed},
		"long account":     {"arn:aws:kinesis:us-west-2:1234567890123:stream/stream", malformed},
		"other resource":   {"arn:aws:kinesis:us-west-2:123456789012:channel/stream", malformed},
		"no name":          {"arn:aws:kinesis:us-west-2:123456789012:stream/", malformed},
		"consumer ARN":     {"arn:aws:kinesis:us-west-2:123456789012:stream/stream/consumer/app:1", malformed},
		"trailing newline": {"arn:aws:kinesis:us-west-2:123456789012:stream/stream\n", malformed},
		"region mismatch": {"arn:aws:kinesis:eu-west-1:123456789012:stream/stream",
			"StreamARN must be in the configured region us-west-2, actual: "},
		"name mismatch": {"arn:aws:kinesis:us-west-2:123456789012:stream/other",
			"StreamARN must name the configured stream stream, actual: "},
	} {
		t.Run(name, func(t *testing.T) {
			kclConfig := NewKinesisClientLibConfig("app", "stream", "us-west-2", "worker")
			message := tc.message
			if !empty(tc.arn) {
				message += tc.arn
			}
			assert.PanicsWithValue(t, message, func() { kclConfig.WithStreamARN(tc.arn) })
			assert.Empty(t, kclConfig.StreamARN)
		})
	}
}

func TestConfigShutdownGrace(t *testing.T) {
	kclConfig := NewKinesisClientLibConfig("appName", "StreamName", "us-west-2", "workerId")
	assert.Equal(t, 20000, kclConfig.ShutdownGraceMillis)
	assert.Equal(t, 1500, kclConfig.WithShutdownGraceMillis(1500).ShutdownGraceMillis)
	assert.Zero(t, kclConfig.WithShutdownGraceMillis(0).ShutdownGraceMillis, "no limit")
	assert.Panics(t, func() { kclConfig.WithShutdownGraceMillis(-1) })
}
