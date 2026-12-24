/*
 * Copyright (c) 2021 VMware, Inc.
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

// Package worker
package worker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// errConsumerNotReady is returned by fetchConsumerARN while the consumer isn't
// ACTIVE, as is expected just after this or another worker registered it.
var errConsumerNotReady = errors.New("enhanced fan-out consumer is not ready yet")

// fetchConsumerARNWithRetry tries to fetch consumer ARN. Retries 10 times with exponential backoff in case of an error.
// An error that won't pass, such as missing permissions or a stream that doesn't exist, is returned at once, and so is
// that of ctx once it is cancelled.
func (w *Worker) fetchConsumerARNWithRetry(ctx context.Context) (string, error) {
	for retry := 0; ; retry++ {
		consumerARN, err := w.fetchConsumerARN(ctx)
		if err == nil {
			return consumerARN, nil
		}
		if ctx.Err() != nil {
			return "", fmt.Errorf("%w, last error: %w", ctx.Err(), err)
		}
		if !errors.Is(err, errConsumerNotReady) && !isRetryableKinesisError(err) {
			return "", err
		}
		if retry < 10 {
			sleepDuration := time.Duration(math.Exp2(float64(retry))*100) * time.Millisecond
			if errors.Is(err, errConsumerNotReady) {
				w.kclConfig.Logger.Infof("Waiting for the consumer ARN: %v, retrying after: %s", err, sleepDuration)
			} else {
				w.kclConfig.Logger.Errorf("Could not get consumer ARN: %v, retrying after: %s", err, sleepDuration)
			}
			if !sleep(ctx, sleepDuration) {
				return "", fmt.Errorf("%w, last error: %w", ctx.Err(), err)
			}
			continue
		}
		return consumerARN, err
	}
}

// fetchConsumerARN gets enhanced fan-out consumerARN.
// Registers enhanced fan-out consumer if the consumer is not found
func (w *Worker) fetchConsumerARN(ctx context.Context) (string, error) {
	log := w.kclConfig.Logger
	log.Debugf("Fetching stream consumer ARN")

	streamName, streamARN := streamIdentifier(w.kclConfig, w.kclConfig.StreamName)
	if streamARN == nil {
		// DescribeStreamSummary would do, but it needs an IAM permission of its
		// own, which the policies of existing applications may not grant.
		streamDescription, err := w.kc.DescribeStream(ctx, &kinesis.DescribeStreamInput{
			StreamName: streamName,
		})
		if err != nil {
			log.Errorf("Could not describe stream: %v", err)
			return "", err
		}
		streamARN = streamDescription.StreamDescription.StreamARN
	}

	streamConsumerDescription, err := w.kc.DescribeStreamConsumer(ctx, &kinesis.DescribeStreamConsumerInput{
		ConsumerName: &w.kclConfig.EnhancedFanOutConsumerName,
		StreamARN:    streamARN,
	})

	if err == nil {
		log.Infof("Enhanced fan-out consumer found, consumer status: %s", streamConsumerDescription.ConsumerDescription.ConsumerStatus)
		if streamConsumerDescription.ConsumerDescription.ConsumerStatus != types.ConsumerStatusActive {
			return "", fmt.Errorf("%w, current status: %s", errConsumerNotReady, streamConsumerDescription.ConsumerDescription.ConsumerStatus)
		}
		return *streamConsumerDescription.ConsumerDescription.ConsumerARN, nil
	}

	//aws-sdk-go-v2 https://github.com/aws/aws-sdk-go-v2/blob/main/CHANGELOG.md#error-handling
	var notFoundErr *types.ResourceNotFoundException
	if errors.As(err, &notFoundErr) {
		log.Infof("Enhanced fan-out consumer not found, registering new consumer with name: %s", w.kclConfig.EnhancedFanOutConsumerName)
		out, err := w.kc.RegisterStreamConsumer(ctx, &kinesis.RegisterStreamConsumerInput{
			ConsumerName: &w.kclConfig.EnhancedFanOutConsumerName,
			StreamARN:    streamARN,
		})
		var inUseErr *types.ResourceInUseException
		if errors.As(err, &inUseErr) {
			// Another worker registered it since it was described, or the
			// stream itself isn't active yet. The retry finds out.
			return "", fmt.Errorf("%w, registration refused for now: %w", errConsumerNotReady, err)
		}
		if err != nil {
			log.Errorf("Could not register enhanced fan-out consumer: %v", err)
			return "", err
		}
		if out.Consumer.ConsumerStatus != types.ConsumerStatusActive {
			return "", fmt.Errorf("%w, current status: %s", errConsumerNotReady, out.Consumer.ConsumerStatus)
		}
		return *out.Consumer.ConsumerARN, nil
	}

	log.Errorf("Could not describe stream consumer: %v", err) //%w should we unwrap the underlying error?

	return "", err
}
