package worker

import (
	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/ODudek/go-kcl/clientlibrary/config"
)

// streamIdentifier returns what identifies the stream in a request to Kinesis:
// its ARN when one is configured, or else its name. The other one is nil. A
// name alone means a stream of the caller's own account.
func streamIdentifier(kclConfig *config.KinesisClientLibConfiguration, streamName string) (name, arn *string) {
	if kclConfig.StreamARN != "" {
		return nil, aws.String(kclConfig.StreamARN)
	}
	return aws.String(streamName), nil
}
