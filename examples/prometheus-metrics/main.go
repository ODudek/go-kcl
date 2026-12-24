package main

import (
	"context"
	"fmt"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/aws"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ODudek/go-kcl/clientlibrary/awsclients"
	dynamochk "github.com/ODudek/go-kcl/clientlibrary/checkpoint/dynamodb"
	cfg "github.com/ODudek/go-kcl/clientlibrary/config"
	kc "github.com/ODudek/go-kcl/clientlibrary/interfaces"
	prommetrics "github.com/ODudek/go-kcl/clientlibrary/metrics/prometheus"
	wk "github.com/ODudek/go-kcl/clientlibrary/worker"
	"github.com/ODudek/go-kcl/logger"
)

func main() {
	log := logger.GetDefaultLogger()

	// Cancelled by SIGINT and SIGTERM, which stops the worker gracefully
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 1. Configure KCL
	kclConfig := cfg.NewKinesisClientLibConfig(
		"my-app",
		"my-stream",
		"us-east-1",
		"worker-1",
	).
		WithInitialPositionInStream(cfg.LATEST).
		WithMaxRecords(100).
		WithLogger(log)

	// -----------------------------------------------------------------
	// Option A: Standalone mode (backward-compatible)
	//
	// KCL starts its own HTTP server on :2112 and registers metrics on
	// the global Prometheus registry.
	// -----------------------------------------------------------------
	_ = prommetrics.NewMonitoringService(":2112", "us-east-1", log)

	// -----------------------------------------------------------------
	// Option B: External registry
	//
	// When your application already exposes a Prometheus /metrics
	// endpoint, pass your own registry so KCL does not start a second
	// HTTP server.
	// -----------------------------------------------------------------
	registry := prom.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector())

	metricsService := prommetrics.NewMonitoringServiceWithOptions(
		prommetrics.WithRegistry(registry),
		prommetrics.WithRegion("us-east-1"),
		prommetrics.WithLogger(log),
	)

	// Attach the monitoring service to the worker config
	kclConfig.WithMonitoringService(metricsService)

	// Build the AWS clients from the SDK's default credential chain
	kinesisClient, err := awsclients.NewKinesisClient(ctx, kclConfig)
	if err != nil {
		log.Fatalf("Failed to create Kinesis client: %v", err)
	}
	dynamoClient, err := awsclients.NewDynamoDBClient(ctx, kclConfig)
	if err != nil {
		log.Fatalf("Failed to create DynamoDB client: %v", err)
	}

	// Build the worker
	worker := wk.NewWorker(&processorFactory{}, kclConfig).
		WithKinesis(kinesisClient).
		WithCheckpointer(dynamochk.NewDynamoCheckpoint(kclConfig).WithDynamoDB(dynamoClient))

	// Expose the external registry through the application's own HTTP server
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	go func() {
		log.Infof("Serving Prometheus metrics on :2112")
		if err := http.ListenAndServe(":2112", mux); err != nil {
			log.Errorf("Metrics server error: %v", err)
		}
	}()

	// Consume until ctx is cancelled. The shutdown then waits for the batches in
	// progress for up to ShutdownGraceMillis (20 s by default).
	if err := worker.Run(ctx); err != nil {
		log.Fatalf("Worker failed: %v", err)
	}
	log.Infof("Worker stopped")
}

// --- Record Processor ---

type processorFactory struct{}

func (f *processorFactory) CreateProcessor() kc.IRecordProcessor {
	return &recordProcessor{}
}

type recordProcessor struct{}

func (p *recordProcessor) Initialize(input *kc.InitializationInput) {
	fmt.Printf("[init] ShardId: %s\n", input.ShardId)
}

func (p *recordProcessor) ProcessRecords(input *kc.ProcessRecordsInput) error {
	if len(input.Records) == 0 {
		return nil
	}

	for _, r := range input.Records {
		fmt.Printf("[record] PartitionKey=%s Data=%s\n",
			aws.ToString(r.PartitionKey), string(r.Data))
	}

	lastSeq := input.Records[len(input.Records)-1].SequenceNumber
	if err := input.Checkpointer.Checkpoint(lastSeq); err != nil {
		fmt.Printf("[error] checkpoint failed: %v\n", err)
	}
	return nil
}

func (p *recordProcessor) Shutdown(input *kc.ShutdownInput) {
	fmt.Printf("[shutdown] Reason: %s\n",
		aws.ToString(kc.ShutdownReasonMessage(input.ShutdownReason)))

	if input.ShutdownReason == kc.TERMINATE {
		_ = input.Checkpointer.Checkpoint(nil)
	}
}
