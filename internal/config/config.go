package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config хранит настройки сервиса.
type Config struct {
	HttpAddr                string
	GrpcAddr                string
	LogLevel                string
	DatabaseURL             string
	PushGRPCAddr            string
	PushHTTPUrl             string
	BrokerBrokers           string
	TripEventsTopic         string
	TripCommandsTopic       string
	TripCommandsDLQTopic    string
	ConsumerGroup           string
	DatabaseMaxConns        int32
	DatabaseMinConns        int32
	PositionQueueSize       int32
	PositionWorkers         int32
	PositionScanBatchSize   int32
	DatabaseMaxConnLifetime time.Duration
	DatabaseConnectTimeout  time.Duration
	DatabaseQueryTimeout    time.Duration
	DatabaseIdempotencyTTL  time.Duration
	ShutdownTimeout         time.Duration
	HTTPReadHeaderTimeout   time.Duration
	HTTPReadTimeout         time.Duration
	HTTPWriteTimeout        time.Duration
	HTTPIdleTimeout         time.Duration
	PositionCheckInterval   time.Duration
	PositionStaleAfter      time.Duration
	PushRequestTimeout      time.Duration
}

// externalServicesConfig хранит настройки внешних сервисов, таких как push-сервис и брокер сообщений.
type externalServicesConfig struct {
	pushGRPCAddr    string
	brokerBrokers   string
	tripEventsTopic string
}

// commandConsumerConfig хранит настройки для потребителя команд поездок.
type commandConsumerConfig struct {
	topic    string
	dlqTopic string
	group    string
}

// LoadConfig загружает из .env конфигурацию и валидирует.
func LoadAndValidateConfig() (Config, error) {
	httpAddr := os.Getenv("HTTP_ADDR")
	if httpAddr == "" {
		return Config{}, fmt.Errorf("HTTP_ADDR is required")
	}

	grpcAddr := os.Getenv("GRPC_ADDR")
	if grpcAddr == "" {
		return Config{}, fmt.Errorf("GRPC_ADDR is required")
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		return Config{}, fmt.Errorf("LOG_LEVEL is required")
	}

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}

	pushURL := os.Getenv("PUSH_HTTP_URL")
	if pushURL == "" {
		return Config{}, fmt.Errorf("PUSH_HTTP_URL is required")
	}

	externalServices, err := loadExternalServicesConfig()
	if err != nil {
		return Config{}, err
	}
	commandConsumer, err := loadCommandConsumerConfig()
	if err != nil {
		return Config{}, err
	}

	databaseMaxConns, err := parseIntEnvVar("DATABASE_MAX_CONNS")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse int: %w", err)
	}

	databaseMinConns, err := parseIntEnvVar("DATABASE_MIN_CONNS")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse int: %w", err)
	}

	queueSize, err := parseIntEnvVar("POSITION_QUEUE_SIZE")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse int: %w", err)
	}

	workers, err := parseIntEnvVar("POSITION_WORKERS")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse int: %w", err)
	}

	scanBatchSize, err := parseIntEnvVar("POSITION_SCAN_BATCH_SIZE")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse int: %w", err)
	}

	databaseMaxConnsLifetime, err := parseDurationEnvVar("DATABASE_MAX_CONN_LIFETIME")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	databaseConnectTimeout, err := parseDurationEnvVar("DATABASE_CONNECT_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	databaseQueryTimeout, err := parseDurationEnvVar("DATABASE_QUERY_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	databaseIdempotencyTTL, err := parseDurationEnvVar("DATABASE_IDEMPOTENCY_TTL")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	shutdownTimeout, err := parseDurationEnvVar("SHUTDOWN_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	readHeaderTimeout, err := parseDurationEnvVar("HTTP_READ_HEADER_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	readTimeout, err := parseDurationEnvVar("HTTP_READ_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	writeTimeout, err := parseDurationEnvVar("HTTP_WRITE_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	idleTimeout, err := parseDurationEnvVar("HTTP_IDLE_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	positionCheckInterval, err := parseDurationEnvVar("POSITION_CHECK_INTERVAL")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	positionStaleAfter, err := parseDurationEnvVar("POSITION_STALE_AFTER")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	pushRequestTimeout, err := parseDurationEnvVar("PUSH_REQUEST_TIMEOUT")
	if err != nil {
		return Config{}, fmt.Errorf("invalid parse duration: %w", err)
	}

	cfg := Config{
		HttpAddr:                httpAddr,
		GrpcAddr:                grpcAddr,
		LogLevel:                logLevel,
		DatabaseURL:             databaseURL,
		PushGRPCAddr:            externalServices.pushGRPCAddr,
		PushHTTPUrl:             pushURL,
		BrokerBrokers:           externalServices.brokerBrokers,
		TripEventsTopic:         externalServices.tripEventsTopic,
		TripCommandsTopic:       commandConsumer.topic,
		TripCommandsDLQTopic:    commandConsumer.dlqTopic,
		ConsumerGroup:           commandConsumer.group,
		DatabaseMaxConns:        databaseMaxConns,
		DatabaseMinConns:        databaseMinConns,
		PositionQueueSize:       queueSize,
		PositionWorkers:         workers,
		PositionScanBatchSize:   scanBatchSize,
		DatabaseMaxConnLifetime: databaseMaxConnsLifetime,
		DatabaseConnectTimeout:  databaseConnectTimeout,
		DatabaseQueryTimeout:    databaseQueryTimeout,
		DatabaseIdempotencyTTL:  databaseIdempotencyTTL,
		ShutdownTimeout:         shutdownTimeout,
		HTTPReadHeaderTimeout:   readHeaderTimeout,
		HTTPReadTimeout:         readTimeout,
		HTTPWriteTimeout:        writeTimeout,
		HTTPIdleTimeout:         idleTimeout,
		PositionCheckInterval:   positionCheckInterval,
		PositionStaleAfter:      positionStaleAfter,
		PushRequestTimeout:      pushRequestTimeout,
	}

	if err := validateConfig(cfg); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func validateConfig(cfg Config) error {
	if cfg.DatabaseMaxConns <= 0 {
		return fmt.Errorf("DATABASE_MAX_CONNS must be greater than zero")
	}
	if cfg.DatabaseMinConns < 0 || cfg.DatabaseMinConns > cfg.DatabaseMaxConns {
		return fmt.Errorf("DATABASE_MIN_CONNS must be between zero and DATABASE_MAX_CONNS")
	}
	if cfg.PositionQueueSize <= 0 {
		return fmt.Errorf("POSITION_QUEUE_SIZE must be greater than zero")
	}
	if cfg.PositionWorkers <= 0 {
		return fmt.Errorf("POSITION_WORKERS must be greater than zero")
	}
	if cfg.PositionScanBatchSize <= 0 {
		return fmt.Errorf("POSITION_SCAN_BATCH_SIZE must be greater than zero")
	}

	for _, timeout := range []struct {
		name     string
		duration time.Duration
	}{
		{"DATABASE_MAX_CONN_LIFETIME", cfg.DatabaseMaxConnLifetime},
		{"DATABASE_CONNECT_TIMEOUT", cfg.DatabaseConnectTimeout},
		{"DATABASE_QUERY_TIMEOUT", cfg.DatabaseQueryTimeout},
		{"DATABASE_IDEMPOTENCY_TTL", cfg.DatabaseIdempotencyTTL},
		{"SHUTDOWN_TIMEOUT", cfg.ShutdownTimeout},
		{"HTTP_READ_HEADER_TIMEOUT", cfg.HTTPReadHeaderTimeout},
		{"HTTP_READ_TIMEOUT", cfg.HTTPReadTimeout},
		{"HTTP_WRITE_TIMEOUT", cfg.HTTPWriteTimeout},
		{"HTTP_IDLE_TIMEOUT", cfg.HTTPIdleTimeout},
		{"POSITION_CHECK_INTERVAL", cfg.PositionCheckInterval},
		{"POSITION_STALE_AFTER", cfg.PositionStaleAfter},
		{"PUSH_REQUEST_TIMEOUT", cfg.PushRequestTimeout},
	} {
		if timeout.duration <= 0 {
			return fmt.Errorf("%s must be greater than zero", timeout.name)
		}
	}
	return nil
}

// loadExternalServicesConfig загружает конфигурацию внешних сервисов из переменных окружения.
func loadExternalServicesConfig() (externalServicesConfig, error) {
	cfg := externalServicesConfig{
		pushGRPCAddr:    os.Getenv("PUSH_GRPC_ADDR"),
		brokerBrokers:   os.Getenv("BROKER_BROKERS"),
		tripEventsTopic: os.Getenv("TRIP_EVENTS_TOPIC"),
	}
	for _, required := range []struct {
		name  string
		value string
	}{
		{name: "PUSH_GRPC_ADDR", value: cfg.pushGRPCAddr},
		{name: "BROKER_BROKERS", value: cfg.brokerBrokers},
		{name: "TRIP_EVENTS_TOPIC", value: cfg.tripEventsTopic},
	} {
		if required.value == "" {
			return externalServicesConfig{}, fmt.Errorf("%s is required", required.name)
		}
	}
	return cfg, nil
}

// loadCommandConsumerConfig загружает конфигурацию потребителя команд поездок из переменных окружения.
func loadCommandConsumerConfig() (commandConsumerConfig, error) {
	cfg := commandConsumerConfig{
		topic:    os.Getenv("TRIP_COMMANDS_TOPIC"),
		dlqTopic: os.Getenv("TRIP_COMMANDS_DLQ_TOPIC"),
		group:    os.Getenv("CONSUMER_GROUP"),
	}
	for _, required := range []struct {
		name  string
		value string
	}{
		{name: "TRIP_COMMANDS_TOPIC", value: cfg.topic},
		{name: "TRIP_COMMANDS_DLQ_TOPIC", value: cfg.dlqTopic},
		{name: "CONSUMER_GROUP", value: cfg.group},
	} {
		if required.value == "" {
			return commandConsumerConfig{}, fmt.Errorf("%s is required", required.name)
		}
	}
	return cfg, nil
}

// parseDurationEnvVar парсит переменную окружения в time.Duration.
func parseDurationEnvVar(envVar string) (time.Duration, error) {
	durationStr := os.Getenv(envVar)
	if durationStr == "" {
		return 0, fmt.Errorf("%s is required", envVar)
	}

	duration, err := time.ParseDuration(durationStr)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", envVar, err)
	}

	return duration, nil
}

// parseIntEnvVar парсит переменную окружения в int32.
func parseIntEnvVar(envVar string) (int32, error) {
	intStr := os.Getenv(envVar)
	if intStr == "" {
		return 0, fmt.Errorf("%s is required", envVar)
	}

	intValue, err := strconv.ParseInt(intStr, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", envVar, err)
	}

	return int32(intValue), nil
}
