package kafkarpc

import (
	"time"

	"github.com/IBM/sarama"
)

type HeaderConfig struct {
	TimeoutKey        string // e.g. "kafka_timeoutMs"
	CorrelationIDKey  string // e.g. "kafka_correlationId"
	ReplyPartitionKey string // e.g. "kafka_replyPartition"
}

var DefaultHeaderConfig = HeaderConfig{
	TimeoutKey:        "kafka_timeoutMs",
	CorrelationIDKey:  "kafka_correlationId",
	ReplyPartitionKey: "kafka_replyPartition",
}

type ReplyTopicFunc func(requestTopic string, reqHeaders map[string]string) string
type ReplyHeadersFunc func(reqHeaders map[string]string, correlationID string) []sarama.RecordHeader

type TopicMode int

const (
	ReplyRequired TopicMode = iota
	NoReply
)

type TopicOptions struct {
	Mode           TopicMode
	ReplyTopicFn   ReplyTopicFunc
	ReplyHeadersFn ReplyHeadersFunc
	Middleware     []Middleware
}

var TopicWithReply = TopicOptions{
	Mode: ReplyRequired,
}

var TopicNoReply = TopicOptions{
	Mode: NoReply,
}

type Config struct {
	Brokers []string
	GroupID string

	Concurrency    int
	RequestTimeout time.Duration
	ShutdownWait   time.Duration

	ForceLatest bool

	Codec          EnvelopeCodec
	Adapter        HandlerAdapter
	Headers        HeaderConfig
	ReplyTopicFn   ReplyTopicFunc
	ReplyHeadersFn ReplyHeadersFunc

	Logger     Logger
	Middleware []Middleware

	KafkaVersion *sarama.KafkaVersion
}

func DefaultConfig() Config {
	v := sarama.V2_1_0_0
	return Config{
		Brokers:        []string{"localhost:9092"},
		GroupID:        "kafkarpc-service",
		Concurrency:    16,
		RequestTimeout: 30 * time.Second,
		ShutdownWait:   5 * time.Second,
		ForceLatest:    false,
		Codec:          &DefaultJSONCodec{},
		Adapter:        &DefaultAdapter{},
		Headers:        DefaultHeaderConfig,
		ReplyTopicFn:   func(reqTopic string, _ map[string]string) string { return reqTopic + ".reply" },
		ReplyHeadersFn: func(_ map[string]string, corr string) []sarama.RecordHeader {
			return []sarama.RecordHeader{{Key: []byte(DefaultHeaderConfig.CorrelationIDKey), Value: []byte(corr)}}
		},
		Logger:       StdLogger{Debug: false},
		KafkaVersion: &v,
	}
}
