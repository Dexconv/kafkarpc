# kafkarpc

[![Go Reference](https://pkg.go.dev/badge/github.com/yourname/kafkarpc.svg)](https://pkg.go.dev/github.com/yourname/kafkarpc)
[![Go Report Card](https://goreportcard.com/badge/github.com/yourname/kafkarpc)](https://goreportcard.com/report/github.com/yourname/kafkarpc)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> RPC-style request/response over Apache Kafka, implemented in Go.

`kafkarpc` is a lightweight, production-ready library for building RPC-like services on top of Kafka.  
It provides a familiar **request/response abstraction** while retaining Kafka’s scalability and resilience.  

Perfect for teams that:
- already use Kafka but need synchronous communication between services
- want to interoperate with other ecosystems (e.g., TypeScript + `kafkajs` RPC style)
- need **correlation IDs, reply partitions, middleware, and structured logging** out of the box

---

## ✨ Features

- **RPC abstraction**: build services with `func(ctx, Req, Meta) (Resp, error)` signatures  
- **Request/Reply handling**: per-topic reply configuration (`ReplyRequired` / `NoReply`)  
- **Headers support**: correlation ID, reply partition, and custom headers  
- **Reply topic derivation**: flexible `ReplyTopicFn` (e.g., `user.create` → `user.create.reply`)  
- **Pluggable codecs**: JSON by default, easy to swap with Protobuf/Avro/etc.  
- **Graceful shutdown**: worker pool, panic recovery, context propagation, and timeouts  
- **Force latest offsets**: optionally skip stale backlog on rebalance/startup  
- **Middleware**: intercept requests for logging, tracing, metrics etc.
- **Interoperability**: tested with TypeScript `kafkajs` + NestJS patterns  

---

## 📦 Installation

```bash
go get github.com/dexconv/kafkarpc
```

## 🚀 Quick Start
Create a Kafka RPC server that listens on user.create and replies on user.create.reply:
```GO
package main

import (
    "context"
    "log"

    "github.com/yourname/kafkarpc"
)

type CreateUserRequest struct {
    Name string `json:"name"`
    Age  int    `json:"age"`
}

type CreateUserResponse struct {
    ID string `json:"id"`
}

func main() {
    cfg := kafkarpc.DefaultConfig()
    cfg.Logger = kafkarpc.StdLogger{Debug: true}

    srv, err := kafkarpc.NewServer(cfg)
    if err != nil {
        log.Fatal(err)
    }
    defer srv.Close()

	if err := srv.Register("user.create", ExampleHandler, &kafkarpc.TopicOptions{Mode: kafkarpc.ReplyRequired}); err != nil {
		log.Fatal(err)
	}
	if err := srv.Register("audit.log", ExampleHandler, &kafkarpc.TopicOptions{Mode: kafkarpc.NoReply}); err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := srv.Start(ctx); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func ExampleHandler(ctx context.Context, req ExampleReq, meta ExampleMeta) (ExampleResp, error) {
	if req.Name == "" {
		return ExampleResp{}, errors.New("name required")
	}
	return ExampleResp{ID: "user_" + strings.ToLower(req.Name)}, nil
}
```

## ⚙️ Configuration Highlights
- ForceLatest – start from the latest offsets on rebalance
- Headers – rename keys (kafka_correlationId, kafka_replyPartition, etc.)
- ReplyTopicFn – customize how reply topic is derived
- ReplyHeadersFn – inject headers on replies (interop with other services)
- TopicOptions.Mode – ReplyRequired or NoReply (fire-and-forget)
- Adapter – customize how the the message reaches your methods
- Codec – change to fit your messages structure
- KafkaVersion – change to fit your environment if needed

## 🔌 Middleware
You can inject middleware to add:

- Authentication
- Logging
- Metrics (Prometheus, StatsD)
- Tracing (OpenTelemetry, Jaeger)
- Request pre-processing

## 🔒 Production Notes

- Always set a reasonable timeout on request handling
- Use a dedicated consumer group per service
- Monitor with Kafka lag exporters or Prometheus metrics
- Use ForceLatest=true if you don’t want stale backlog processing in a sync environment

## 🤝 Contributing

Contributions are welcome!

- Open issues for bugs, features, or questions
- PRs should follow Go conventions
- Run go fmt ./... before submitting

## 📄 License

MIT © 2025 [dexconv](https://github.com/dexconv)