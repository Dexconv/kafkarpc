package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	kafkarpc "github.com/dexconv/kafkarpc"
)

type ExampleReq struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}
type ExampleMeta struct {
	TraceID string `json:"traceId"`
}
type ExampleResp struct {
	ID string `json:"id"`
}

func ExampleHandler(ctx context.Context, req ExampleReq, meta ExampleMeta) (ExampleResp, error) {
	if req.Name == "" {
		return ExampleResp{}, errors.New("name required")
	}
	return ExampleResp{ID: "user_" + strings.ToLower(req.Name)}, nil
}

func main() {
	cfg := kafkarpc.DefaultConfig()
	if b := os.Getenv("BROKERS"); b != "" {
		cfg.Brokers = strings.Split(b, ",")
	}
	if gid := os.Getenv("GROUP_ID"); gid != "" {
		cfg.GroupID = gid
	}
	cfg.ForceLatest = true
	cfg.Logger = kafkarpc.StdLogger{Debug: true}

	srv, err := kafkarpc.NewServer(cfg, nil)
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
