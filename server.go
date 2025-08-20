package kafkarpc

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type Server struct {
	cfg      Config
	reg      *Registry
	client   sarama.Client
	producer sarama.SyncProducer
	group    sarama.ConsumerGroup

	rootCtx    context.Context
	cancelRoot context.CancelFunc

	taskCh chan *task
	wg     sync.WaitGroup
}

type task struct {
	msg     *sarama.ConsumerMessage
	headers map[string]string
	entry   handlerEntry
	session sarama.ConsumerGroupSession
}

func NewServer(cfg Config, reg *Registry) (*Server, error) {
	if reg == nil {
		reg = NewRegistry()
	}
	if cfg.Logger == nil {
		cfg.Logger = StdLogger{Debug: false}
	}
	if cfg.Codec == nil {
		cfg.Codec = &DefaultJSONCodec{}
	}
	if cfg.Adapter == nil {
		cfg.Adapter = &DefaultAdapter{}
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 16
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 30 * time.Second
	}
	if cfg.ShutdownWait <= 0 {
		cfg.ShutdownWait = 5 * time.Second
	}
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("no brokers configured")
	}
	if cfg.KafkaVersion == nil {
		v := sarama.V2_1_0_0
		cfg.KafkaVersion = &v
	}

	kcfg := sarama.NewConfig()
	kcfg.Version = *cfg.KafkaVersion
	kcfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRange
	kcfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	kcfg.Producer.Return.Successes = true
	kcfg.Producer.RequiredAcks = sarama.WaitForLocal
	kcfg.Producer.Partitioner = sarama.NewManualPartitioner

	client, err := sarama.NewClient(cfg.Brokers, kcfg)
	if err != nil {
		return nil, fmt.Errorf("sarama client: %w", err)
	}
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("sync producer: %w", err)
	}
	group, err := sarama.NewConsumerGroupFromClient(cfg.GroupID, client)
	if err != nil {
		producer.Close()
		client.Close()
		return nil, fmt.Errorf("consumer group: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		cfg:        cfg,
		reg:        reg,
		client:     client,
		producer:   producer,
		group:      group,
		rootCtx:    ctx,
		cancelRoot: cancel,
		taskCh:     make(chan *task, cfg.Concurrency*10),
	}, nil
}

func (s *Server) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.cfg.Logger.Infof("starting %d workers", s.cfg.Concurrency)
	for i := 0; i < s.cfg.Concurrency; i++ {
		s.wg.Add(1)
		go s.worker(i)
	}

	h := &consumerHandler{srv: s}
	go func() {
		for {
			if err := s.group.Consume(ctx, s.reg.topics(), h); err != nil {
				s.cfg.Logger.Errorf("consumer error: %v", err)
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	<-ctx.Done()
	s.cfg.Logger.Infof("Start: context canceled, stopping")
	close(s.taskCh)

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		s.cfg.Logger.Infof("workers finished cleanly")
	case <-time.After(s.cfg.ShutdownWait):
		s.cfg.Logger.Warnf("shutdown wait elapsed (%s), forcing", s.cfg.ShutdownWait)
	}
	return nil
}

func (s *Server) Close() error {
	var errs []string
	if err := s.group.Close(); err != nil {
		errs = append(errs, fmt.Sprintf("group close: %v", err))
	}
	if err := s.producer.Close(); err != nil {
		errs = append(errs, fmt.Sprintf("producer close: %v", err))
	}
	if err := s.client.Close(); err != nil {
		errs = append(errs, fmt.Sprintf("client close: %v", err))
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func (s *Server) Register(topic string, fn any, opts *TopicOptions) error {
	var combined []Middleware
	combined = append(combined, s.cfg.Middleware...)
	if opts != nil && len(opts.Middleware) > 0 {
		combined = append(combined, opts.Middleware...)
	}
	return s.reg.Register(topic, fn, s.cfg.Adapter, combined, opts, s.cfg.Logger)
}

func (s *Server) enqueue(t *task) {
	select {
	case s.taskCh <- t:
		return
	default:
		select {
		case s.taskCh <- t:
			return
		case <-time.After(500 * time.Millisecond):
			s.cfg.Logger.Warnf("task queue full; dropping msg topic=%s partition=%d offset=%d", t.msg.Topic, t.msg.Partition, t.msg.Offset)
		}
	}
}

func (s *Server) worker(id int) {
	defer s.wg.Done()
	s.cfg.Logger.Infof("worker[%d] started", id)

	for t := range s.taskCh {
		corr := t.headers[s.cfg.Headers.CorrelationIDKey]
		timeout := s.cfg.RequestTimeout
		if v := t.headers[s.cfg.Headers.TimeoutKey]; v != "" {
			if ms, err := strconv.Atoi(v); err == nil && ms > 0 {
				timeout = time.Duration(ms) * time.Millisecond
			}
		}

		ctx, cancel := context.WithTimeout(s.rootCtx, timeout)
		resCh := make(chan struct {
			resp any
			err  error
		}, 1)

		go func() {
			defer func() {
				if r := recover(); r != nil {
					s.cfg.Logger.Errorf("panic in handler topic=%s: %v", t.msg.Topic, r)
					resCh <- struct {
						resp any
						err  error
					}{nil, fmt.Errorf("internal server error: panic in handler")}
				}
			}()

			reqVal, metaVal, decErr := s.cfg.Codec.DecodeRequest(t.msg.Value, t.entry.reqType, t.entry.metaType)
			if decErr != nil {
				resCh <- struct {
					resp any
					err  error
				}{nil, fmt.Errorf("decode failed: %w", decErr)}
				return
			}
			resp, err := t.entry.handler(ctx, reqVal, metaVal)
			resCh <- struct {
				resp any
				err  error
			}{resp, err}
		}()

		var resp any
		var hErr error
		select {
		case <-ctx.Done():
			hErr = ctx.Err()
		case r := <-resCh:
			resp, hErr = r.resp, r.err
		}
		cancel()

		if t.entry.options.Mode == ReplyRequired {
			bytes, encErr := s.cfg.Codec.EncodeResponse(resp, hErr, corr)
			if encErr != nil {
				s.cfg.Logger.Errorf("encode response failed topic=%s: %v", t.msg.Topic, encErr)
			}

			pm := &sarama.ProducerMessage{
				Topic:   s.replyTopicFor(t),
				Value:   sarama.ByteEncoder(bytes),
				Headers: s.replyHeadersFor(t, corr),
			}
			if rp := t.headers[s.cfg.Headers.ReplyPartitionKey]; rp != "" {
				if n, err := strconv.Atoi(rp); err == nil {
					pm.Partition = int32(n)
				}
			}

			if partition, offset, perr := s.producer.SendMessage(pm); perr != nil {
				s.cfg.Logger.Errorf("worker[%d] send response failed topic=%s corr=%s: %v", id, pm.Topic, corr, perr)
			} else {
				s.cfg.Logger.Debugf("worker[%d] sent response topic=%s partition=%d offset=%d corr=%s", id, pm.Topic, partition, offset, corr)
			}
		} else {
			if hErr != nil {
				s.cfg.Logger.Warnf("topic=%s no-reply handler error: %v", t.msg.Topic, hErr)
			}
		}

		t.session.MarkMessage(t.msg, "")
	}
	s.cfg.Logger.Infof("worker[%d] exiting", id)
}

func (s *Server) replyTopicFor(t *task) string {
	fn := s.cfg.ReplyTopicFn
	if t.entry.options.ReplyTopicFn != nil {
		fn = t.entry.options.ReplyTopicFn
	}
	return fn(t.msg.Topic, t.headers)
}

func (s *Server) replyHeadersFor(t *task, corr string) []sarama.RecordHeader {
	fn := s.cfg.ReplyHeadersFn
	if t.entry.options.ReplyHeadersFn != nil {
		fn = t.entry.options.ReplyHeadersFn
	}
	return fn(t.headers, corr)
}
