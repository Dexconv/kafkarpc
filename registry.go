package kafkarpc

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
)

type handlerEntry struct {
	fn       any
	reqType  reflect.Type
	metaType reflect.Type
	handler  Handler
	options  TopicOptions
}

type Registry struct {
	mu    sync.RWMutex
	items map[string]handlerEntry
}

func NewRegistry() *Registry { return &Registry{items: make(map[string]handlerEntry)} }

func (r *Registry) Register(topic string, fn any, adapter HandlerAdapter, mws []Middleware, opts *TopicOptions, logger Logger) error {
	if topic == "" {
		return errors.New("topic must be non-empty")
	}
	if fn == nil {
		return errors.New("handler function is nil")
	}
	if adapter == nil {
		return errors.New("handler adapter required")
	}

	reqT, metaT, baseHandler, err := adapter.Validate(fn)
	if err != nil {
		return fmt.Errorf("validate handler for topic %s: %w", topic, err)
	}

	wrapped := chain(baseHandler, mws...)
	entry := handlerEntry{fn: fn, reqType: reqT, metaType: metaT, handler: wrapped}
	if opts != nil {
		entry.options = *opts
	} else {
		entry.options = TopicOptions{Mode: ReplyRequired}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.items[topic]; exists {
		return fmt.Errorf("topic already registered: %s", topic)
	}
	r.items[topic] = entry
	if logger != nil {
		logger.Infof("registered handler for topic=%s mode=%v", topic, entry.options.Mode)
	}
	return nil
}

func (r *Registry) get(topic string) (handlerEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.items[topic]
	return e, ok
}

func (r *Registry) topics() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.items))
	for t := range r.items {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}
