package kafkarpc

import (
	"context"
	"fmt"
	"reflect"

	"github.com/go-playground/validator"
)

// Handler is the internal representation of an executable handler after adaptation.
// It accepts already-parsed request & metadata values (typed reflect.Value) and returns
// a typed response or an error. The adapter owns how to construct these values.
type Handler func(ctx context.Context, req reflect.Value, meta reflect.Value) (any, error)

type Middleware func(Handler) Handler

// chain applies middlewares around a final Handler.
func chain(h Handler, mws ...Middleware) Handler {
	// Apply in reverse (like HTTP middlewares)
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

func ValidatorMiddleware(v *validator.Validate, logger Logger) Middleware {
	if v == nil {
		v = validator.New()
	}
	return func(next Handler) Handler {
		return func(ctx context.Context, req reflect.Value, meta reflect.Value) (any, error) {
			if req.IsValid() && req.Kind() == reflect.Struct {
				if err := v.Struct(req.Interface()); err != nil {
					if logger != nil {
						logger.Warnf("validation failed: %v", err)
					}
					return nil, fmt.Errorf("validation error: %w", err)
				}
			}
			return next(ctx, req, meta)
		}
	}
}
