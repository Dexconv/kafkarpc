package kafkarpc

import (
	"context"
	"errors"
	"fmt"
	"reflect"
)

type HandlerAdapter interface {
	Validate(fn any) (reqType, metaType reflect.Type, handler Handler, err error)
}

type DefaultAdapter struct{}

func (a *DefaultAdapter) Validate(fn any) (reflect.Type, reflect.Type, Handler, error) {
	v := reflect.ValueOf(fn)
	t := v.Type()
	if t.Kind() != reflect.Func {
		return nil, nil, nil, errors.New("handler must be a function")
	}
	if t.NumIn() != 3 || t.NumOut() != 2 {
		return nil, nil, nil, errors.New("signature must be: func(context.Context, Req, Meta) (Resp, error)")
	}

	// in0: context.Context
	ctxT := t.In(0)
	ctxIface := reflect.TypeOf((*context.Context)(nil)).Elem()
	if !ctxT.Implements(ctxIface) && ctxT != ctxIface {
		return nil, nil, nil, fmt.Errorf("first param must be context.Context, got %s", ctxT)
	}
	// in1: Req (struct)
	reqT := t.In(1)
	if reqT.Kind() != reflect.Struct {
		return nil, nil, nil, fmt.Errorf("second param must be struct (Req), got %s", reqT.Kind())
	}
	// in2: Meta (struct or map)
	metaT := t.In(2)
	if metaT.Kind() != reflect.Struct && metaT.Kind() != reflect.Map {
		return nil, nil, nil, fmt.Errorf("third param must be struct or map (Meta), got %s", metaT.Kind())
	}
	// out1: error
	errIface := reflect.TypeOf((*error)(nil)).Elem()
	if !t.Out(1).Implements(errIface) {
		return nil, nil, nil, errors.New("second return must be error")
	}

	h := func(ctx context.Context, req reflect.Value, meta reflect.Value) (any, error) {
		out := v.Call([]reflect.Value{reflect.ValueOf(ctx), req, meta})
		var err error
		if !out[1].IsNil() {
			err = out[1].Interface().(error)
		}
		return out[0].Interface(), err
	}
	return reqT, metaT, h, nil
}
