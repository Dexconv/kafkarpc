package kafkarpc

import (
	"encoding/json"
	"fmt"
	"reflect"
)

type EnvelopeCodec interface {
	DecodeRequest(data []byte, reqType, metaType reflect.Type) (reflect.Value, reflect.Value, error)
	EncodeResponse(resp any, err error, correlationID string) ([]byte, error)
}

type DefaultJSONCodec struct {
	PayloadField  string // default: "payload"
	MetadataField string // default: "metadata"
}

func (c *DefaultJSONCodec) payloadName() string {
	if c != nil && c.PayloadField != "" {
		return c.PayloadField
	}
	return "payload"
}
func (c *DefaultJSONCodec) metaName() string {
	if c != nil && c.MetadataField != "" {
		return c.MetadataField
	}
	return "metadata"
}

func (c *DefaultJSONCodec) DecodeRequest(data []byte, reqType, metaType reflect.Type) (reflect.Value, reflect.Value, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return reflect.Value{}, reflect.Value{}, err
	}

	reqVal := reflect.New(reqType).Elem()
	metaVal := reflect.New(metaType).Elem()

	if b, ok := raw[c.payloadName()]; ok && len(b) > 0 {
		if err := json.Unmarshal(b, reqVal.Addr().Interface()); err != nil {
			return reflect.Value{}, reflect.Value{}, fmt.Errorf("payload unmarshal: %w", err)
		}
	}
	if b, ok := raw[c.metaName()]; ok && len(b) > 0 {
		if err := json.Unmarshal(b, metaVal.Addr().Interface()); err != nil {
			return reflect.Value{}, reflect.Value{}, fmt.Errorf("metadata unmarshal: %w", err)
		}
	}
	return reqVal, metaVal, nil
}

func (c *DefaultJSONCodec) EncodeResponse(resp any, err error, correlationID string) ([]byte, error) {
	env := map[string]any{}
	if err != nil {
		env["error"] = err.Error()
	} else {
		env["payload"] = resp
	}
	if correlationID != "" {
		env["correlationId"] = correlationID
	}
	return json.Marshal(env)
}
