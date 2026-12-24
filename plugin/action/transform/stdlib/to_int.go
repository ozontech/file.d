package stdlib

import (
	"fmt"
	"strconv"

	"github.com/ozontech/file.d/plugin/action/transform/core"
)

// toInt converts string value to its int representation
//
// if default is set, it will be returned in case of a conversion error;
// otherwise, a runtime error will occur.
type toInt struct{}

func (toInt) Name() string { return "to_int" }

func (toInt) Params() []Parameter {
	return []Parameter{
		{
			Name:          "value",
			Description:   "The string value to convert.",
			AcceptedKinds: []core.ValueKind{core.KindString},
		},
		{
			Name:          "default",
			Description:   "The value to return if conversion fails.",
			Default:       core.NullValue{},
			AcceptedKinds: []core.ValueKind{core.KindNull, core.KindInteger},
		},
	}
}

func (toInt) Call(args map[string]core.Value) (core.Value, error) {
	value := args["value"].(core.StringValue).V

	v, err := strconv.ParseInt(value, 10, 64)
	if err == nil {
		return core.IntegerValue{V: v}, nil
	}

	if defValue, ok := args["default"]; ok && defValue.Kind() == core.KindInteger {
		return defValue, nil
	}

	return core.IntegerValue{V: 0}, fmt.Errorf(
		"failed to convert %q to int", value,
	)
}
