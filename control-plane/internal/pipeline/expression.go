package pipeline

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/common/types/traits"
)

// EventError means the event itself is bad, as opposed to the system.
type EventError struct{ Class, Message string }

func (e *EventError) Error() string { return e.Message }

// ParseEvent reads JSON the way the runner does: a whole number is an int64,
// any other number a float64, and a number that fits neither is an error,
// because rounding it would silently change an ID or an amount.
func ParseEvent(value []byte) (any, error) {
	if value == nil {
		return nil, &EventError{"empty_value", "The event has no value."}
	}
	invalid := func(why any) error { return &EventError{"invalid_json", fmt.Sprintf("Not valid JSON: %v", why)} }
	if !utf8.Valid(value) {
		return nil, invalid("the text is not UTF-8")
	}
	d := json.NewDecoder(bytes.NewReader(value))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, invalid("the value is empty")
		}
		return nil, invalid(err)
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, invalid("there is more text after the end")
	}
	return numbers(v)
}

func numbers(v any) (any, error) {
	var err error
	switch v := v.(type) {
	case map[string]any:
		for k := range v {
			if v[k], err = numbers(v[k]); err != nil {
				return nil, err
			}
		}
	case []any:
		for i := range v {
			if v[i], err = numbers(v[i]); err != nil {
				return nil, err
			}
		}
	case json.Number:
		var n any
		if strings.ContainsAny(string(v), ".eE") {
			n, err = strconv.ParseFloat(string(v), 64)
		} else {
			n, err = strconv.ParseInt(string(v), 10, 64)
		}
		if err != nil {
			return nil, &EventError{"number_too_large", "A number is too large to read exactly: " + string(v)}
		}
		return n, nil
	}
	return v, nil
}

var env = func() *cel.Env {
	e, err := cel.NewEnv(cel.Variable("event", cel.DynType), cel.CrossTypeNumericComparisons(true))
	if err != nil {
		panic(err)
	}
	return e
}()

// Expression is CEL over `event`. It must agree with Expression.java in the
// runner; both run spec/fixtures/expressions.json.
type Expression struct {
	program cel.Program
	// Bool is true if the result is, or may be, a boolean.
	Bool bool
}

func Compile(source string) (*Expression, error) {
	if strings.TrimSpace(source) == "" {
		return nil, errors.New("Write an expression.")
	}
	ast, issues := env.Compile(source)
	if issues.Err() != nil {
		first := issues.Errors()[0]
		message, _, _ := strings.Cut(first.Message, " expecting {") // a list of every token the parser knows
		message = strings.TrimSuffix(message, " (in container '')")
		return nil, fmt.Errorf("%s (at character %d)", strings.ToUpper(message[:1])+message[1:], first.Location.Column()+1)
	}
	out := ast.OutputType()
	switch out.Kind() {
	case types.TimestampKind, types.DurationKind, types.BytesKind, types.TypeKind:
		return nil, fmt.Errorf("The result is a %s, which JSON cannot hold. Convert it with string().", out)
	}
	p, err := env.Program(ast, cel.CostLimit(1_000_000))
	if err != nil {
		return nil, err
	}
	return &Expression{p, out.Kind() == types.BoolKind || out.Kind() == types.DynKind}, nil
}

func (e *Expression) Eval(event any) (any, error) {
	v, _, err := e.program.Eval(map[string]any{"event": event})
	if err != nil {
		return nil, &EventError{"expression_error", err.Error()}
	}
	return toJSON(v)
}

func toJSON(v ref.Val) (any, error) {
	bad := func(format string, args ...any) error {
		return &EventError{"expression_result", fmt.Sprintf(format, args...)}
	}
	switch v := v.(type) {
	case types.Null:
		return nil, nil
	case types.String:
		return string(v), nil
	case types.Bool:
		return bool(v), nil
	case types.Int:
		return int64(v), nil
	case types.Uint:
		if v > math.MaxInt64 {
			return nil, bad("The result is too large: %d", uint64(v))
		}
		return int64(v), nil
	case types.Double:
		if f := float64(v); !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, nil
		}
		return nil, bad("The result is %v, which JSON cannot hold.", float64(v))
	case traits.Mapper:
		out := map[string]any{}
		for it := v.Iterator(); it.HasNext() == types.True; {
			k := it.Next()
			key, ok := k.(types.String)
			if !ok {
				return nil, bad("An object key must be text, not %v.", k.Value())
			}
			var err error
			if out[string(key)], err = toJSON(v.Get(k)); err != nil {
				return nil, err
			}
		}
		return out, nil
	case traits.Lister:
		out := []any{}
		for it := v.Iterator(); it.HasNext() == types.True; {
			item, err := toJSON(it.Next())
			if err != nil {
				return nil, err
			}
			out = append(out, item)
		}
		return out, nil
	}
	return nil, bad("The result contains a %s, which JSON cannot hold.", v.Type().TypeName())
}
