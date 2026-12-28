package pipeline

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

// Schema is JSON Schema 2020-12. It must agree with Schema.java in the runner;
// both run spec/fixtures/schemas.json.
type Schema struct{ schema *jsonschema.Schema }

// noLoader refuses references to files and other sites.
type noLoader struct{}

func (noLoader) Load(url string) (any, error) {
	return nil, errors.New("$ref can only point inside the same schema, not to " + url)
}

func CompileSchema(raw json.RawMessage) (*Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(noLoader{})
	if err := c.AddResource("schema:", doc); err != nil {
		return nil, err
	}
	s, err := c.Compile("schema:")
	if err != nil {
		return nil, err
	}
	return &Schema{s}, nil
}

var english = message.NewPrinter(language.English)

func (s *Schema) Check(event any) error {
	err := s.schema.Validate(event)
	var v *jsonschema.ValidationError
	if !errors.As(err, &v) {
		return err
	}
	for len(v.Causes) > 0 {
		v = v.Causes[0]
	}
	text := v.ErrorKind.LocalizedString(english)
	if at := strings.Join(v.InstanceLocation, "/"); at != "" {
		text = "/" + at + " " + text
	}
	return &EventError{"schema_violation", text}
}
