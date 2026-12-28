package pipeline

import "testing"

func TestExpressionMistakesAreReadable(t *testing.T) {
	for source, want := range map[string]string{
		" ":         "Write an expression.",
		"evnt.a":    "Undeclared reference to 'evnt' (at character 1)",
		"event.a >": "Syntax error: mismatched input '<EOF>' (at character 10)",
	} {
		if _, err := Compile(source); err == nil || err.Error() != want {
			t.Errorf("%q: got %v, want %s", source, err, want)
		}
	}
}
