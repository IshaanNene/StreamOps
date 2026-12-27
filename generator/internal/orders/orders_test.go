package orders

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

var at = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestSameSeedSameEvents(t *testing.T) {
	cfg := Config{MalformedRatio: 0.2, DiscountRatio: 0.5}
	for i := range int64(500) {
		a, b := Make(cfg, 7, i, at), Make(cfg, 7, i, at)
		if a.ID != b.ID || !bytes.Equal(a.Value, b.Value) {
			t.Fatalf("event %d differs between runs", i)
		}
	}
	if Make(cfg, 7, 0, at).ID == Make(cfg, 8, 0, at).ID {
		t.Fatal("different seeds gave the same event")
	}
}

func TestRatiosAreIndependent(t *testing.T) {
	for i := range int64(200) {
		plain := Make(Config{DiscountRatio: 0.5}, 7, i, at)
		broken := Make(Config{DiscountRatio: 0.5, MalformedRatio: 1}, 7, i, at)
		if plain.ID != broken.ID || plain.Defect != "" || broken.Defect == "" {
			t.Fatalf("event %d: changing malformed_ratio changed the order", i)
		}
	}
}

func TestIDsAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for i := range int64(100_000) {
		id := Make(Config{}, 1, i, at).Key
		if seen[id] {
			t.Fatalf("duplicate order ID %s", id)
		}
		seen[id] = true
	}
}

func TestContent(t *testing.T) {
	const n = 20_000
	counts := map[Defect]int{}
	discounts := 0
	for i := range int64(n) {
		e := Make(Config{MalformedRatio: 0.1, DiscountRatio: 0.8}, 3, i, at)
		counts[e.Defect]++
		var m map[string]any
		err := json.Unmarshal(e.Value, &m)
		_, isNumber := m["amount_cents"].(float64)
		_, isText := m["amount_cents"].(string)
		switch e.Defect {
		case TruncatedJSON:
			if err == nil {
				t.Fatal("truncated JSON still parses")
			}
		case MissingField:
			if _, has := m["amount_cents"]; err != nil || has {
				t.Fatal("amount_cents is not missing")
			}
		case WrongType:
			if err != nil || !isText {
				t.Fatal("amount_cents is not text")
			}
		default:
			var o Order
			if err := json.Unmarshal(e.Value, &o); err != nil || !isNumber {
				t.Fatalf("valid order does not parse: %v", err)
			}
			var sum int64
			for _, it := range o.Items {
				sum += int64(it.Quantity) * it.PriceCents
			}
			if sum != o.AmountCents {
				t.Fatalf("amount %d is not the sum of items %d", o.AmountCents, sum)
			}
			if o.Discount != nil {
				discounts++
			}
		}
	}
	broken := n - counts[""]
	if broken < n*8/100 || broken > n*12/100 {
		t.Errorf("malformed: got %d of %d, want about 10%%", broken, n)
	}
	for _, d := range defects {
		if counts[d] == 0 {
			t.Errorf("defect %s never happened", d)
		}
	}
	if share := float64(discounts) / float64(counts[""]); share < 0.78 || share > 0.82 {
		t.Errorf("discount share %.3f, want about 0.8", share)
	}
}
