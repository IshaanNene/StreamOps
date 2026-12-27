// Package orders makes synthetic e-commerce orders. An order depends only on
// the seed and its index, never on time or on other orders, so a run can be
// repeated exactly and tests can compute what a sink should contain.
package orders

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"
)

type Config struct {
	MalformedRatio float64
	DiscountRatio  float64
}

type Item struct {
	SKU        string `json:"sku"`
	Quantity   int    `json:"quantity"`
	PriceCents int64  `json:"price_cents"`
}

type Discount struct {
	Code        string `json:"code"`
	AmountCents int64  `json:"amount_cents"`
}

type Order struct {
	OrderID     string    `json:"order_id"`
	CustomerID  string    `json:"customer_id"`
	CreatedAt   time.Time `json:"created_at"`
	Currency    string    `json:"currency"`
	AmountCents int64     `json:"amount_cents"`
	Items       []Item    `json:"items"`
	Discount    *Discount `json:"discount,omitempty"`
}

// Defect names how an event was broken. It is empty for a valid order.
type Defect string

const (
	MissingField  Defect = "missing_amount"
	WrongType     Defect = "amount_is_text"
	TruncatedJSON Defect = "truncated_json"
)

var defects = []Defect{MissingField, WrongType, TruncatedJSON}

type Event struct {
	ID      string
	Key     string
	Value   []byte
	Defect  Defect
	TraceID string
	SpanID  string
	// Sample is uniform in [0, 1), for deciding whether to trace.
	Sample float64
}

var (
	skus  = []string{"desk-lamp", "notebook", "keyboard", "mug", "backpack", "headphones", "water-bottle", "monitor-stand"}
	codes = []string{"WELCOME10", "SPRING", "LOYAL5"}
)

// Make builds event number index. Only created_at depends on at.
func Make(cfg Config, seed, index int64, at time.Time) Event {
	r := rand.New(rand.NewPCG(uint64(seed), uint64(index)))
	id := fmt.Sprintf("%016x%016x", r.Uint64(), r.Uint64())
	o := Order{
		OrderID:    "ord-" + id[:16],
		CustomerID: fmt.Sprintf("cus-%05d", r.IntN(20_000)),
		CreatedAt:  at.UTC(),
		Currency:   "USD",
	}
	for range 1 + r.IntN(4) {
		it := Item{SKU: skus[r.IntN(len(skus))], Quantity: 1 + r.IntN(3), PriceCents: 500 + r.Int64N(20_000)}
		o.Items = append(o.Items, it)
		o.AmountCents += int64(it.Quantity) * it.PriceCents
	}
	// Every random value is drawn whether or not it is used, so changing one
	// ratio does not change the other fields.
	discounted, code, percent := r.Float64(), codes[r.IntN(len(codes))], 5+r.Int64N(20)
	if discounted < cfg.DiscountRatio {
		o.Discount = &Discount{Code: code, AmountCents: o.AmountCents * percent / 100}
	}
	broken, defect := r.Float64(), defects[r.IntN(len(defects))]
	e := Event{ID: id, Key: o.OrderID, Sample: r.Float64(),
		TraceID: fmt.Sprintf("%016x%016x", r.Uint64(), r.Uint64()|1), SpanID: fmt.Sprintf("%016x", r.Uint64()|1)}
	if broken < cfg.MalformedRatio {
		e.Defect = defect
	}
	e.Value = encode(o, e.Defect)
	return e
}

func encode(o Order, d Defect) []byte {
	full, err := json.Marshal(o)
	if err != nil {
		panic(err) // plain structs always encode
	}
	switch d {
	case TruncatedJSON:
		return full[:len(full)/2]
	case MissingField, WrongType:
		var m map[string]json.RawMessage
		if err := json.Unmarshal(full, &m); err != nil {
			panic(err)
		}
		delete(m, "amount_cents")
		if d == WrongType {
			m["amount_cents"] = json.RawMessage(fmt.Sprintf(`"%d.%02d"`, o.AmountCents/100, o.AmountCents%100))
		}
		out, err := json.Marshal(m)
		if err != nil {
			panic(err)
		}
		return out
	}
	return full
}
