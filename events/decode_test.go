package events_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/events"
)

type paymentV2 struct {
	Amount int64 `json:"amount"`
}

func (paymentV2) EventType() string  { return "billing.payment.received" }
func (paymentV2) SchemaVersion() int { return 2 }

func TestDecode(t *testing.T) {
	t.Parallel()
	body, _ := json.Marshal(paymentV2{Amount: 42})
	ok := events.Envelope{EventID: uuid.New(), EventType: "billing.payment.received", SchemaVersion: 2, Payload: body}
	if p, err := events.Decode[paymentV2](ok); err != nil || p.Amount != 42 {
		t.Fatalf("Decode = %+v, %v", p, err)
	}
	wrongVersion := ok
	wrongVersion.SchemaVersion = 1
	if _, err := events.Decode[paymentV2](wrongVersion); err == nil {
		t.Fatal("decoded a v1 envelope as v2")
	}
	wrongType := ok
	wrongType.EventType = "billing.invoice.created"
	if _, err := events.Decode[paymentV2](wrongType); err == nil {
		t.Fatal("decoded another event type")
	}
	garbage := ok
	garbage.Payload = []byte(`{"amount": "lots"}`)
	if _, err := events.Decode[paymentV2](garbage); !errors.Is(err, apperr.ErrInvalidInput) {
		t.Fatalf("undecodable payload: %v, want ErrInvalidInput (not retried, J4)", err)
	}
}
