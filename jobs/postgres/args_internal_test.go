package postgres

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/jobs"
)

// The message is stored as one JSON string (one GIN entry), without what
// River's columns hold, and reads back.
func TestArgsAreStoredAsOneString(t *testing.T) {
	m := jobs.Message{ID: uuid.New(), Kind: "billing.send_invoice_email", Queue: "external", Payload: json.RawMessage(`{"invoice_id":"x"}`), MaxAttempts: 3}
	b, err := json.Marshal(args{kind: m.Kind, Message: m, DedupKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(top["m"]), "queue") || strings.Contains(string(top["m"]), "max_attempts") {
		t.Fatalf("stored %s, want no fields River's columns hold", top["m"])
	}
	if len(top) != 2 || !strings.HasPrefix(string(top["m"]), `"`) || string(top["dedup_key"]) != `"k"` {
		t.Fatalf("stored as %s, want the message as one string plus the dedup key", b)
	}
	var got args
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Message.ID != m.ID || string(got.Message.Payload) != string(m.Payload) || got.DedupKey != "k" || got.Message.DedupKey != "k" {
		t.Fatalf("got %+v", got)
	}
}
