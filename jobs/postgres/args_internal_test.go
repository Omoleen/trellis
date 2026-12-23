package postgres

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/jobs"
)

// The message is stored as one JSON string (one GIN entry), and jobs
// enqueued by older binaries in the nested form still decode.
func TestArgsAreStoredAsOneStringAndReadInBothForms(t *testing.T) {
	m := jobs.Message{ID: uuid.New(), Kind: "billing.send_invoice_email", Queue: "external", Payload: json.RawMessage(`{"invoice_id":"x"}`), MaxAttempts: 3}
	b, err := json.Marshal(args{kind: m.Kind, Message: m, DedupKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		t.Fatal(err)
	}
	if len(top) != 2 || !strings.HasPrefix(string(top["m"]), `"`) || string(top["dedup_key"]) != `"k"` {
		t.Fatalf("stored as %s, want the message as one string plus the dedup key", b)
	}
	old, err := json.Marshal(map[string]any{"message": m, "dedup_key": "k"})
	if err != nil {
		t.Fatal(err)
	}
	for name, raw := range map[string][]byte{"current": b, "older binaries'": old} {
		var got args
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got.Message.ID != m.ID || string(got.Message.Payload) != string(m.Payload) || got.DedupKey != "k" {
			t.Fatalf("%s: got %+v", name, got)
		}
	}
}
