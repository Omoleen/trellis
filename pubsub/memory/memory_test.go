package memory_test

import (
	"sync"
	"testing"

	"github.com/omoleen/trellis/pubsub/memory"
	"github.com/omoleen/trellis/pubsub/pubsubtest"
)

func TestConformance(t *testing.T) {
	// Replicas of one process share one in-memory broker.
	var mu sync.Mutex
	shared := map[*testing.T]*memory.Broker{}
	pubsubtest.Run(t, func(t *testing.T) pubsubtest.Env {
		mu.Lock()
		defer mu.Unlock()
		if shared[t] == nil {
			b := memory.New()
			shared[t] = b
			t.Cleanup(func() { _ = b.Close() })
		}
		return pubsubtest.Env{Broker: shared[t]}
	})
}
