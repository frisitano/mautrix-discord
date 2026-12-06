package discordid

import (
	"sync"
	"testing"
)

func TestConcurrentNonceUniqueness(t *testing.T) {
	const count = 20000
	values := make(chan string, count)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range count / 20 {
				values <- GenerateNonce()
			}
		})
	}
	wg.Wait()
	close(values)
	seen := make(map[string]bool, count)
	for value := range values {
		if seen[value] {
			t.Fatalf("duplicate nonce %s", value)
		}
		seen[value] = true
	}
}
