// Package pubsubtest provides a conformance test suite for PubSub
// implementations. Call RunSuite from each adapter's test file.
package pubsubtest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/laenen-partners/pubsub"
)

// RunSuite runs the full PubSub conformance test suite against the given
// implementation.
func RunSuite(t *testing.T, ps pubsub.PubSub) {
	t.Helper()

	ctx := context.Background()

	t.Run("ExactPublishSubscribe", func(t *testing.T) {
		got := make(chan string, 1)
		sub, err := ps.Subscribe(ctx, "suite.exact.topic", func(data []byte) {
			got <- string(data)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err = sub.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
		}()

		time.Sleep(100 * time.Millisecond)

		if err := ps.Publish(ctx, "suite.exact.topic", []byte("hello")); err != nil {
			t.Fatal(err)
		}

		select {
		case v := <-got:
			if v != "hello" {
				t.Errorf("got %q, want %q", v, "hello")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for message")
		}
	})

	t.Run("WildcardStar", func(t *testing.T) {
		got := make(chan string, 2)
		sub, err := ps.Subscribe(ctx, "suite.wild.*", func(data []byte) {
			got <- string(data)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err = sub.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
		}()

		time.Sleep(100 * time.Millisecond)

		if err := ps.Publish(ctx, "suite.wild.one", []byte("a")); err != nil {
			t.Fatal(err)
		}
		if err := ps.Publish(ctx, "suite.wild.two", []byte("b")); err != nil {
			t.Fatal(err)
		}

		for range 2 {
			select {
			case <-got:
			case <-time.After(5 * time.Second):
				t.Fatal("timeout")
			}
		}
	})

	t.Run("WildcardGt", func(t *testing.T) {
		got := make(chan string, 3)
		sub, err := ps.Subscribe(ctx, "suite.gt.>", func(data []byte) {
			got <- string(data)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := sub.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
		}()

		time.Sleep(100 * time.Millisecond)

		if err := ps.Publish(ctx, "suite.gt.a", []byte("1")); err != nil {
			t.Fatal(err)
		}
		if err := ps.Publish(ctx, "suite.gt.a.b", []byte("2")); err != nil {
			t.Fatal(err)
		}
		if err := ps.Publish(ctx, "suite.gt.a.b.c", []byte("3")); err != nil {
			t.Fatal(err)
		}

		for range 3 {
			select {
			case <-got:
			case <-time.After(5 * time.Second):
				t.Fatal("timeout")
			}
		}
	})

	t.Run("NoMatchDifferentTopic", func(t *testing.T) {
		got := make(chan struct{}, 1)
		sub, err := ps.Subscribe(ctx, "suite.nomatch.a", func([]byte) {
			got <- struct{}{}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := sub.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
		}()

		time.Sleep(100 * time.Millisecond)

		if err := ps.Publish(ctx, "suite.nomatch.b", nil); err != nil {
			t.Fatal(err)
		}

		select {
		case <-got:
			t.Fatal("should not have received message on different topic")
		case <-time.After(500 * time.Millisecond):
		}
	})

	t.Run("FanOut", func(t *testing.T) {
		var mu sync.Mutex
		counts := map[string]int{}

		sub1, _ := ps.Subscribe(ctx, "suite.fanout.topic", func([]byte) {
			mu.Lock()
			counts["a"]++
			mu.Unlock()
		})
		defer func() {
			if err := sub1.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
		}()

		sub2, _ := ps.Subscribe(ctx, "suite.fanout.topic", func([]byte) {
			mu.Lock()
			counts["b"]++
			mu.Unlock()
		})
		defer func() {
			if err := sub2.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
		}()

		time.Sleep(100 * time.Millisecond)

		if err := ps.Publish(ctx, "suite.fanout.topic", nil); err != nil {
			t.Fatal(err)
		}

		time.Sleep(500 * time.Millisecond)

		mu.Lock()
		defer mu.Unlock()
		if counts["a"] != 1 || counts["b"] != 1 {
			t.Errorf("expected both handlers called once, got %v", counts)
		}
	})

	t.Run("QueueSubscribe", func(t *testing.T) {
		got := make(chan string, 1)
		sub, err := ps.QueueSubscribe(ctx, "suite.queue.topic", "grp1", func(data []byte) {
			got <- string(data)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := sub.Unsubscribe(); err != nil {
				t.Fatal(err)
			}
		}()

		time.Sleep(100 * time.Millisecond)

		if err := ps.Publish(ctx, "suite.queue.topic", []byte("queued")); err != nil {
			t.Fatal(err)
		}

		select {
		case v := <-got:
			if v != "queued" {
				t.Errorf("got %q, want %q", v, "queued")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for queue message")
		}
	})

	t.Run("Unsubscribe", func(t *testing.T) {
		got := make(chan struct{}, 1)
		sub, _ := ps.Subscribe(ctx, "suite.unsub.topic", func([]byte) {
			got <- struct{}{}
		})

		time.Sleep(100 * time.Millisecond)
		if err := sub.Unsubscribe(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)

		if err := ps.Publish(ctx, "suite.unsub.topic", nil); err != nil {
			t.Fatal(err)
		}

		select {
		case <-got:
			t.Fatal("should not receive after unsubscribe")
		case <-time.After(500 * time.Millisecond):
		}
	})
}
