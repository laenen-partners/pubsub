package chanpubsub_test

import (
	"context"
	"testing"

	"github.com/laenen-partners/pubsub/chanpubsub"
	"github.com/laenen-partners/pubsub/pubsubtest"
)

func TestSuite(t *testing.T) {
	ps := chanpubsub.New()
	defer func() {
		if err := ps.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}()

	pubsubtest.RunSuite(t, ps)
}
