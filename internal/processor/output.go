package processor

import (
	"context"
	"fmt"
	"time"

	"github.com/chaugiakhang193/go-mini-feed/internal/broker"
)

const (
	// maxBatch is the number of messages whose outputs share one wait for the
	// broker.
	maxBatch = 500

	// idleSync is how often an idle output checks its connection. A connection
	// that broke is then open again before the next message needs it.
	idleSync = time.Second
)

// handled is a message whose outputs have not been published yet.
type handled struct {
	message broker.Message
	outputs []broker.Envelope
}

// publishLoop is the only goroutine that uses p.out. It publishes the outputs
// of the workers in batches and acknowledges the messages of a batch when the
// broker has confirmed all of its outputs. A wait per message would hold every
// worker for a round trip. It returns when p.outgoing is closed. After the end
// of ctx it still empties the channel, and those messages get no answer.
func (p *processor) publishLoop(ctx context.Context) {
	idle := time.NewTicker(idleSync)
	defer idle.Stop()
	batch := make([]handled, 0, maxBatch)
	for {
		select {
		case first, ok := <-p.outgoing:
			if !ok {
				return
			}
			batch = p.fillBatch(append(batch[:0], first))
			p.publishBatch(ctx, batch)
		case <-idle.C:
			if ctx.Err() != nil {
				continue
			}
			if err := p.out.Sync(ctx); err != nil && ctx.Err() == nil {
				p.fail(fmt.Errorf("output: %w", err))
			}
		}
	}
}

// fillBatch adds the messages that are already waiting to batch.
func (p *processor) fillBatch(batch []handled) []handled {
	for len(batch) < maxBatch {
		select {
		case h, ok := <-p.outgoing:
			if !ok {
				return batch
			}
			batch = append(batch, h)
		default:
			return batch
		}
	}
	return batch
}

func (p *processor) publishBatch(ctx context.Context, batch []handled) {
	published, err := p.send(ctx, batch)
	if err != nil {
		p.unsettled.Add(uint64(len(batch)))
		// The end of ctx is a stop and not a failure of the broker.
		if ctx.Err() == nil {
			p.fail(err)
		}
		return
	}
	p.published.Add(published)
	for _, h := range batch {
		p.settle(h.message.Ack, &p.acked)
	}
}

// send publishes the outputs of batch in order, waits for the broker to
// confirm them and returns how many there were.
func (p *processor) send(ctx context.Context, batch []handled) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var n uint64
	for _, h := range batch {
		for _, e := range h.outputs {
			if err := p.out.Publish(ctx, e); err != nil {
				return 0, fmt.Errorf("publish to %s: %w", e.Exchange, err)
			}
			n++
		}
	}
	if err := p.out.Sync(ctx); err != nil {
		return 0, fmt.Errorf("confirm %d outputs: %w", n, err)
	}
	return n, nil
}
