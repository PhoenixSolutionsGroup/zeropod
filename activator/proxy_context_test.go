package activator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestProxyContext_ZeroTimeoutHasNoDeadline(t *testing.T) {
	s := &Server{proxyTimeout: 0}
	ctx, cancel := s.proxyContext(context.Background())
	defer cancel()

	_, hasDeadline := ctx.Deadline()
	assert.False(t, hasDeadline)
}

func TestProxyContext_PositiveTimeoutSetsDeadline(t *testing.T) {
	s := &Server{proxyTimeout: time.Minute}
	ctx, cancel := s.proxyContext(context.Background())
	defer cancel()

	deadline, hasDeadline := ctx.Deadline()
	assert.True(t, hasDeadline)
	assert.WithinDuration(t, time.Now().Add(time.Minute), deadline, time.Second)
}

func TestProxyContext_CancelStopsUnboundedProxy(t *testing.T) {
	s := &Server{proxyTimeout: 0}
	ctx, cancel := s.proxyContext(context.Background())
	cancel()

	assert.ErrorIs(t, ctx.Err(), context.Canceled)
}
