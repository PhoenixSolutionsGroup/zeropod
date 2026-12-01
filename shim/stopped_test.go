package shim

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestScaleDownCheckReturnsWhenStopped(t *testing.T) {
	c := &Container{}
	c.stopped.Store(true)

	c.scaleDownCheck()
}

func TestScaleDownReturnsWhenStopped(t *testing.T) {
	c := &Container{}
	c.stopped.Store(true)

	assert.NoError(t, c.scaleDown(context.Background()))
}

func TestCheckpointReturnsWhenStopped(t *testing.T) {
	c := &Container{CheckpointRestore: &sync.Mutex{}}
	c.stopped.Store(true)

	assert.NoError(t, c.checkpoint(context.Background()))
}

func TestKillReturnsWhenStopped(t *testing.T) {
	c := &Container{CheckpointRestore: &sync.Mutex{}}
	c.stopped.Store(true)

	assert.NoError(t, c.kill(context.Background()))
}
