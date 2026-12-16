package reuse

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ctrox/zeropod/activator"
)

func TestFilterListenersByPorts_IgnoresUnconfiguredPorts(t *testing.T) {
	listeners := activator.Listeners{
		{Port: 8000, Network: activator.NetworkTCPAny},
		{Port: 8010, Network: activator.NetworkTCP4},
		{Port: 5432, Network: activator.NetworkTCP4},
		{Port: 5432, Network: activator.NetworkTCP6ONLY},
	}

	filtered := filterListenersByPorts(listeners, []uint16{5432})
	require.Len(t, filtered, 2)
	for _, l := range filtered {
		assert.Equal(t, uint16(5432), l.Port)
	}
}

func TestMissingListenerPorts_RequiresEveryConfiguredPort(t *testing.T) {
	listeners := activator.Listeners{
		{Port: 5432, Network: activator.NetworkTCP4},
		{Port: 5432, Network: activator.NetworkTCP6ONLY},
	}

	assert.Empty(t, missingListenerPorts(listeners, []uint16{5432}))
	assert.Equal(t, []uint16{8000}, missingListenerPorts(listeners, []uint16{5432, 8000}))
}

func TestMissingListenerPorts_UnrelatedListenersDoNotSatisfyConfiguredPort(t *testing.T) {
	listeners := activator.Listeners{
		{Port: 8000, Network: activator.NetworkTCPAny},
		{Port: 8010, Network: activator.NetworkTCP4},
	}

	assert.Equal(t, []uint16{5432}, missingListenerPorts(filterListenersByPorts(listeners, []uint16{5432}), []uint16{5432}))
}
