package shim

import (
	"encoding/hex"
	"fmt"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/containernetworking/plugins/pkg/ns"
)

func (c *Container) hasEstablishedConnections() (bool, error) {
	if c.netNS == nil {
		return false, fmt.Errorf("container network namespace is not available")
	}

	var connected bool
	err := c.netNS.Do(func(ns.NetNS) error {
		var err error
		connected, err = hasEstablishedConnectionsInFile("/proc/thread-self/net/tcp", c.cfg.Ports, false, c.cfg.ScaledownIncludesOutbound)
		if err != nil {
			return err
		}
		if connected {
			return nil
		}
		connected, err = hasEstablishedConnectionsInFile("/proc/thread-self/net/tcp6", c.cfg.Ports, false, c.cfg.ScaledownIncludesOutbound)
		return err
	})
	return connected, err
}

func hasEstablishedConnectionsInFile(path string, ports []uint16, ignoreLocalhost, includeOutbound bool) (bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}

	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[0] == "sl" {
			continue
		}
		if fields[3] != "01" {
			continue
		}

		_, localPort, err := parseProcNetAddr(fields[1])
		if err != nil {
			continue
		}
		remote, remotePort, err := parseProcNetAddr(fields[2])
		if err != nil {
			continue
		}
		inbound := slices.Contains(ports, localPort)
		outbound := includeOutbound && slices.Contains(ports, remotePort)
		if !inbound && !outbound {
			continue
		}

		if ignoreLocalhost && remote.IsLoopback() {
			continue
		}

		return true, nil
	}

	return false, nil
}

func parseProcNetAddr(s string) (netip.Addr, uint16, error) {
	i := strings.LastIndexByte(s, ':')
	if i == -1 {
		return netip.Addr{}, 0, fmt.Errorf("invalid proc net address %q", s)
	}

	port, err := strconv.ParseUint(s[i+1:], 16, 16)
	if err != nil {
		return netip.Addr{}, 0, fmt.Errorf("parsing port: %w", err)
	}

	b, err := hex.DecodeString(s[:i])
	if err != nil {
		return netip.Addr{}, 0, fmt.Errorf("decoding address: %w", err)
	}

	switch len(b) {
	case 4:
		slices.Reverse(b)
	case 16:
		for i := 0; i < len(b); i += 4 {
			slices.Reverse(b[i : i+4])
		}
	default:
		return netip.Addr{}, 0, fmt.Errorf("unexpected address length %d", len(b))
	}

	addr, ok := netip.AddrFromSlice(b)
	if !ok {
		return netip.Addr{}, 0, fmt.Errorf("invalid address %q", s)
	}

	return addr.Unmap(), uint16(port), nil
}
