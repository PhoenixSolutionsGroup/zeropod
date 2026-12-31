package shim

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/containernetworking/plugins/pkg/ns"
	v1 "github.com/ctrox/zeropod/api/shim/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseProcNetAddr(t *testing.T) {
	tests := []struct {
		name string
		in   string
		addr string
		port uint16
	}{
		{
			name: "ipv4 loopback",
			in:   "0100007F:1538",
			addr: "127.0.0.1",
			port: 5432,
		},
		{
			name: "ipv4 pod address",
			in:   "05142A0A:9C40",
			addr: "10.42.20.5",
			port: 40000,
		},
		{
			name: "ipv6 loopback",
			in:   "00000000000000000000000001000000:1538",
			addr: "::1",
			port: 5432,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, port, err := parseProcNetAddr(tt.in)
			require.NoError(t, err)
			assert.Equal(t, netip.MustParseAddr(tt.addr), addr)
			assert.Equal(t, tt.port, port)
		})
	}
}

func TestHasEstablishedConnectionsInFile(t *testing.T) {
	const header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"

	tests := []struct {
		name            string
		content         string
		ports           []uint16
		ignoreLocalhost bool
		includeOutbound bool
		want            bool
	}{
		{
			name:    "established non-loopback connection on tracked port",
			content: header + "   1: 05142A0A:1538 05002A0A:9C40 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:   []uint16{5432},
			want:    true,
		},
		{
			name:            "established loopback connection is ignored",
			content:         header + "   1: 0100007F:1538 0100007F:A2B4 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:           []uint16{5432},
			ignoreLocalhost: true,
			want:            false,
		},
		{
			name:    "established loopback connection is counted when not ignored",
			content: header + "   1: 0100007F:1538 0100007F:A2B4 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:   []uint16{5432},
			want:    true,
		},
		{
			name:    "listening socket is ignored",
			content: header + "   1: 00000000:1538 00000000:0000 0A 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:   []uint16{5432},
			want:    false,
		},
		{
			name:    "time wait socket is ignored",
			content: header + "   1: 05142A0A:1538 05002A0A:9C40 06 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:   []uint16{5432},
			want:    false,
		},
		{
			name:    "connection on untracked port is ignored",
			content: header + "   1: 05142A0A:1F90 05002A0A:9C40 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:   []uint16{5432},
			want:    false,
		},
		{
			name:    "outbound connection to tracked port is ignored by default",
			content: header + "   1: 05142A0A:9C40 06142A0A:1538 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:   []uint16{5432},
			want:    false,
		},
		{
			name:            "outbound connection to tracked port is counted when enabled",
			content:         header + "   1: 05142A0A:9C40 06142A0A:1538 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:           []uint16{5432},
			includeOutbound: true,
			want:            true,
		},
		{
			name:            "outbound connection to another port is ignored when enabled",
			content:         header + "   1: 05142A0A:9C40 06142A0A:01BB 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:           []uint16{5432},
			includeOutbound: true,
			want:            false,
		},
		{
			name:    "established ipv6 connection on tracked port",
			content: header + "   1: 000000fd000000000000000001000000:1538 000000fd000000000000000002000000:9C40 01 00000000:00000000 00:00000000 00000000    26        0 12346 1\n",
			ports:   []uint16{5432},
			want:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tcp")
			require.NoError(t, os.WriteFile(path, []byte(tt.content), 0o600))

			got, err := hasEstablishedConnectionsInFile(path, tt.ports, tt.ignoreLocalhost, tt.includeOutbound)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func init() {
	runtime.LockOSThread()
}

func TestHasEstablishedConnections_ReadsContainerNetNSNotShimNetNS(t *testing.T) {
	if os.Getenv("ZEROPOD_NETNS_HELPER") == "1" {
		runNetNSConnectionHelper()
		return
	}
	if os.Getuid() != 0 {
		t.Skip("requires root (or unshare -r) to create a network namespace")
	}

	cmd := exec.Command("unshare", "-n", os.Args[0], "-test.run", "^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "ZEROPOD_NETNS_HELPER=1")
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer cmd.Process.Kill()

	var port uint16
	_, err = fmt.Fscan(stdout, &port)
	require.NoError(t, err)

	containerNS, err := ns.GetNS(fmt.Sprintf("/proc/%d/ns/net", cmd.Process.Pid))
	require.NoError(t, err)
	defer containerNS.Close()

	c := &Container{netNS: containerNS, cfg: &v1.Config{AnnotationConfig: v1.AnnotationConfig{Ports: []uint16{port}}}}
	connected, err := c.hasEstablishedConnections()
	require.NoError(t, err)
	assert.True(t, connected)
}

func runNetNSConnectionHelper() {
	if err := exec.Command("ip", "link", "set", "lo", "up").Run(); err != nil {
		os.Exit(1)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		os.Exit(1)
	}
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		os.Exit(1)
	}
	server, err := ln.Accept()
	if err != nil {
		os.Exit(1)
	}
	defer client.Close()
	defer server.Close()
	fmt.Println(ln.Addr().(*net.TCPAddr).Port)
	select {}
}
