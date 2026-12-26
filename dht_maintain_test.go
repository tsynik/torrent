package torrent

import (
	"net"
	"testing"
	"time"

	"github.com/anacrolix/dht/v2"
	"github.com/anacrolix/dht/v2/krpc"
	"github.com/stretchr/testify/require"
)

// The client must keep looking for nodes after the initial bootstrap. Bootstrap only asks for nodes
// near the client's own ID, while maintaining the routing table also asks for other targets.
func TestClientMaintainsDhtTable(t *testing.T) {
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	targets := make(chan krpc.ID, 100)
	seed, err := dht.NewServer(&dht.ServerConfig{
		Conn:          conn,
		StartingNodes: func() ([]dht.Addr, error) { return nil, nil },
		OnQuery: func(query *krpc.Msg, _ net.Addr) bool {
			if query.Q == "find_node" && query.A != nil {
				select {
				case targets <- query.A.Target:
				default:
				}
			}
			return true
		},
	})
	require.NoError(t, err)
	defer seed.Close()

	cfg := NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.ListenHost = LoopbackListenHost
	cfg.ListenPort = 0
	cfg.DisableIPv6 = true
	cfg.NoDefaultPortForwarding = true
	cfg.DhtStartingNodes = func(string) dht.StartingNodesGetter {
		return func() ([]dht.Addr, error) { return []dht.Addr{dht.NewAddr(seed.Addr())}, nil }
	}
	cl, err := NewClient(cfg)
	require.NoError(t, err)
	defer cl.Close()
	require.NotEmpty(t, cl.DhtServers())
	own := map[krpc.ID]bool{}
	for _, s := range cl.DhtServers() {
		own[s.ID()] = true
	}

	timeout := time.After(10 * time.Second)
	for {
		select {
		case target := <-targets:
			if !own[target] {
				return
			}
		case <-timeout:
			t.Fatal("no routing table maintenance queries after bootstrap")
		}
	}
}
