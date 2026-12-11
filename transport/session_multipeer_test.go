package transport

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport/control"
)

// Every exit frame reaches both clients, as on a shared document carrier.
// Client frames go only to the exit. Peer lists are immutable after setup.
type fanoutWire struct {
	negotiationWire
	targets []*fanoutWire
}

func (w *fanoutWire) Send(p []byte) error {
	w.mu.Lock()
	drop := w.drop
	w.mu.Unlock()
	if drop {
		return nil
	}
	for _, target := range w.targets {
		target.mu.Lock()
		cb := target.cb
		target.mu.Unlock()
		if cb != nil {
			cb(append([]byte(nil), p...))
		}
	}
	return nil
}

func TestSessionMultiplePeers(t *testing.T) {
	for _, count := range []int{1, 2} {
		name := "single-client-compatible"
		if count == 2 {
			name = "two-clients-independent"
		}
		t.Run(name, func(t *testing.T) {
			ew := &fanoutWire{}
			exit, err := NewSession(testParams, true)
			if err != nil {
				t.Fatal(err)
			}
			fastKeepalive(exit)
			// Leave ample headroom for Windows scheduling under the full suite.
			exit.linkTimeout = 500 * time.Millisecond
			if err := exit.AddTransport("shared", ew, testSessionSecret, testSessionCtx, 100); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = exit.Stop() })
			clients := make([]*Session, count)
			wires := make([]*fanoutWire, count)
			ids := make([]PeerID, count)
			up, down := make([]chan []byte, count), make([]chan []byte, count)
			for i := range clients {
				wires[i] = &fanoutWire{targets: []*fanoutWire{ew}}
				ew.targets = append(ew.targets, wires[i])
				params := testParams
				if i == 1 {
					params.MaxPacketSize = 1280
				}
				clients[i], err = NewSession(params, false)
				if err != nil {
					t.Fatal(err)
				}
				c := clients[i]
				fastKeepalive(c)
				c.linkTimeout = 500 * time.Millisecond
				ids[i] = PeerID(c.local)
				up[i], down[i] = make(chan []byte, 16), make(chan []byte, 16)
				c.Receive(func(p []byte) { down[i] <- p })
				if err := c.AddTransport("shared", wires[i], testSessionSecret, testSessionCtx, 100); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.Stop() })
			}
			if count == 2 && ids[0] == ids[1] {
				t.Fatal("identical client identities")
			}
			var mu sync.Mutex
			added, removed := make(map[PeerID]int), make(map[PeerID]int)
			exit.SetPeerChanged(func(id PeerID, add bool) {
				// These calls also verify the notification is outside Session.mu.
				if add {
					for i := range ids {
						if ids[i] == id {
							exit.ReceiveFrom(id, func(p []byte) { up[i] <- p })
						}
					}
				}
				mu.Lock()
				defer mu.Unlock()
				if add {
					added[id]++
				} else {
					removed[id]++
				}
			})
			if err := exit.Start(); err != nil {
				t.Fatal(err)
			}
			started := make(chan error, count)
			for _, c := range clients {
				go func() { started <- c.Start() }()
			}
			for range clients {
				if err := <-started; err != nil {
					t.Fatal(err)
				}
			}
			eventually(t, "all peers added", func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(added) == count
			})
			for i, c := range clients {
				c.mu.Lock()
				n := len(c.peers)
				c.mu.Unlock()
				if n != 1 {
					t.Fatalf("client %d has %d exits", i, n)
				}
				if !exit.PeerConnected(ids[i]) {
					t.Fatalf("peer %d disconnected", i)
				}
				if p, ok := exit.PeerParametersFor(ids[i]); !ok || p.MaxPacketSize != c.params.MaxPacketSize {
					t.Fatalf("peer %d limits: %+v, %v", i, p, ok)
				}
			}
			check := func(ch chan []byte, want []byte) {
				t.Helper()
				select {
				case got := <-ch:
					if !bytes.Equal(got, want) {
						t.Fatal("packet crossed peer boundary")
					}
				case <-time.After(time.Second):
					t.Fatal("missing packet")
				}
			}
			for i, c := range clients {
				p := testIPv4(40, 6)
				p[20] = byte(i + 1)
				if err := c.Send(p); err != nil {
					t.Fatal(err)
				}
				check(up[i], p)
				if err := exit.PeerTransport(ids[i]).Send(p); err != nil {
					t.Fatal(err)
				}
				check(down[i], p)
			}
			// Each peer starts at sequence 1: a duplicate from A cannot suppress B.
			for i := range clients {
				p := testIPv4(40, 6)
				p[20] = byte(i + 1)
				env := &control.Envelope{Kind: control.KindIPv4, Role: control.RoleClient, Local: ids[i], Peer: exit.local, Data: &control.DataTail{Sequence: 10}}
				raw, err := env.Encode()
				if err != nil {
					t.Fatal(err)
				}
				raw = append(raw, p...)
				exit.receive(exit.links["shared"], raw)
				exit.receive(exit.links["shared"], raw)
				check(up[i], p)
			}
			for i := range clients {
				if len(up[i]) != 0 || len(down[i]) != 0 {
					t.Fatal("duplicate or cross-peer delivery")
				}
			}
			if count == 1 {
				p := testIPv4(40, 6)
				if err := exit.Send(p); err != nil {
					t.Fatal(err)
				}
				check(down[0], p)
				return
			}
			eventually(t, "per-peer keepalive", func() bool {
				exit.mu.Lock()
				defer exit.mu.Unlock()
				return exit.peers[ids[0]].keepalive && exit.peers[ids[1]].keepalive
			})
			wires[0].mu.Lock()
			wires[0].drop = true
			wires[0].mu.Unlock()
			eventually(t, "only the silent peer evicted", func() bool {
				mu.Lock()
				defer mu.Unlock()
				return removed[ids[0]] == 1
			})
			if exit.PeerConnected(ids[0]) || !exit.PeerConnected(ids[1]) || !exit.IsConnected() {
				t.Fatal("eviction affected the wrong peer")
			}
			if err := exit.SendTo(ids[0], testIPv4(40, 6)); err == nil {
				t.Fatal("send to evicted peer succeeded")
			}
			if _, ok := exit.PeerParametersFor(ids[0]); ok {
				t.Fatal("evicted peer exposes parameters")
			}
			// The standing exit identity must not let old hello/data recordings
			// resurrect a retired sender with an empty replay window.
			exit.receive(exit.links["shared"], hello(t, ids[0], [32]byte{}))
			exit.receive(exit.links["shared"], hello(t, ids[0], exit.local))
			if exit.PeerConnected(ids[0]) {
				t.Fatal("replayed hello resurrected an evicted peer")
			}
			p := testIPv4(40, 6)
			p[20] = 2
			if err := clients[1].Send(p); err != nil {
				t.Fatal(err)
			}
			check(up[1], p)
			if err := exit.SendTo(ids[1], p); err != nil {
				t.Fatal(err)
			}
			check(down[1], p)
			mu.Lock()
			defer mu.Unlock()
			if added[ids[0]] != 1 || added[ids[1]] != 1 || removed[ids[1]] != 0 {
				t.Fatal("unexpected lifecycle events")
			}
		})
	}
}
