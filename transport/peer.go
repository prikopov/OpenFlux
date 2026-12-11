package transport

import "time"

// PeerID identifies the peer advertised in a session envelope.
type PeerID [32]byte

// peerSession is one peer's state inside a Session: the negotiated
// parameters, the send sequence, the replay window, keepalive state and
// last-heard timestamp. Keeping these per peer is what lets the exit serve
// many clients at once without their handshakes, sequences or replays
// interfering; a client side Session holds exactly one entry, the exit.
type peerSession struct {
	params    PeerParameters       // negotiated with this peer
	ready     bool                 // the handshake echo confirmed this peer
	sequence  uint64               // send sequence toward this peer
	highest   uint64               // highest receive sequence accepted from it
	window    replayWindow         // its replay window
	keepalive bool                 // it answered a LinkPong
	lastHeard time.Time            // last packet heard from it
	heard     map[string]time.Time // per-carrier reachability for this peer
	dataCB    func([]byte)         // per-peer receive callback (ReceiveFrom)
}

// peerTransport is a Transport scoped to one peer of a Session. Exit-side
// stacks (gVisor, TCPTunnel) get one of these per peer instead of the whole
// Session, so their Send goes to that peer only and their Receive callback
// fires only for packets from that peer. Start/Stop are no-ops: the carrier
// is shared by every peer of the Session.
type peerTransport struct {
	s    *Session
	peer PeerID
}

func (p *peerTransport) Start() error            { return nil }
func (p *peerTransport) Stop() error             { return nil }
func (p *peerTransport) Send(b []byte) error     { return p.s.SendTo(p.peer, b) }
func (p *peerTransport) Receive(cb func([]byte)) { p.s.ReceiveFrom(p.peer, cb) }
func (p *peerTransport) IsConnected() bool       { return p.s.PeerConnected(p.peer) }

func (p *peerTransport) Stats() TransportStats {
	return TransportStats{Connected: p.s.PeerConnected(p.peer)}
}

// PeerParameters reports the peer's negotiated parameters, so a stack built
// on a peerTransport probes the same way it would on a raw transport
// (tunnel.NewTCPTunnelMode).
func (p *peerTransport) PeerParameters() (PeerParameters, bool) {
	return p.s.PeerParametersFor(p.peer)
}

// PeerTransport returns a Transport scoped to one peer of the Session.
func (s *Session) PeerTransport(peer PeerID) Transport {
	return &peerTransport{s: s, peer: peer}
}

var (
	_ Transport             = (*peerTransport)(nil)
	_ PeerParameterProvider = (*peerTransport)(nil)
)
