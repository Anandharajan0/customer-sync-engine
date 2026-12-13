package testutil

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ChaosProxy intercepts live TCP connections between pgxpool and PostgreSQL to inject
// deterministic latency, mid-flight TCP resets, and temporary blackouts in integration tests.
type ChaosProxy struct {
	targetAddr string
	listener   net.Listener

	blackout      atomic.Bool
	delayNanos    atomic.Int64
	resetArmed    atomic.Bool
	resetAtBytes  atomic.Int64
	upstreamBytes atomic.Int64

	closed atomic.Bool
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

// NewChaosProxy starts a localhost TCP proxy forwarding to targetAddr and closes it on test cleanup.
func NewChaosProxy(t *testing.T, targetAddr string) *ChaosProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen chaos proxy: %v", err)
	}

	p := &ChaosProxy{
		targetAddr: targetAddr,
		listener:   ln,
		conns:      make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()

	t.Cleanup(p.Close)
	return p
}

// Addr returns the proxy's local host:port listener address.
func (p *ChaosProxy) Addr() string {
	return p.listener.Addr().String()
}

// SetBlackout drops new connections and resets active ones while enabled.
func (p *ChaosProxy) SetBlackout(enabled bool) {
	p.blackout.Store(enabled)
	if enabled {
		p.ResetActive()
	}
}

// SetDelay injects symmetric wire latency before forwarding each packet chunk.
func (p *ChaosProxy) SetDelay(d time.Duration) {
	p.delayNanos.Store(d.Nanoseconds())
}

// ArmResetAfterBytes triggers a single TCP RST once at least n additional upstream bytes arrive.
func (p *ChaosProxy) ArmResetAfterBytes(n int64) {
	p.upstreamBytes.Store(0)
	p.resetAtBytes.Store(n)
	p.resetArmed.Store(true)
}

// DisarmReset clears any pending byte-triggered TCP reset.
func (p *ChaosProxy) DisarmReset() {
	p.resetArmed.Store(false)
}

// ResetActive forcefully closes all live sockets using SO_LINGER=0 (TCP RST where supported).
func (p *ChaosProxy) ResetActive() {
	p.mu.Lock()
	active := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		active = append(active, c)
	}
	p.mu.Unlock()

	for _, c := range active {
		rstClose(c)
	}
}

// Close shuts down the proxy listener, terminates active sockets, and waits for relay goroutines.
func (p *ChaosProxy) Close() {
	if !p.closed.CompareAndSwap(false, true) {
		return
	}
	_ = p.listener.Close()
	p.ResetActive()
	p.wg.Wait()
}

func (p *ChaosProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		clientConn, err := p.listener.Accept()
		if err != nil {
			if p.closed.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if p.blackout.Load() {
			rstClose(clientConn)
			continue
		}

		upstreamConn, err := net.DialTimeout("tcp", p.targetAddr, 2*time.Second)
		if err != nil {
			rstClose(clientConn)
			continue
		}

		p.trackConn(clientConn)
		p.trackConn(upstreamConn)

		p.wg.Add(2)
		go p.relay(upstreamConn, clientConn, true)
		go p.relay(clientConn, upstreamConn, false)
	}
}

func (p *ChaosProxy) relay(dst, src net.Conn, upstream bool) {
	defer p.wg.Done()
	defer p.untrackAndClose(src)
	defer p.untrackAndClose(dst)

	buf := make([]byte, 16*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if upstream && p.resetArmed.Load() {
				total := p.upstreamBytes.Add(int64(n))
				if total >= p.resetAtBytes.Load() && p.resetArmed.CompareAndSwap(true, false) {
					rstClose(src)
					rstClose(dst)
					return
				}
			}
			if d := time.Duration(p.delayNanos.Load()); d > 0 {
				time.Sleep(d)
			}
			if p.blackout.Load() {
				rstClose(src)
				rstClose(dst)
				return
			}
			if _, wErr := writeFull(dst, buf[:n]); wErr != nil {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				rstClose(dst)
			}
			return
		}
	}
}

func (p *ChaosProxy) trackConn(c net.Conn) {
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *ChaosProxy) untrackAndClose(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

func writeFull(w io.Writer, data []byte) (int, error) {
	written := 0
	for written < len(data) {
		n, err := w.Write(data[written:])
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

func rstClose(c net.Conn) {
	if tcp, ok := c.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
	_ = c.Close()
}
