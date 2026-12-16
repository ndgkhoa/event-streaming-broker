package cluster

import (
	"crypto/tls"
	"net"
	"time"

	"github.com/hashicorp/raft"
)

type advertisedAddr string

func (advertisedAddr) Network() string { return "tcp" }

func (a advertisedAddr) String() string { return string(a) }

type streamLayer struct {
	net.Listener
	advertised advertisedAddr
	dialTLS    *tls.Config
}

func listenRaft(bind, advertised string, serverTLS, clientTLS *tls.Config) (raft.StreamLayer, error) {
	listener, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	if serverTLS != nil {
		listener = tls.NewListener(listener, serverTLS)
	}
	return &streamLayer{Listener: listener, advertised: advertisedAddr(advertised), dialTLS: clientTLS}, nil
}

func (s *streamLayer) Addr() net.Addr { return s.advertised }

func (s *streamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: timeout}
	if s.dialTLS == nil {
		return dialer.Dial("tcp", string(address))
	}
	return tls.DialWithDialer(dialer, "tcp", string(address), s.dialTLS)
}
