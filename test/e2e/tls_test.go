package e2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/client"
	"github.com/ndgkhoa/event-streaming-broker/internal/app"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster"
	"github.com/ndgkhoa/event-streaming-broker/internal/cluster/clustertest"
	"github.com/ndgkhoa/event-streaming-broker/internal/server"
)

func certificates(t *testing.T) (serverTLS, clientTLS *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	require.NoError(t, err)
	encodedKey, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	write := func(name, kind string, data []byte) string {
		path := filepath.Join(t.TempDir(), name)
		require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600))
		return path
	}
	certFile := write("cert.pem", "CERTIFICATE", certificate)
	serverTLS, clientTLS, err = app.TLSFiles{
		Cert: certFile, Key: write("key.pem", "PRIVATE KEY", encodedKey), CA: certFile,
	}.Load()
	require.NoError(t, err)
	return serverTLS, clientTLS
}

func TestMutualTLS(t *testing.T) {
	serverTLS, clientTLS := certificates(t)
	h := start(t, 3, func(config *cluster.Config) {
		config.ServerTLS, config.ClientTLS = serverTLS, clientTLS
		for _, peer := range config.Peers {
			if peer.ID == config.NodeID {
				config.RaftBind = peer.RaftAddr
			}
		}
	})
	leader := h.Leader()
	h.stopServer(leader.Self().ID)
	listener, err := server.Listen(leader.Self().ClientAddr, serverTLS)
	require.NoError(t, err)
	secured := server.New(leader, h.config)
	h.servers[leader.Self().ID] = secured
	go func() { _ = secured.Serve(listener) }()

	connect := func(config *tls.Config) error {
		c, err := client.New(client.Config{Addresses: []string{leader.Self().ClientAddr}, TLS: config})
		require.NoError(t, err)
		defer c.Close()
		return c.CreateTopic(clustertest.Within(t, 3*time.Second), "secure", 1)
	}
	require.ErrorContains(t, connect(&tls.Config{RootCAs: clientTLS.RootCAs}), "certificate required")
	require.ErrorIs(t, connect(nil), io.EOF, "plain text client was accepted")
	require.NoError(t, connect(clientTLS))
}
