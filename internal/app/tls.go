package app

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

type TLSFiles struct {
	Cert string `help:"Certificate file." env:"BROKER_TLS_CERT" type:"existingfile"`
	Key  string `help:"Private key file." env:"BROKER_TLS_KEY" type:"existingfile"`
	CA   string `help:"CA file that peer certificates must chain to." env:"BROKER_TLS_CA" type:"existingfile"`
}

func (f TLSFiles) Load() (server, client *tls.Config, err error) {
	if f == (TLSFiles{}) {
		return nil, nil, nil
	}
	if f.Cert == "" || f.Key == "" || f.CA == "" {
		return nil, nil, errors.New("tls needs a certificate, a key and a CA")
	}
	certificate, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, nil, fmt.Errorf("load certificate: %w", err)
	}
	pem, err := os.ReadFile(f.CA)
	if err != nil {
		return nil, nil, fmt.Errorf("load CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, nil, errors.New("the CA file holds no certificate")
	}
	certificates := []tls.Certificate{certificate}
	server = &tls.Config{
		Certificates: certificates, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13,
	}
	client = &tls.Config{Certificates: certificates, RootCAs: pool, MinVersion: tls.VersionTLS13}
	return server, client, nil
}
