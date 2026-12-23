/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package gvdbclient

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	pb "gvdb/operator/internal/gvdbpb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// newTestCluster generates a CA and a certificate for localhost and
// 127.0.0.1 that it signs, like the cluster certificate of cert-manager.
func newTestCluster(t *testing.T, name string) ClusterTLS {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name + " test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: name + " test process"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return ClusterTLS{
		CA:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		Cert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		Key:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	}
}

// startCoordinator serves the service with mutual TLS like a coordinator: it
// requires a client certificate that the CA of `cluster` signed. A call that
// passes the handshake to a method without an implementation returns
// Unimplemented.
func startCoordinator(t *testing.T, cluster ClusterTLS, service pb.InternalServiceServer) string {
	t.Helper()
	pair, err := tls.X509KeyPair(cluster.Cert, cluster.Key)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(cluster.CA)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{pair},
		ClientCAs:    clientCAs,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	})))
	pb.RegisterInternalServiceServer(server, service)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	return "localhost:" + port
}

func callCode(t *testing.T, c *CoordinatorClient) codes.Code {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.stub.GetLeaderInfo(ctx, &pb.GetLeaderInfoRequest{})
	return status.Code(err)
}

func TestClusterTLSFromSecret_RequiresAllThreeFiles(t *testing.T) {
	_, err := ClusterTLSFromSecret(map[string][]byte{"ca.crt": []byte("x"), "tls.key": {}})
	if err == nil {
		t.Fatal("a Secret without tls.crt and with an empty tls.key must fail")
	}
	for _, name := range []string{"tls.crt", "tls.key"} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("error %q does not name %s", err, name)
		}
	}
	if _, err := ClusterTLSFromSecret(map[string][]byte{
		"ca.crt": []byte("a"), "tls.crt": []byte("b"), "tls.key": []byte("c"),
	}); err != nil {
		t.Fatalf("a complete Secret must load: %v", err)
	}
}

func TestClusterTLS_TransportCredentialsRefusesBadFiles(t *testing.T) {
	good := newTestCluster(t, "cluster")
	badPair := good
	badPair.Key = newTestCluster(t, "other").Key
	if _, err := badPair.TransportCredentials(); err == nil {
		t.Fatal("a key that does not match the certificate must fail")
	}
	noCA := good
	noCA.CA = []byte("not a certificate")
	if _, err := noCA.TransportCredentials(); err == nil {
		t.Fatal("a CA without a PEM certificate must fail")
	}
}

func TestDialCoordinator_MutualTLS(t *testing.T) {
	cluster := newTestCluster(t, "cluster")
	target := startCoordinator(t, cluster, pb.UnimplementedInternalServiceServer{})

	own, err := DialCoordinator(target, cluster)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = own.Close() }()
	if got := callCode(t, own); got != codes.Unimplemented {
		t.Fatalf("a client of the cluster must pass the handshake, got %v", got)
	}

	// A client of another cluster trusts neither side.
	foreign, err := DialCoordinator(target, newTestCluster(t, "foreign"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = foreign.Close() }()
	if got := callCode(t, foreign); got != codes.Unavailable {
		t.Fatalf("a client of another cluster must be refused, got %v", got)
	}
}

func TestPool_GetCoordinatorDialsAgainForARenewedCertificate(t *testing.T) {
	pool := NewPool()
	defer pool.Close()
	cluster := newTestCluster(t, "cluster")
	target := startCoordinator(t, cluster, pb.UnimplementedInternalServiceServer{})

	first, err := pool.GetCoordinator(target, cluster)
	if err != nil {
		t.Fatal(err)
	}
	again, err := pool.GetCoordinator(target, cluster)
	if err != nil {
		t.Fatal(err)
	}
	if again != first {
		t.Fatal("the same certificate must reuse the pooled client")
	}
	if got := callCode(t, first); got != codes.Unimplemented {
		t.Fatalf("pooled client: got %v", got)
	}

	// cert-manager renewed the Secret. Any change to its files changes the
	// fingerprint. Here the key gets a trailing newline, which still parses.
	renewed := cluster
	renewed.Key = append([]byte(nil), cluster.Key...)
	renewed.Key = append(renewed.Key, '\n')
	next, err := pool.GetCoordinator(target, renewed)
	if err != nil {
		t.Fatal(err)
	}
	if next == first {
		t.Fatal("a renewed certificate must dial a new client")
	}
	if state := first.conn.GetState(); state != connectivity.Shutdown {
		t.Fatalf("the old connection must be closed, state %v", state)
	}
	if got := callCode(t, next); got != codes.Unimplemented {
		t.Fatalf("new client: got %v", got)
	}
}
