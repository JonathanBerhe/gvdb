/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package gvdbclient

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"

	"google.golang.org/grpc/credentials"
)

// ClusterTLS is the certificate of a GVDB cluster: the cluster CA, and a
// certificate and key that the CA signed. The coordinators accept only a
// client that shows such a certificate, so the operator dials them with it.
// The operator reads it from the <cluster>-internal-tls Secret that
// cert-manager writes.
type ClusterTLS struct {
	CA   []byte
	Cert []byte
	Key  []byte
}

// ClusterTLSFromSecret reads ca.crt, tls.crt and tls.key from the data of a
// cert-manager Secret. It fails when one of them is missing or empty.
func ClusterTLSFromSecret(data map[string][]byte) (ClusterTLS, error) {
	t := ClusterTLS{CA: data["ca.crt"], Cert: data["tls.crt"], Key: data["tls.key"]}
	var missing []error
	for name, value := range map[string][]byte{"ca.crt": t.CA, "tls.crt": t.Cert, "tls.key": t.Key} {
		if len(value) == 0 {
			missing = append(missing, fmt.Errorf("%s is missing or empty", name))
		}
	}
	return t, errors.Join(missing...)
}

// Fingerprint identifies the three files. When cert-manager renews the
// certificate, the fingerprint changes, and the pool dials again.
func (t ClusterTLS) Fingerprint() string {
	h := sha256.New()
	for _, part := range [][]byte{t.CA, t.Cert, t.Key} {
		// The length prefix keeps two different splits of the same bytes apart.
		fmt.Fprintf(h, "%d:", len(part))
		h.Write(part)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// TransportCredentials returns mutual TLS credentials: the client shows the
// cluster certificate and accepts only a server certificate that the cluster
// CA signed and that is valid for the host name of the target.
func (t ClusterTLS) TransportCredentials() (credentials.TransportCredentials, error) {
	pair, err := tls.X509KeyPair(t.Cert, t.Key)
	if err != nil {
		return nil, fmt.Errorf("cluster certificate: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(t.CA) {
		return nil, errors.New("cluster certificate: ca.crt holds no PEM certificate")
	}
	return credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{pair},
		RootCAs:      roots,
		MinVersion:   tls.VersionTLS12,
	}), nil
}
