package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/vector-storage/internal/vector"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestTenantAPIKeyRotationEndpoint(t *testing.T) {
	mgr, err := vector.NewCollectionManager(nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCollectionManager: %v", err)
	}
	defer mgr.Close()

	initialSecret := "initial-tenant-admin-secret"
	_, err = mgr.CreateTenant(context.Background(), vector.Tenant{
		ID: "acme",
		APIKeys: []vector.APIKeyRecord{
			{KeyID: "k-init", TokenHash: vector.HashAPIToken(initialSecret), Role: vector.RoleAdmin},
		},
	})
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	h := newMultiTenantHandler(http.NotFoundHandler(), mgr, "root-secret")

	// Rotate k-init using tenant's admin key
	body, _ := json.Marshal(map[string]string{"old_key_id": "k-init"})
	req := httptest.NewRequest(http.MethodPost, "/v1/tenants/acme/keys/rotate", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+initialSecret)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on rotate, got %d: %s", rec.Code, rec.Body.String())
	}

	var rotated vector.RotateAPIKeyResult
	if err := json.Unmarshal(rec.Body.Bytes(), &rotated); err != nil {
		t.Fatalf("decode rotate response: %v", err)
	}
	if rotated.Secret == "" || rotated.KeyID == "" || rotated.RevokedKeyID != "k-init" || rotated.Role != vector.RoleAdmin {
		t.Fatalf("unexpected rotate response: %+v", rotated)
	}

	// Old secret must immediately fail with 401
	reqOld := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme", nil)
	reqOld.Header.Set("Authorization", "Bearer "+initialSecret)
	recOld := httptest.NewRecorder()
	h.ServeHTTP(recOld, reqOld)
	if recOld.Code != http.StatusUnauthorized {
		t.Fatalf("expected old key 401 after rotation, got %d", recOld.Code)
	}

	// New secret must succeed with 200
	reqNew := httptest.NewRequest(http.MethodGet, "/v1/tenants/acme", nil)
	reqNew.Header.Set("Authorization", "Bearer "+rotated.Secret)
	recNew := httptest.NewRecorder()
	h.ServeHTTP(recNew, reqNew)
	if recNew.Code != http.StatusOK {
		t.Fatalf("expected new key 200 after rotation, got %d: %s", recNew.Code, recNew.Body.String())
	}
}

func TestGRPCServerMTLS(t *testing.T) {
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "vecdb-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	issueCert := func(cn string, isServer bool) (string, string, tls.Certificate) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		if isServer {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caTmpl, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		cPath := filepath.Join(dir, cn+".crt")
		kPath := filepath.Join(dir, cn+".key")
		if err := os.WriteFile(cPath, cPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(kPath, kPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(cPEM, kPEM)
		if err != nil {
			t.Fatal(err)
		}
		return cPath, kPath, pair
	}

	srvCert, srvKey, _ := issueCert("server", true)
	_, _, cliPair := issueCert("client", false)

	creds, err := loadGRPCServerTLS(srvCert, srvKey, caFile)
	if err != nil {
		t.Fatalf("loadGRPCServerTLS: %v", err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(creds))
	go srv.Serve(lis)
	defer srv.Stop()

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	// 1) Client with valid client cert succeeds TLS handshake
	okConn, err := tls.Dial("tcp", lis.Addr().String(), &tls.Config{
		RootCAs:      pool,
		Certificates: []tls.Certificate{cliPair},
	})
	if err != nil {
		t.Fatalf("expected mTLS dial with valid client cert to succeed: %v", err)
	}
	okConn.Close()

	// 2) Client without client cert must fail TLS handshake on read/write
	noCertConn, err := tls.Dial("tcp", lis.Addr().String(), &tls.Config{RootCAs: pool})
	if err == nil {
		// In TLS 1.3 the alert arrives on first read after handshake.
		noCertConn.SetDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 16)
		_, readErr := noCertConn.Read(buf)
		noCertConn.Close()
		if readErr == nil {
			t.Fatal("expected mTLS server to reject client without certificate")
		}
	}

	// Ensure unused credentials import check stays clean.
	var _ credentials.TransportCredentials = creds
}
