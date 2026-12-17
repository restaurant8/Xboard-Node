package selfupdate

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestVerifyReleaseRequiresMatchingPairAndPinnedSignature(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		dst := filepath.Join(dir, name)
		if err := os.WriteFile(dst, data, 0600); err != nil {
			t.Fatal(err)
		}
		return dst
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	public := write("public.pem", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	t.Setenv("XBOARD_RELEASE_PUBLIC_KEY", public)
	t.Setenv("XBOARD_RELEASE_MANIFEST", filepath.Join(dir, "SHA256SUMS"))
	node, ctl := []byte("node"), []byte("cli")
	pair := map[string]string{"node": write("node", node), "ctl": write("ctl", ctl)}
	verify := func(want bool) {
		t.Helper()
		if err := VerifyRelease("unused", pair); (err == nil) != want {
			t.Fatalf("want valid=%v, got %v", want, err)
		}
	}
	verify(false)
	manifest := []byte(fmt.Sprintf("%x  node\n%x  ctl\n", sha256.Sum256(node), sha256.Sum256(ctl)))
	write("SHA256SUMS", manifest)
	verify(false)
	hash := sha256.Sum256(manifest)
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, hash[:])
	if err != nil {
		t.Fatal(err)
	}
	write("SHA256SUMS.sig", sig)
	verify(true)
	write("ctl", []byte("changed"))
	verify(false)
	write("ctl", ctl)
	write("SHA256SUMS.sig", []byte("invalid"))
	verify(false)
	write("SHA256SUMS.sig", sig)
	write("SHA256SUMS", append(manifest, '\n'))
	verify(false)
	if _, ok := parseChecksums([]byte("aa  node\nbb  node\n")); ok {
		t.Fatal("duplicate checksum accepted")
	}
}
