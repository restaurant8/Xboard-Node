package selfupdate

import (
	"bufio"
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func readMetadata(url string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("invalid release metadata URL")
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("metadata request failed (%T)", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metadata request status %d", resp.StatusCode)
	}
	const maxSize = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	if err != nil || len(data) == 0 || len(data) > maxSize {
		return nil, fmt.Errorf("invalid release metadata")
	}
	return data, nil
}

func parseChecksums(data []byte) (map[string]string, bool) {
	sums := make(map[string]string)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		if len(fields) != 2 {
			return nil, false
		}
		name := filepath.Base(fields[1])
		if _, duplicate := sums[name]; duplicate {
			return nil, false
		}
		sums[name] = strings.ToLower(fields[0])
	}
	return sums, len(sums) > 0 && scanner.Err() == nil
}

// A local manifest allows an operator to supply an independently verified
// digest for an older release. A configured key always requires a signature.
func fetchChecksums(url string) (map[string]string, bool) {
	local := os.Getenv("XBOARD_RELEASE_MANIFEST")
	read := func(suffix string) ([]byte, error) {
		if local != "" {
			return os.ReadFile(local + suffix)
		}
		return readMetadata(url + suffix)
	}
	data, err := read("")
	if err != nil {
		return nil, false
	}
	keyPath := os.Getenv("XBOARD_RELEASE_PUBLIC_KEY")
	pinned := keyPath != ""
	if !pinned {
		keyPath = "/etc/xboard-node/release-public.pem"
	}
	key, err := os.ReadFile(keyPath)
	if !pinned && os.IsNotExist(err) {
		return parseChecksums(data)
	}
	if err != nil {
		return nil, false
	}
	block, _ := pem.Decode(key)
	if block == nil {
		return nil, false
	}
	public, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, false
	}
	rsaKey, ok := public.(*rsa.PublicKey)
	if !ok || rsaKey.N.BitLen() < 2048 {
		return nil, false
	}
	signature, err := read(".sig")
	digest := sha256.Sum256(data)
	if err != nil || rsa.VerifyPKCS1v15(rsaKey, crypto.SHA256, digest[:], signature) != nil {
		return nil, false
	}
	return parseChecksums(data)
}

// VerifyRelease validates the complete staged pair against the same manifest
// before either program is made executable.
func VerifyRelease(manifest string, artifacts map[string]string) error {
	sums, ok := fetchChecksums(manifest)
	if !ok {
		return fmt.Errorf("SHA256SUMS unavailable or invalid, check the manifest and any configured signature")
	}
	for artifact, path := range artifacts {
		if err := verifyChecksum(path, artifact, sums); err != nil {
			return err
		}
	}
	return nil
}
