package pgsim

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

const (
	// DefaultBinaryBaseURL is the base URL for GitHub Release pgsim CLI archives and SHA256SUMS.
	DefaultBinaryBaseURL = "https://github.com/binkynz/pgsim/releases/download"

	maxChecksumsBytes           = 1 * 1024 * 1024
	maxArchiveBytes             = 100 * 1024 * 1024
	maxBinaryBytes              = 100 * 1024 * 1024
	maxDecompressedArchiveBytes = 256 * 1024 * 1024
	defaultBinaryHTTPTimeout    = 2 * time.Minute
	maxBinaryHTTPRedirects      = 10
)

var semverRegexp = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)

type binaryConfig struct {
	version    string
	cacheDir   string
	baseURL    string
	httpClient *http.Client
	goos       string
	goarch     string
}

// BinaryOption configures EnsureBinary.
type BinaryOption func(*binaryConfig) error

// WithBinaryVersion sets the pgsim CLI version to resolve or download (default SDKVersion).
// A leading "v" prefix is accepted and normalized.
func WithBinaryVersion(version string) BinaryOption {
	return func(c *binaryConfig) error {
		normalized, err := normalizeBinaryVersion(version)
		if err != nil {
			return err
		}
		c.version = normalized
		return nil
	}
}

// WithBinaryCacheDir overrides the root cache directory (default os.UserCacheDir()).
// Binaries are stored at <cacheDir>/pgsim/v<version>/pgsim(.exe).
func WithBinaryCacheDir(dir string) BinaryOption {
	return func(c *binaryConfig) error {
		if strings.TrimSpace(dir) == "" {
			return errors.New("binary cache dir must not be empty")
		}
		c.cacheDir = dir
		return nil
	}
}

// WithBinaryBaseURL overrides DefaultBinaryBaseURL for downloading SHA256SUMS and archives.
func WithBinaryBaseURL(baseURL string) BinaryOption {
	return func(c *binaryConfig) error {
		if err := validateBaseURL(baseURL); err != nil {
			return err
		}
		c.baseURL = strings.TrimRight(baseURL, "/")
		return nil
	}
}

// WithBinaryHTTPClient overrides the HTTP client used by EnsureBinary.
// By default EnsureBinary uses a client with a bounded timeout that rejects
// HTTPS-to-HTTP redirect downgrades.
func WithBinaryHTTPClient(client *http.Client) BinaryOption {
	return func(c *binaryConfig) error {
		if client == nil {
			return errors.New("HTTP client must not be nil")
		}
		c.httpClient = client
		return nil
	}
}

// WithBinaryPlatform overrides the target GOOS/GOARCH used to select the release archive.
func WithBinaryPlatform(goos, goarch string) BinaryOption {
	return func(c *binaryConfig) error {
		if _, _, err := releaseArchiveSpec(goos, goarch, SDKVersion); err != nil {
			return err
		}
		c.goos = goos
		c.goarch = goarch
		return nil
	}
}

type archiveFormat string

const (
	archiveTarGz archiveFormat = "tar.gz"
	archiveZip   archiveFormat = "zip"
)

type archiveSpec struct {
	name   string
	format archiveFormat
	bin    string
}

func normalizeBinaryVersion(raw string) (string, error) {
	v := strings.TrimPrefix(raw, "v")
	if !semverRegexp.MatchString(v) {
		return "", fmt.Errorf("invalid pgsim binary version %q: expected semver X.Y.Z", raw)
	}
	return v, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func validateBaseURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("binary base URL must not be empty")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid binary base URL %q: %w", raw, err)
	}
	if (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
		return fmt.Errorf("invalid binary base URL %q: scheme must be http or https with non-empty host", raw)
	}
	if parsed.User != nil {
		return fmt.Errorf("invalid binary base URL %q: userinfo is not allowed", raw)
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("invalid binary base URL %q: query and fragment are not allowed", raw)
	}
	if parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname()) {
		return fmt.Errorf("invalid binary base URL %q: http is only permitted for loopback hosts", raw)
	}
	return nil
}

func defaultBinaryHTTPClient() *http.Client {
	return &http.Client{
		Timeout: defaultBinaryHTTPTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxBinaryHTTPRedirects {
				return fmt.Errorf("stopped after %d redirects", maxBinaryHTTPRedirects)
			}
			if req.URL.User != nil {
				return errors.New("redirect URL must not contain userinfo")
			}
			prev := via[len(via)-1]
			if prev.URL.Scheme == "https" && req.URL.Scheme != "https" {
				return fmt.Errorf("refusing redirect downgrade from https to %s", req.URL.Scheme)
			}
			return nil
		},
	}
}

func binaryFileName(goos string) string {
	if goos == "windows" {
		return "pgsim.exe"
	}
	return "pgsim"
}

func releaseArchiveSpec(goos, goarch, version string) (archiveSpec, string, error) {
	var target string
	var format archiveFormat
	switch goos + "/" + goarch {
	case "linux/amd64":
		target = "x86_64-unknown-linux-gnu"
		format = archiveTarGz
	case "linux/arm64":
		target = "aarch64-unknown-linux-gnu"
		format = archiveTarGz
	case "darwin/amd64":
		target = "x86_64-apple-darwin"
		format = archiveTarGz
	case "darwin/arm64":
		target = "aarch64-apple-darwin"
		format = archiveTarGz
	case "windows/amd64":
		target = "x86_64-pc-windows-msvc"
		format = archiveZip
	case "windows/arm64":
		target = "aarch64-pc-windows-msvc"
		format = archiveZip
	default:
		return archiveSpec{}, "", fmt.Errorf("unsupported platform %s/%s", goos, goarch)
	}

	bin := binaryFileName(goos)
	name := fmt.Sprintf("pgsim-%s-%s.%s", version, target, format)
	return archiveSpec{name: name, format: format, bin: bin}, target, nil
}

func cachedBinaryPath(cacheRoot, version, goos string) string {
	return filepath.Join(cacheRoot, "pgsim", "v"+version, binaryFileName(goos))
}

func isExecutableCachedFile(p, goos string) bool {
	info, err := os.Stat(p)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	if goos == "windows" {
		return true
	}
	return info.Mode()&0o111 != 0
}

// ResolveBinary locates the pgsim CLI binary without requiring Cargo.
//
// Precedence:
//  1. Explicit non-empty path (whitespace-only returns an error).
//  2. PGSIM_BIN environment variable (when set to empty/whitespace, returns an error).
//  3. Cached binary at <os.UserCacheDir()>/pgsim/v<SDKVersion>/pgsim(.exe) if present and executable.
//  4. Fallback "pgsim".
func ResolveBinary(explicit string) (string, error) {
	if explicit != "" {
		if strings.TrimSpace(explicit) == "" {
			return "", errors.New("sidecar binary path must not be empty")
		}
		return explicit, nil
	}

	if envBin, ok := os.LookupEnv("PGSIM_BIN"); ok {
		if strings.TrimSpace(envBin) == "" {
			return "", errors.New("PGSIM_BIN environment variable must not be empty")
		}
		return envBin, nil
	}

	if cacheRoot, err := os.UserCacheDir(); err == nil && cacheRoot != "" {
		cached := cachedBinaryPath(cacheRoot, SDKVersion, runtime.GOOS)
		if isExecutableCachedFile(cached, runtime.GOOS) {
			return cached, nil
		}
	}

	return "pgsim", nil
}

// EnsureBinary returns the path to a cached, SHA-256-verified pgsim CLI binary,
// downloading it from GitHub Releases (or WithBinaryBaseURL) on cache miss.
func EnsureBinary(ctx context.Context, opts ...BinaryOption) (string, error) {
	cfg := binaryConfig{
		version:    SDKVersion,
		baseURL:    DefaultBinaryBaseURL,
		httpClient: defaultBinaryHTTPClient(),
		goos:       runtime.GOOS,
		goarch:     runtime.GOARCH,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return "", err
		}
	}

	if cfg.cacheDir == "" {
		root, err := os.UserCacheDir()
		if err != nil {
			return "", fmt.Errorf("resolve user cache dir: %w", err)
		}
		cfg.cacheDir = root
	}

	spec, _, err := releaseArchiveSpec(cfg.goos, cfg.goarch, cfg.version)
	if err != nil {
		return "", err
	}

	destPath := cachedBinaryPath(cfg.cacheDir, cfg.version, cfg.goos)
	if isExecutableCachedFile(destPath, cfg.goos) {
		return destPath, nil
	}

	tag := "v" + cfg.version
	sumsURL := cfg.baseURL + "/" + tag + "/SHA256SUMS"
	archiveURL := cfg.baseURL + "/" + tag + "/" + spec.name

	sumsData, err := downloadBounded(ctx, cfg.httpClient, sumsURL, maxChecksumsBytes)
	if err != nil {
		return "", fmt.Errorf("download SHA256SUMS: %w", err)
	}

	expectedHex, err := lookupSHA256(sumsData, spec.name)
	if err != nil {
		return "", err
	}

	archiveData, err := downloadBounded(ctx, cfg.httpClient, archiveURL, maxArchiveBytes)
	if err != nil {
		return "", fmt.Errorf("download release archive %q: %w", spec.name, err)
	}

	actualSum := sha256.Sum256(archiveData)
	actualHex := hex.EncodeToString(actualSum[:])
	if subtle.ConstantTimeCompare([]byte(actualHex), []byte(expectedHex)) != 1 {
		return "", fmt.Errorf("SHA-256 mismatch for %q: got %s, want %s", spec.name, actualHex, expectedHex)
	}

	var binBytes []byte
	switch spec.format {
	case archiveTarGz:
		binBytes, err = extractBinaryTarGz(archiveData, spec.bin)
	case archiveZip:
		binBytes, err = extractBinaryZip(archiveData, spec.bin)
	default:
		err = fmt.Errorf("unsupported archive format %q", spec.format)
	}
	if err != nil {
		return "", err
	}

	if err := writeExecutableAtomic(destPath, binBytes); err != nil {
		return "", err
	}

	return destPath, nil
}

func downloadBounded(ctx context.Context, client *http.Client, targetURL string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, err
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s returned HTTP %d", targetURL, resp.StatusCode)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("response from %s exceeded maximum size of %d bytes", targetURL, maxBytes)
	}

	return data, nil
}

func lookupSHA256(sums []byte, archiveName string) (string, error) {
	var found string
	lines := strings.Split(string(sums), "\n")
	for i, rawLine := range lines {
		line := strings.TrimRight(rawLine, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		sep := strings.IndexAny(line, " \t")
		if sep <= 0 {
			return "", fmt.Errorf("malformed SHA256SUMS line %d", i+1)
		}
		digest := strings.ToLower(line[:sep])
		if len(digest) != sha256.Size*2 {
			return "", fmt.Errorf("invalid SHA-256 digest length on line %d", i+1)
		}
		if _, err := hex.DecodeString(digest); err != nil {
			return "", fmt.Errorf("invalid SHA-256 hex digest on line %d: %w", i+1, err)
		}

		rest := strings.TrimLeft(line[sep:], " \t")
		rest = strings.TrimPrefix(rest, "*")
		if rest == "" {
			return "", fmt.Errorf("missing filename on SHA256SUMS line %d", i+1)
		}
		if rest == archiveName {
			if found != "" && found != digest {
				return "", fmt.Errorf("conflicting SHA256SUMS entries for %q", archiveName)
			}
			found = digest
		}
	}

	if found == "" {
		return "", fmt.Errorf("SHA256SUMS missing entry for %q", archiveName)
	}

	return found, nil
}

func validateArchiveEntryPath(raw string) (string, error) {
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("invalid archive entry name %q", raw)
	}
	if strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "\\") {
		return "", fmt.Errorf("archive entry %q must not be absolute", raw)
	}
	// Reject Windows drive prefixes such as "C:".
	if len(raw) >= 2 && raw[1] == ':' && ((raw[0] >= 'a' && raw[0] <= 'z') || (raw[0] >= 'A' && raw[0] <= 'Z')) {
		return "", fmt.Errorf("archive entry %q must not contain drive prefix", raw)
	}
	slashed := strings.ReplaceAll(raw, "\\", "/")
	for _, seg := range strings.Split(slashed, "/") {
		if seg == ".." {
			return "", fmt.Errorf("archive entry %q contains path traversal", raw)
		}
	}
	cleaned := path.Clean(slashed)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("archive entry %q escapes extraction root", raw)
	}
	return cleaned, nil
}

func isTargetBinaryEntry(cleaned, binName string) bool {
	if cleaned == binName {
		return true
	}
	parts := strings.Split(cleaned, "/")
	return len(parts) == 2 && parts[0] != "" && parts[0] != "." && parts[1] == binName
}

func readBoundedBinary(r io.Reader, entryName string) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBinaryBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read archive entry %q: %w", entryName, err)
	}
	if int64(len(data)) > maxBinaryBytes {
		return nil, fmt.Errorf("archive entry %q exceeded maximum size of %d bytes", entryName, maxBinaryBytes)
	}
	return data, nil
}

type boundedDecompressReader struct {
	r     io.Reader
	limit int64
	read  int64
}

func (b *boundedDecompressReader) Read(p []byte) (int, error) {
	if b.read > b.limit {
		return 0, fmt.Errorf("decompressed archive exceeded maximum size of %d bytes", b.limit)
	}
	remaining := b.limit + 1 - b.read
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := b.r.Read(p)
	b.read += int64(n)
	if b.read > b.limit {
		return n, fmt.Errorf("decompressed archive exceeded maximum size of %d bytes", b.limit)
	}
	return n, err
}

func extractBinaryTarGz(archive []byte, binName string) ([]byte, error) {
	gzr, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		return nil, fmt.Errorf("open gzip archive: %w", err)
	}
	defer func() { _ = gzr.Close() }()

	tr := tar.NewReader(&boundedDecompressReader{
		r:     gzr,
		limit: maxDecompressedArchiveBytes,
	})
	var result []byte
	var found bool

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read tar archive: %w", err)
		}

		cleaned, err := validateArchiveEntryPath(hdr.Name)
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			return nil, fmt.Errorf("archive entry %q is a disallowed link", hdr.Name)
		}
		if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
			continue
		}
		if !isTargetBinaryEntry(cleaned, binName) {
			continue
		}
		if found {
			return nil, fmt.Errorf("archive contains duplicate %q entries", binName)
		}
		if hdr.Size > maxBinaryBytes {
			return nil, fmt.Errorf("archive entry %q exceeded maximum size of %d bytes", hdr.Name, maxBinaryBytes)
		}
		data, err := readBoundedBinary(tr, hdr.Name)
		if err != nil {
			return nil, err
		}
		result = data
		found = true
	}

	if !found {
		return nil, fmt.Errorf("archive does not contain %q", binName)
	}

	return result, nil
}

func extractBinaryZip(archive []byte, binName string) ([]byte, error) {
	zr, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return nil, fmt.Errorf("open zip archive: %w", err)
	}

	var result []byte
	var found bool

	for _, f := range zr.File {
		cleaned, err := validateArchiveEntryPath(f.Name)
		if err != nil {
			return nil, err
		}
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("archive entry %q is a disallowed symlink", f.Name)
		}
		if f.FileInfo().IsDir() {
			continue
		}
		if !isTargetBinaryEntry(cleaned, binName) {
			continue
		}
		if found {
			return nil, fmt.Errorf("archive contains duplicate %q entries", binName)
		}
		if f.UncompressedSize64 > uint64(maxBinaryBytes) {
			return nil, fmt.Errorf("archive entry %q exceeded maximum size of %d bytes", f.Name, maxBinaryBytes)
		}

		rc, err := f.Open()
		if err != nil {
			return nil, fmt.Errorf("open zip entry %q: %w", f.Name, err)
		}
		data, readErr := readBoundedBinary(rc, f.Name)
		_ = rc.Close()
		if readErr != nil {
			return nil, readErr
		}
		result = data
		found = true
	}

	if !found {
		return nil, fmt.Errorf("archive does not contain %q", binName)
	}

	return result, nil
}

func writeExecutableAtomic(destPath string, data []byte) error {
	destDir := filepath.Dir(destPath)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return fmt.Errorf("create binary cache dir %q: %w", destDir, err)
	}

	tmp, err := os.CreateTemp(destDir, ".pgsim-tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file in %q: %w", destDir, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp binary %q: %w", tmpPath, err)
	}
	if err := tmp.Chmod(0o755); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp binary %q: %w", tmpPath, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp binary %q: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp binary %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return fmt.Errorf("rename %q to %q: %w", tmpPath, destPath, err)
	}
	cleanup = false
	return nil
}
