package pgsim

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const helperModeEnv = "PGSIM_GO_HELPER_MODE"

func TestMain(m *testing.M) {
	if mode := os.Getenv(helperModeEnv); mode != "" {
		os.Exit(runHelperSidecar(mode, os.Args[1:]))
	}
	os.Exit(m.Run())
}

func runHelperSidecar(mode string, args []string) int {
	switch mode {
	case "wedged_rpc":
		rpcAddr := os.Getenv("PGSIM_GO_HELPER_RPC_ADDR")
		fmt.Printf(`{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:1","rpc_listen":%q}`+"\n", rpcAddr)
		time.Sleep(30 * time.Second)
		return 0

	case "stdout_line":
		fmt.Println(os.Getenv("PGSIM_GO_HELPER_LINE"))
		time.Sleep(5 * time.Second)
		return 0

	case "stderr_exit":
		fmt.Fprintln(os.Stderr, "startup-boom-line")
		return 1

	case "record_args":
		outPath := os.Getenv("PGSIM_GO_HELPER_ARGS_FILE")
		encoded, err := json.Marshal(args)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		if err := os.WriteFile(outPath, encoded, 0o600); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		return 1

	case "bad_proto":
		fmt.Println(`{"schema_version":1,"event":"ready","protocol_version":9,"pgsim_version":"9.9.9","proxy_listen":"127.0.0.1:1","rpc_listen":"127.0.0.1:2"}`)
		time.Sleep(5 * time.Second)
		return 0

	case "error_event_pre_ready":
		fmt.Println(`{"schema_version":1,"event":"error","error":{"code":"upstream_unreachable","message":"connection refused"}}`)
		time.Sleep(5 * time.Second)
		return 0

	case "error_event_mid_flight":
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		defer ln.Close()

		fmt.Printf(`{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:6432","rpc_listen":%q}`+"\n", ln.Addr().String())
		_ = os.Stdout.Sync()

		conn, err := ln.Accept()
		if err != nil {
			return 1
		}
		defer conn.Close()

		// Read one request and emit an error event instead of replying.
		scanner := bufio.NewScanner(conn)
		if scanner.Scan() {
			fmt.Println(`{"schema_version":1,"event":"error","error":{"code":"mid_flight_fail","message":"boom mid flight"}}`)
			_ = os.Stdout.Sync()
		}
		time.Sleep(10 * time.Second)
		return 0

	case "mock_ok", "error_event_post_ready":
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		defer ln.Close()

		fmt.Printf(`{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:6432","rpc_listen":%q}`+"\n", ln.Addr().String())
		_ = os.Stdout.Sync()

		for {
			conn, err := ln.Accept()
			if err != nil {
				return 1
			}
			shutdown := handleHelperRPCConn(conn)
			_ = conn.Close()
			if shutdown {
				break
			}
		}

		if mode == "error_event_post_ready" {
			fmt.Println(`{"schema_version":1,"event":"error","error":{"code":"runtime_fail","message":"boom after ready"}}`)
			return 0
		}

		if custom := os.Getenv("PGSIM_GO_HELPER_COMPLETED_LINE"); custom != "" {
			fmt.Println(custom)
		} else {
			fmt.Println(`{"schema_version":1,"event":"completed","trace":{"format_version":1},"observed_sites":[],"faults_fired":[],"deadlocks":[[1,2]],"choices":[],"coverage_features":3,"duration_ms":42}`)
		}
		return 0

	case "cli_json":
		fmt.Println(os.Getenv("PGSIM_GO_HELPER_STDOUT"))
		if rawCode := os.Getenv("PGSIM_GO_HELPER_EXIT_CODE"); rawCode != "" {
			var code int
			if _, err := fmt.Sscanf(rawCode, "%d", &code); err == nil {
				return code
			}
		}
		return 0

	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		return 2
	}
}

func handleHelperRPCConn(conn net.Conn) bool {
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		var req typedMockRequest
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			return false
		}
		_, _ = conn.Write([]byte(`{"status":"ok"}` + "\n"))
		if req.Op == "shutdown" {
			return true
		}
	}
	return false
}

func testExecutable(t testing.TB) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	return exe
}

func mustParseEndpoint(t testing.TB, raw string) Endpoint {
	t.Helper()
	ep, err := ParseEndpoint(raw)
	if err != nil {
		t.Fatalf("ParseEndpoint(%q): %v", raw, err)
	}
	return ep
}

func mustParseHostPort(t testing.TB, raw string) HostPort {
	t.Helper()
	hp, err := ParseHostPort(raw)
	if err != nil {
		t.Fatalf("ParseHostPort(%q): %v", raw, err)
	}
	return hp
}

func mustParseLabel(t testing.TB, raw string) CheckpointLabel {
	t.Helper()
	label, err := ParseCheckpointLabel(raw)
	if err != nil {
		t.Fatalf("ParseCheckpointLabel(%q): %v", raw, err)
	}
	return label
}

func mustNewDomain(t testing.TB, n int) ChoiceDomain {
	t.Helper()
	d, err := NewChoiceDomain(n)
	if err != nil {
		t.Fatalf("NewChoiceDomain(%d): %v", n, err)
	}
	return d
}

type typedMockRequest struct {
	Op              string    `json:"op"`
	ProtocolVersion *uint32   `json:"protocol_version,omitempty"`
	SDK             *string   `json:"sdk,omitempty"`
	SDKVersion      *string   `json:"sdk_version,omitempty"`
	Worker          *WorkerID `json:"worker,omitempty"`
	Label           *string   `json:"label,omitempty"`
	DomainLen       *int      `json:"domain_len,omitempty"`
	DeltaUs         *uint64   `json:"delta_us,omitempty"`
	Raw             []byte    `json:"-"`
}

type mockRPCServer struct {
	listener net.Listener
	mu       sync.Mutex
	requests []typedMockRequest
	wg       sync.WaitGroup
}

func startMockRPCServer(t *testing.T, handler func(req typedMockRequest) any) *mockRPCServer {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock rpc: %v", err)
	}
	srv := &mockRPCServer{listener: ln}
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			srv.wg.Add(1)
			go func(c net.Conn) {
				defer srv.wg.Done()
				defer c.Close()
				scanner := bufio.NewScanner(c)
				for scanner.Scan() {
					line := bytes.TrimSpace(scanner.Bytes())
					if len(line) == 0 {
						continue
					}
					var req typedMockRequest
					if err := json.Unmarshal(line, &req); err != nil {
						return
					}
					req.Raw = bytes.Clone(line)
					srv.mu.Lock()
					srv.requests = append(srv.requests, req)
					srv.mu.Unlock()
					resp := handler(req)
					if resp == nil {
						continue
					}
					var out []byte
					if raw, ok := resp.(json.RawMessage); ok {
						out = bytes.Clone(raw)
					} else {
						out, err = json.Marshal(resp)
						if err != nil {
							return
						}
					}
					out = append(out, '\n')
					if _, err := c.Write(out); err != nil {
						return
					}
					if req.Op == "shutdown" {
						return
					}
				}
			}(conn)
		}
	}()
	return srv
}

func (s *mockRPCServer) addr() HostPort {
	hp, err := ParseHostPort(s.listener.Addr().String())
	if err != nil {
		panic(err)
	}
	return hp
}

func (s *mockRPCServer) ops() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.requests))
	for _, r := range s.requests {
		out = append(out, r.Op)
	}
	return out
}

func (s *mockRPCServer) rawRequests() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, len(s.requests))
	for i, r := range s.requests {
		out[i] = bytes.Clone(r.Raw)
	}
	return out
}

func (s *mockRPCServer) close() {
	_ = s.listener.Close()
	s.wg.Wait()
}

func TestHostPortParsingAndRoundTrip(t *testing.T) {
	var zero HostPort
	if !zero.IsZero() || zero.String() != "" {
		t.Fatalf("zero HostPort mismatch: isZero=%v str=%q", zero.IsZero(), zero.String())
	}

	hp := mustParseHostPort(t, "127.0.0.1:6432")
	if hp.Host() != "127.0.0.1" || hp.Port() != 6432 || hp.String() != "127.0.0.1:6432" || hp.IsZero() {
		t.Fatalf("unexpected ipv4 HostPort: %+v", hp)
	}

	hpV6 := mustParseHostPort(t, "[::1]:6433")
	if hpV6.Host() != "::1" || hpV6.Port() != 6433 || hpV6.String() != "[::1]:6433" {
		t.Fatalf("unexpected ipv6 HostPort: %+v", hpV6)
	}

	bracketed, err := NewHostPort("[::1]", 7000)
	if err != nil || bracketed.String() != "[::1]:7000" {
		t.Fatalf("NewHostPort([::1], 7000) = (%q, %v)", bracketed, err)
	}

	for _, bad := range []string{"", "127.0.0.1", "::1:6432", "[::1:6432", "[::1]", ":6432", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:pg"} {
		if _, err := ParseHostPort(bad); !errors.Is(err, ErrInvalidHostPort) {
			t.Errorf("ParseHostPort(%q) err = %v, want ErrInvalidHostPort", bad, err)
		}
	}
	for _, tc := range []struct {
		host string
		port int
	}{
		{"", 5432},
		{"[]", 5432},
		{"127.0.0.1", 0},
		{"127.0.0.1", 65536},
	} {
		if _, err := NewHostPort(tc.host, tc.port); !errors.Is(err, ErrInvalidHostPort) {
			t.Errorf("NewHostPort(%q, %d) err = %v, want ErrInvalidHostPort", tc.host, tc.port, err)
		}
	}
}

func TestEndpointParsingAndRewrite(t *testing.T) {
	var zero Endpoint
	if !zero.IsZero() || zero.String() != "" {
		t.Fatalf("zero Endpoint mismatch: isZero=%v str=%q", zero.IsZero(), zero.String())
	}

	orig := mustParseEndpoint(t, "postgres://alice:p%40ss%3Aword@127.0.0.1:5439/app?sslmode=disable&application_name=old#frag")
	if orig.HostPort().String() != "127.0.0.1:5439" {
		t.Fatalf("orig.HostPort = %q, want 127.0.0.1:5439", orig.HostPort())
	}
	if orig.String() != "postgres://alice:p%40ss%3Aword@127.0.0.1:5439/app?sslmode=disable&application_name=old#frag" {
		t.Fatalf("roundtrip mismatch: %q", orig.String())
	}

	rewritten := orig.Rewrite(mustParseHostPort(t, "127.0.0.1:6432"), "pgsim:7")
	want := "postgres://alice:p%40ss%3Aword@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:7#frag"
	if rewritten.String() != want {
		t.Fatalf("rewritten = %q, want %q", rewritten.String(), want)
	}
	// Ensure original Endpoint was not mutated.
	if orig.HostPort().Port() != 5439 || !strings.Contains(orig.String(), "application_name=old") {
		t.Fatalf("orig mutated after Rewrite: %q", orig.String())
	}

	defaultPort := mustParseEndpoint(t, "postgresql://postgres@[::1]/postgres")
	if defaultPort.HostPort().String() != "[::1]:5432" {
		t.Fatalf("default port mismatch: %q", defaultPort.HostPort())
	}

	for _, bad := range []string{
		"http://127.0.0.1:5432/db",
		"postgres://2001:db8::1/db",
		"postgres://[::1/db",
		"postgres://127.0.0.1:99999/db",
		"postgres:///db",
	} {
		if _, err := ParseEndpoint(bad); !errors.Is(err, ErrInvalidEndpoint) {
			t.Errorf("ParseEndpoint(%q) err = %v, want ErrInvalidEndpoint", bad, err)
		}
		if _, err := RewriteEndpointWithAppName(bad, "127.0.0.1", 6432, "pgsim:1"); !errors.Is(err, ErrInvalidEndpoint) {
			t.Errorf("RewriteEndpointWithAppName(%q) err = %v, want ErrInvalidEndpoint", bad, err)
		}
	}
}

func TestSpecVectorURLRewrite(t *testing.T) {
	rawURL, err := os.ReadFile(filepath.Join("..", "..", "spec", "vectors", "url-rewrite.json"))
	if err != nil {
		t.Fatalf("read url-rewrite.json: %v", err)
	}
	var urlDoc struct {
		ParseHostPort []struct {
			Name string `json:"name"`
			Addr string `json:"addr"`
			OK   bool   `json:"ok"`
			Host string `json:"host"`
			Port int    `json:"port"`
		} `json:"parse_host_port"`
		RewriteEndpoint []struct {
			Name     string `json:"name"`
			URL      string `json:"url"`
			Host     string `json:"host"`
			Port     int    `json:"port"`
			AppName  string `json:"app_name"`
			OK       bool   `json:"ok"`
			Expected string `json:"expected"`
		} `json:"rewrite_endpoint"`
	}
	if err := json.Unmarshal(rawURL, &urlDoc); err != nil {
		t.Fatalf("unmarshal url-rewrite.json: %v", err)
	}

	for _, c := range urlDoc.ParseHostPort {
		hp, err := ParseHostPort(c.Addr)
		if c.OK {
			if err != nil || hp.Host() != c.Host || hp.Port() != c.Port {
				t.Errorf("parse_host_port/%s: got (%+v, %v), want (%q, %d, nil)", c.Name, hp, err, c.Host, c.Port)
			}
		} else if !errors.Is(err, ErrInvalidHostPort) {
			t.Errorf("parse_host_port/%s: err = %v, want ErrInvalidHostPort", c.Name, err)
		}
	}

	for _, c := range urlDoc.RewriteEndpoint {
		got, err := RewriteEndpointWithAppName(c.URL, c.Host, c.Port, c.AppName)
		if c.OK {
			if err != nil || got != c.Expected {
				t.Errorf("rewrite_endpoint/%s: got (%q, %v), want (%q, nil)", c.Name, got, err, c.Expected)
			}
		} else if !errors.Is(err, ErrInvalidEndpoint) {
			t.Errorf("rewrite_endpoint/%s: err = %v, want ErrInvalidEndpoint", c.Name, err)
		}
	}
}

func TestSpecVectorEnvParse(t *testing.T) {
	rawEnv, err := os.ReadFile(filepath.Join("..", "..", "spec", "vectors", "env-parse.json"))
	if err != nil {
		t.Fatalf("read env-parse.json: %v", err)
	}
	var envDoc struct {
		PgsimWorkers []struct {
			Name    string     `json:"name"`
			Raw     *string    `json:"raw"`
			OK      bool       `json:"ok"`
			Workers []WorkerID `json:"workers"`
		} `json:"pgsim_workers"`
	}
	if err := json.Unmarshal(rawEnv, &envDoc); err != nil {
		t.Fatalf("unmarshal env-parse.json: %v", err)
	}

	for _, c := range envDoc.PgsimWorkers {
		lookup := func(key string) (string, bool) {
			if key == "PGSIM_WORKERS" && c.Raw != nil {
				return *c.Raw, true
			}
			return "", false
		}
		filter, err := ParseWorkerFilterEnv(lookup)
		if !c.OK {
			if !errors.Is(err, ErrInvalidEnv) {
				t.Errorf("env-parse/%s: err = %v, want ErrInvalidEnv", c.Name, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("env-parse/%s: unexpected error: %v", c.Name, err)
			continue
		}
		if c.Workers == nil {
			if !filter.IsAll() || filter.IDs() != nil || !filter.Allows(42) {
				t.Errorf("env-parse/%s: expected IsAll=true", c.Name)
			}
			continue
		}
		if filter.IsAll() {
			t.Errorf("env-parse/%s: expected IsAll=false", c.Name)
			continue
		}
		ids := filter.IDs()
		if !reflect.DeepEqual(ids, c.Workers) {
			t.Errorf("env-parse/%s: got %v, want %v", c.Name, ids, c.Workers)
		}
		// Verify IDs returns a defensive copy.
		if len(ids) > 0 {
			ids[0] = 999999
			if filter.IDs()[0] == 999999 {
				t.Errorf("env-parse/%s: IDs() did not return defensive copy", c.Name)
			}
		}
	}
}

func TestSpecVectorRPCFraming(t *testing.T) {
	rawRPC, err := os.ReadFile(filepath.Join("..", "..", "spec", "vectors", "rpc-framing.json"))
	if err != nil {
		t.Fatalf("read rpc-framing.json: %v", err)
	}
	var rpcDoc struct {
		ProtocolVersion uint32 `json:"protocol_version"`
		Requests        []struct {
			Name    string          `json:"name"`
			Payload json.RawMessage `json:"payload"`
		} `json:"requests"`
		Responses []struct {
			Name    string          `json:"name"`
			Payload json.RawMessage `json:"payload"`
		} `json:"responses"`
	}
	if err := json.Unmarshal(rawRPC, &rpcDoc); err != nil {
		t.Fatalf("unmarshal rpc-framing.json: %v", err)
	}
	if rpcDoc.ProtocolVersion != ProtocolVersion {
		t.Fatalf("rpc-framing protocol_version = %d, want %d", rpcDoc.ProtocolVersion, ProtocolVersion)
	}

	respByName := make(map[string]json.RawMessage, len(rpcDoc.Responses))
	for _, entry := range rpcDoc.Responses {
		var compact bytes.Buffer
		if err := json.Compact(&compact, entry.Payload); err != nil {
			t.Fatalf("compact response %s: %v", entry.Name, err)
		}
		respByName[entry.Name] = compact.Bytes()
	}

	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		switch req.Op {
		case "hello":
			if req.SDK == nil {
				return respByName["error"]
			}
			return respByName["hello"]
		case "choose":
			return respByName["choice"]
		case "status":
			return respByName["status"]
		default:
			return respByName["ok"]
		}
	})
	defer srv.close()

	ctx := context.Background()
	rpc, err := DialControlRPC(ctx, srv.addr())
	if err != nil {
		t.Fatalf("DialControlRPC: %v", err)
	}
	defer rpc.Close()

	wantRaw := make([]map[string]any, 0, len(rpcDoc.Requests))
	for _, entry := range rpcDoc.Requests {
		var wantObj map[string]any
		if err := json.Unmarshal(entry.Payload, &wantObj); err != nil {
			t.Fatalf("unmarshal want payload %s: %v", entry.Name, err)
		}
		wantRaw = append(wantRaw, wantObj)

		var req typedMockRequest
		if err := json.Unmarshal(entry.Payload, &req); err != nil {
			t.Fatalf("unmarshal request vector %s: %v", entry.Name, err)
		}
		switch entry.Name {
		case "hello":
			hello, err := rpc.Hello(ctx, *req.SDK, *req.SDKVersion)
			if err != nil || hello.ProtocolVersion != ProtocolVersion || hello.PgsimVersion != "0.1.0-dev" {
				t.Fatalf("rpc vector hello = (%+v, %v)", hello, err)
			}
		case "hello_minimal":
			_, err := rpc.Hello(ctx, "", "")
			var rpcErr *ControlRPCError
			if !errors.As(err, &rpcErr) || rpcErr.Op != "hello" || rpcErr.Status != "error" || !strings.Contains(rpcErr.Message, "999") {
				t.Fatalf("rpc vector hello_minimal err = %v", err)
			}
		case "register":
			if err := rpc.Register(ctx, *req.Worker); err != nil {
				t.Fatalf("rpc vector register: %v", err)
			}
		case "checkpoint":
			if err := rpc.Checkpoint(ctx, *req.Worker, mustParseLabel(t, *req.Label)); err != nil {
				t.Fatalf("rpc vector checkpoint: %v", err)
			}
		case "parked":
			if err := rpc.Parked(ctx, *req.Worker); err != nil {
				t.Fatalf("rpc vector parked: %v", err)
			}
		case "unparked":
			if err := rpc.Unparked(ctx, *req.Worker); err != nil {
				t.Fatalf("rpc vector unparked: %v", err)
			}
		case "done":
			if err := rpc.Done(ctx, *req.Worker); err != nil {
				t.Fatalf("rpc vector done: %v", err)
			}
		case "choose":
			got, err := rpc.Choose(ctx, *req.Worker, mustNewDomain(t, *req.DomainLen))
			if err != nil || got != 2 {
				t.Fatalf("rpc vector choose = (%d, %v), want (2, nil)", got, err)
			}
		case "status":
			st, err := rpc.Status(ctx)
			if err != nil || st.Step != 14 || st.Workers[1] != WorkerStateRunnable || st.Workers[2] != WorkerStateDone {
				t.Fatalf("rpc vector status = (%+v, %v)", st, err)
			}
		case "shutdown":
			if err := rpc.Shutdown(ctx); err != nil {
				t.Fatalf("rpc vector shutdown: %v", err)
			}
		default:
			t.Fatalf("unhandled rpc-framing request vector %q", entry.Name)
		}
	}

	rawReqs := srv.rawRequests()
	if len(rawReqs) != len(wantRaw) {
		t.Fatalf("got %d requests, want %d", len(rawReqs), len(wantRaw))
	}
	for i, raw := range rawReqs {
		var gotObj map[string]any
		if err := json.Unmarshal(raw, &gotObj); err != nil {
			t.Fatalf("unmarshal got[%d]: %v", i, err)
		}
		if !reflect.DeepEqual(gotObj, wantRaw[i]) {
			t.Fatalf("request[%d] = %#v, want %#v", i, gotObj, wantRaw[i])
		}
	}
}

func TestWorkerIDAndFilterTypes(t *testing.T) {
	id, err := ParseWorkerID("4294967295")
	if err != nil || id != math.MaxUint32 || id.ApplicationName() != "pgsim:4294967295" || id.String() != "4294967295" {
		t.Fatalf("ParseWorkerID max u32 = (%v, %v)", id, err)
	}
	for _, bad := range []string{"", " 1", "1 ", "+1", "-1", "w1", "4294967296"} {
		if _, err := ParseWorkerID(bad); !errors.Is(err, ErrInvalidWorkerID) {
			t.Errorf("ParseWorkerID(%q) err = %v, want ErrInvalidWorkerID", bad, err)
		}
	}
	if _, err := ParseWorkerFilter("1, w2"); !errors.Is(err, ErrInvalidEnv) || !errors.Is(err, ErrInvalidWorkerID) {
		t.Errorf("ParseWorkerFilter err = %v, want ErrInvalidEnv + ErrInvalidWorkerID", err)
	}
}

func TestHarnessEnvParsing(t *testing.T) {
	envMap := map[string]string{
		"PGSIM_RPC_ADDR":     "127.0.0.1:9001",
		"PGSIM_PROXY_ADDR":   "127.0.0.1:6432",
		"PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
		"PGSIM_RUN_INDEX":    "2",
		"PGSIM_PHASE":        "shrink",
		"PGSIM_WORKERS":      "3, 1",
	}
	env, err := ParseHarnessEnv(func(k string) (string, bool) {
		v, ok := envMap[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("ParseHarnessEnv: %v", err)
	}
	if env.RPCAddr().String() != "127.0.0.1:9001" || env.ProxyAddr().String() != "127.0.0.1:6432" {
		t.Fatalf("unexpected addrs: %s / %s", env.RPCAddr(), env.ProxyAddr())
	}
	if env.UpstreamURL().String() != "postgres://postgres@127.0.0.1:5432/db" || env.ProxyURL().String() != env.UpstreamURL().String() {
		t.Fatalf("unexpected urls: %s / %s", env.UpstreamURL(), env.ProxyURL())
	}
	if env.RunIndex() != 2 || env.Phase() != "shrink" || !reflect.DeepEqual(env.Workers().IDs(), []WorkerID{1, 3}) {
		t.Fatalf("unexpected metadata: idx=%d phase=%q workers=%v", env.RunIndex(), env.Phase(), env.Workers().IDs())
	}

	for _, badIdx := range []string{"", "+1", "-1", "1_0", " 1"} {
		badEnv := map[string]string{
			"PGSIM_RPC_ADDR":     "127.0.0.1:9001",
			"PGSIM_PROXY_ADDR":   "127.0.0.1:6432",
			"PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
			"PGSIM_RUN_INDEX":    badIdx,
		}
		if _, err := ParseHarnessEnv(func(k string) (string, bool) {
			v, ok := badEnv[k]
			return v, ok
		}); !errors.Is(err, ErrInvalidEnv) {
			t.Errorf("PGSIM_RUN_INDEX=%q err = %v, want ErrInvalidEnv", badIdx, err)
		}
	}

	if _, err := ParseHarnessEnv(func(k string) (string, bool) {
		return "", false
	}); !errors.Is(err, ErrInvalidEnv) {
		t.Fatalf("missing env err = %v, want ErrInvalidEnv", err)
	}
}

func TestEnumValidation(t *testing.T) {
	for _, valid := range []FaultPolicy{FaultPolicyStrict, FaultPolicyPermissive} {
		got, err := ParseFaultPolicy(valid.String())
		if err != nil || got != valid || !got.Valid() {
			t.Errorf("ParseFaultPolicy(%q) = (%q, %v)", valid, got, err)
		}
	}
	if _, err := ParseFaultPolicy("loose"); err == nil {
		t.Error("expected error for invalid FaultPolicy")
	}

	for _, valid := range []DivergenceMode{DivergenceStrict, DivergenceFallback} {
		got, err := ParseDivergenceMode(valid.String())
		if err != nil || got != valid || !got.Valid() {
			t.Errorf("ParseDivergenceMode(%q) = (%q, %v)", valid, got, err)
		}
	}
	if _, err := ParseDivergenceMode("ignore"); err == nil {
		t.Error("expected error for invalid DivergenceMode")
	}

	for _, valid := range []AttributionMode{
		AttributionModeExplicit,
		AttributionModeDynamicSession,
		AttributionModeAutoAssign,
	} {
		got, err := ParseAttributionMode(valid.String())
		if err != nil || got != valid || !got.Valid() {
			t.Errorf("ParseAttributionMode(%q) = (%q, %v)", valid, got, err)
		}
	}
	for _, invalid := range []string{"", "implicit", "auto-assign"} {
		if _, err := ParseAttributionMode(invalid); err == nil {
			t.Errorf("expected error for invalid AttributionMode %q", invalid)
		}
		if AttributionMode(invalid).Valid() {
			t.Errorf("expected AttributionMode(%q).Valid() to be false", invalid)
		}
	}

	for _, valid := range []WorkerState{
		WorkerStateRunnable,
		WorkerStateInFlight,
		WorkerStateBlocked,
		WorkerStateParked,
		WorkerStateTerminating,
		WorkerStateDone,
	} {
		got, err := ParseWorkerState(valid.String())
		if err != nil || got != valid || !got.Valid() {
			t.Errorf("ParseWorkerState(%q) = (%q, %v)", valid, got, err)
		}
	}
	if _, err := ParseWorkerState("mystery"); err == nil {
		t.Error("expected error for invalid WorkerState")
	}
}

func TestCheckpointLabelAndChoiceDomain(t *testing.T) {
	label := mustParseLabel(t, "after_begin")
	if label.String() != "after_begin" || label.IsZero() {
		t.Fatalf("unexpected label: %+v", label)
	}
	for _, bad := range []string{"", "a\nb", "a\x00b", "a\x7fb", strings.Repeat("x", MaxCheckpointLabelBytes+1)} {
		if _, err := ParseCheckpointLabel(bad); !errors.Is(err, ErrInvalidCheckpointLabel) {
			t.Errorf("ParseCheckpointLabel(%q) err = %v, want ErrInvalidCheckpointLabel", bad, err)
		}
	}

	if _, err := NewChoiceDomain(0); !errors.Is(err, ErrInvalidChoiceDomain) {
		t.Errorf("NewChoiceDomain(0) err = %v, want ErrInvalidChoiceDomain", err)
	}
	if _, _, err := NewChoiceRange(5, 5); !errors.Is(err, ErrInvalidChoiceDomain) {
		t.Errorf("NewChoiceRange(5, 5) err = %v, want ErrInvalidChoiceDomain", err)
	}
	if _, _, err := NewChoiceRange(7, 2); !errors.Is(err, ErrInvalidChoiceDomain) {
		t.Errorf("NewChoiceRange(7, 2) err = %v, want ErrInvalidChoiceDomain", err)
	}
	if _, _, err := NewChoiceRange(math.MinInt, 10); !errors.Is(err, ErrInvalidChoiceDomain) {
		t.Errorf("NewChoiceRange overflow err = %v, want ErrInvalidChoiceDomain", err)
	}
}

func TestControlRPCRoundtrip(t *testing.T) {
	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		switch req.Op {
		case "choose":
			if req.DomainLen == nil {
				return map[string]any{"status": "error", "message": "missing domain_len"}
			}
			dlen := *req.DomainLen
			if dlen == 99 {
				return map[string]any{"status": "error", "message": "simulated failure"}
			}
			return map[string]any{"status": "choice", "value": dlen - 1}
		case "status":
			return map[string]any{
				"status":  "status",
				"workers": map[string]string{"1": "runnable", "2": "done"},
				"step":    14,
			}
		default:
			return map[string]any{"status": "ok"}
		}
	})
	defer srv.close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rpc, err := DialControlRPC(ctx, srv.addr())
	if err != nil {
		t.Fatalf("dial rpc: %v", err)
	}
	defer rpc.Close()

	if err := rpc.Register(ctx, 1); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := rpc.Parked(ctx, 1); err != nil {
		t.Fatalf("parked: %v", err)
	}
	if err := rpc.Unparked(ctx, 1); err != nil {
		t.Fatalf("unparked: %v", err)
	}
	choice, err := rpc.Choose(ctx, 1, mustNewDomain(t, 3))
	if err != nil || choice != 2 {
		t.Fatalf("choose = (%d, %v), want (2, nil)", choice, err)
	}
	status, err := rpc.Status(ctx)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if status.Step != 14 {
		t.Fatalf("status.Step = %d, want 14", status.Step)
	}
	wantWorkers := map[WorkerID]WorkerState{1: WorkerStateRunnable, 2: WorkerStateDone}
	if !reflect.DeepEqual(status.Workers, wantWorkers) {
		t.Fatalf("status.Workers = %v, want %v", status.Workers, wantWorkers)
	}

	_, err = rpc.Choose(ctx, 1, mustNewDomain(t, 99))
	var rpcErr *ControlRPCError
	if !errors.As(err, &rpcErr) || rpcErr.Op != "choose" || rpcErr.Status != "error" || !strings.Contains(rpcErr.Message, "simulated failure") {
		t.Fatalf("expected ControlRPCError with Status='error' and simulated failure, got %v", err)
	}

	if err := rpc.Done(ctx, 1); err != nil {
		t.Fatalf("done: %v", err)
	}
	if err := rpc.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	wantOps := []string{"register", "parked", "unparked", "choose", "status", "choose", "done", "shutdown"}
	if got := srv.ops(); !reflect.DeepEqual(got, wantOps) {
		t.Fatalf("ops = %v, want %v", got, wantOps)
	}
}

func TestControlRPCProtocolVersionMismatch(t *testing.T) {
	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		return map[string]any{
			"status":           "hello",
			"protocol_version": 999,
			"pgsim_version":    "9.9.9",
			"capabilities":     []string{},
		}
	})
	defer srv.close()

	ctx := context.Background()
	rpc, err := DialControlRPC(ctx, srv.addr())
	if err != nil {
		t.Fatalf("DialControlRPC: %v", err)
	}
	defer rpc.Close()

	_, err = rpc.Hello(ctx, "go", SDKVersion)
	var protoErr *ProtocolVersionError
	var rpcErr *ControlRPCError
	if !errors.As(err, &rpcErr) || !errors.As(err, &protoErr) {
		t.Fatalf("expected ControlRPCError wrapping ProtocolVersionError, got %T: %v", err, err)
	}
	if protoErr.ServerVersion != 999 || protoErr.ExpectedVersion != ProtocolVersion || protoErr.Source != "rpc" {
		t.Fatalf("unexpected ProtocolVersionError: %+v", protoErr)
	}
}

func TestControlRPCValidationAndOptions(t *testing.T) {
	if _, err := DialControlRPC(context.Background(), HostPort{}); !errors.Is(err, ErrInvalidHostPort) {
		t.Fatalf("zero addr err = %v, want ErrInvalidHostPort", err)
	}
	if _, err := DialControlRPC(context.Background(), mustParseHostPort(t, "127.0.0.1:1"), WithRPCMaxLineBytes(0)); err == nil {
		t.Fatal("expected error for WithRPCMaxLineBytes(0)")
	}
	if _, err := DialControlRPC(context.Background(), mustParseHostPort(t, "127.0.0.1:1"), WithRPCTimeout(-time.Second)); err == nil {
		t.Fatal("expected error for negative WithRPCTimeout")
	}

	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		if req.Op == "status" {
			return map[string]any{
				"status":  "status",
				"workers": map[string]string{"1": "invalid_state"},
				"step":    1,
			}
		}
		return map[string]any{"status": "ok"}
	})
	defer srv.close()

	ctx := context.Background()
	rpc, err := DialControlRPC(ctx, srv.addr(), WithRPCTimeout(time.Second), WithRPCMaxLineBytes(1024*1024))
	if err != nil {
		t.Fatalf("DialControlRPC: %v", err)
	}
	defer rpc.Close()

	if err := rpc.SetTimeout(-time.Millisecond); err == nil {
		t.Error("expected error for negative SetTimeout")
	}
	if err := rpc.SetMaxLineBytes(0); err == nil {
		t.Error("expected error for SetMaxLineBytes(0)")
	}
	if err := rpc.Checkpoint(ctx, 1, CheckpointLabel{}); !errors.Is(err, ErrInvalidCheckpointLabel) {
		t.Errorf("zero label err = %v, want ErrInvalidCheckpointLabel", err)
	}
	if _, err := rpc.Choose(ctx, 1, ChoiceDomain{}); !errors.Is(err, ErrInvalidChoiceDomain) {
		t.Errorf("zero domain err = %v, want ErrInvalidChoiceDomain", err)
	}
	if _, err := rpc.Status(ctx); err == nil || !strings.Contains(err.Error(), "invalid worker state") {
		t.Errorf("invalid status worker state err = %v", err)
	}
}

func TestControlRPCPoisonsConnectionOnTimeout(t *testing.T) {
	calls := 0
	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		calls++
		if calls == 1 {
			time.Sleep(120 * time.Millisecond)
			return map[string]any{"status": "choice", "value": 0}
		}
		return map[string]any{"status": "choice", "value": 4}
	})
	defer srv.close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rpc, err := DialControlRPC(ctx, srv.addr(), WithRPCTimeout(30*time.Millisecond))
	if err != nil {
		t.Fatalf("dial rpc: %v", err)
	}
	defer rpc.Close()

	_, err = rpc.Choose(ctx, 1, mustNewDomain(t, 2))
	var rpcErr *ControlRPCError
	if !errors.As(err, &rpcErr) {
		t.Fatalf("expected ControlRPCError on timeout, got %T: %v", err, err)
	}

	time.Sleep(150 * time.Millisecond)
	_ = rpc.SetTimeout(time.Second)
	_, err = rpc.Choose(ctx, 1, mustNewDomain(t, 5))
	if !errors.Is(err, ErrClientClosed) {
		t.Fatalf("expected ErrClientClosed after timeout poisoning, got %v", err)
	}
}

func TestControlRPCPoisonsStream(t *testing.T) {
	for _, tc := range []struct {
		name         string
		maxLineBytes int
		reply        string
	}{
		{name: "bad_json", maxLineBytes: 0, reply: "not-json\n"},
		{name: "null_json", maxLineBytes: 0, reply: "null\n"},
		{name: "oversized_line", maxLineBytes: 64, reply: strings.Repeat("x", 128) + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			defer ln.Close()

			go func() {
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				defer conn.Close()
				reader := bufio.NewReader(conn)
				_, _ = reader.ReadString('\n')
				_, _ = conn.Write([]byte(tc.reply))
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var opts []RPCOption
			if tc.maxLineBytes > 0 {
				opts = append(opts, WithRPCMaxLineBytes(tc.maxLineBytes))
			}
			rpc, err := DialControlRPC(ctx, mustParseHostPort(t, ln.Addr().String()), opts...)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer rpc.Close()

			_, err = rpc.Status(ctx)
			var rpcErr *ControlRPCError
			if !errors.As(err, &rpcErr) {
				t.Fatalf("expected ControlRPCError for %s, got %v", tc.name, err)
			}
			_, err = rpc.Status(ctx)
			if !errors.Is(err, ErrClientClosed) {
				t.Fatalf("expected ErrClientClosed after %s, got %v", tc.name, err)
			}
		})
	}
}

func TestControlRPCCancelWithoutDeadlinePoisonsClient(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return map[string]any{"status": "ok"}
	})
	defer func() {
		close(release)
		srv.close()
	}()

	rpc, err := DialControlRPC(context.Background(), srv.addr(), WithRPCTimeout(0))
	if err != nil {
		t.Fatalf("DialControlRPC: %v", err)
	}
	defer rpc.Close()

	cancelCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- rpc.Register(cancelCtx, 1)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("mock server never received request")
	}

	start := time.Now()
	cancel()

	select {
	case err = <-errCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Register ignored mid-flight context cancellation without deadline")
	}
	if time.Since(start) >= time.Second {
		t.Fatalf("cancellation took too long: %v", time.Since(start))
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled error, got %v", err)
	}

	_ = rpc.SetTimeout(time.Second)
	err = rpc.Register(context.Background(), 2)
	if !errors.Is(err, ErrClientClosed) {
		t.Fatalf("expected ErrClientClosed after cancellation, got %v", err)
	}
}

func TestWorkerHelpersAndValidation(t *testing.T) {
	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		if req.Op == "choose" && req.DomainLen != nil {
			val := 0
			if *req.DomainLen > 1 {
				val = 1
			}
			return map[string]any{"status": "choice", "value": val}
		}
		return map[string]any{"status": "ok"}
	})
	defer srv.close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rpc, err := DialControlRPC(ctx, srv.addr())
	if err != nil {
		t.Fatalf("dial rpc: %v", err)
	}
	defer rpc.Close()

	noProxy := NewWorker(9, rpc, HostPort{})
	if noProxy.URL() != "" {
		t.Fatalf("noProxy.URL() = %q, want empty", noProxy.URL())
	}
	if _, err := noProxy.ConnectionURL(mustParseEndpoint(t, "postgres://postgres@127.0.0.1:5432/app")); !errors.Is(err, ErrNoProxyEndpoint) {
		t.Fatalf("noProxy.ConnectionURL err = %v, want ErrNoProxyEndpoint", err)
	}

	w := NewWorker(5, rpc, mustParseHostPort(t, "127.0.0.1:6432"))
	if w.ID() != 5 || w.ApplicationName() != "pgsim:5" || w.Proxy().String() != "127.0.0.1:6432" || w.URL() != "" {
		t.Fatalf("unexpected worker metadata: id=%d app=%q proxy=%q url=%q", w.ID(), w.ApplicationName(), w.Proxy(), w.URL())
	}
	if got, want := w.BindTxSQL(), "SELECT set_config('application_name', 'pgsim:5', true)"; got != want {
		t.Fatalf("BindTxSQL() = %q, want %q", got, want)
	}
	if got, want := w.BindSessionSQL(), "SELECT set_config('application_name', 'pgsim:5', false)"; got != want {
		t.Fatalf("BindSessionSQL() = %q, want %q", got, want)
	}

	baseEP := mustParseEndpoint(t, "postgres://postgres@127.0.0.1:5432/app?sslmode=disable")
	wWithURL := NewWorkerWithURL(5, rpc, mustParseHostPort(t, "127.0.0.1:6432"), baseEP)
	wantURL := "postgres://postgres@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:5"
	if wWithURL.URL() != wantURL {
		t.Fatalf("wWithURL.URL() = %q, want %q", wWithURL.URL(), wantURL)
	}
	zeroProxyWithURL := NewWorkerWithURL(5, rpc, HostPort{}, baseEP)
	if zeroProxyWithURL.URL() != "" {
		t.Fatalf("zeroProxyWithURL.URL() = %q, want empty", zeroProxyWithURL.URL())
	}

	connURL, err := w.ConnectionURL(baseEP)
	if err != nil {
		t.Fatalf("connection url: %v", err)
	}
	if connURL.String() != wantURL {
		t.Fatalf("ConnectionURL = %q, want %q", connURL, wantURL)
	}

	if err := w.Register(ctx); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := w.Checkpoint(ctx, "cp"); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := w.Checkpoint(ctx, ""); !errors.Is(err, ErrInvalidCheckpointLabel) {
		t.Fatalf("empty checkpoint err = %v, want ErrInvalidCheckpointLabel", err)
	}
	if err := w.Checkpoint(ctx, "bad\nlabel"); !errors.Is(err, ErrInvalidCheckpointLabel) {
		t.Fatalf("control-char checkpoint err = %v, want ErrInvalidCheckpointLabel", err)
	}
	if err := w.Parked(ctx); err != nil {
		t.Fatalf("parked: %v", err)
	}
	if err := w.Unparked(ctx); err != nil {
		t.Fatalf("unparked: %v", err)
	}

	val, err := w.AnyRange(ctx, 10, 13)
	if err != nil || val != 11 {
		t.Fatalf("AnyRange(10, 13) = (%d, %v), want (11, nil)", val, err)
	}
	chosen, err := AnyChoice(ctx, w, []string{"alpha", "beta", "gamma"})
	if err != nil || chosen != "beta" {
		t.Fatalf("AnyChoice = (%q, %v), want (beta, nil)", chosen, err)
	}
	if _, err := w.AnyRange(ctx, 5, 5); !errors.Is(err, ErrInvalidChoiceDomain) {
		t.Error("expected ErrInvalidChoiceDomain for empty AnyRange(5, 5)")
	}
	if _, err := AnyChoice(ctx, w, []string{}); !errors.Is(err, ErrInvalidChoiceDomain) {
		t.Error("expected ErrInvalidChoiceDomain for empty AnyChoice")
	}
	if err := w.Done(ctx); err != nil {
		t.Fatalf("done: %v", err)
	}
}

func TestHarnessRunWorkersFilteringAndSemantics(t *testing.T) {
	srv := startMockRPCServer(t, func(req typedMockRequest) any {
		return map[string]any{"status": "ok"}
	})
	defer srv.close()

	ctx := context.Background()
	envMap := map[string]string{
		"PGSIM_RPC_ADDR":     srv.addr().String(),
		"PGSIM_PROXY_ADDR":   "127.0.0.1:6432",
		"PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
		"PGSIM_RUN_INDEX":    "2",
		"PGSIM_PHASE":        "shrink",
		"PGSIM_WORKERS":      "1, 3",
	}
	h, err := FromEnvWithLookup(ctx, func(k string) (string, bool) {
		v, ok := envMap[k]
		return v, ok
	}, WithRPCTimeout(2*time.Second))
	if err != nil {
		t.Fatalf("FromEnvWithLookup: %v", err)
	}
	defer h.Close()

	if h.RunIndex() != 2 || h.Phase() != "shrink" || h.ProxyAddr().String() != "127.0.0.1:6432" || h.RPC() == nil {
		t.Fatalf("unexpected harness getters: idx=%d phase=%q proxy=%q", h.RunIndex(), h.Phase(), h.ProxyAddr())
	}
	wantWorker1URL := "postgres://postgres@127.0.0.1:6432/db?application_name=pgsim:1"
	if h.Worker(1).ID() != 1 || h.Worker(1).Proxy().String() != "127.0.0.1:6432" || h.Worker(1).URL() != wantWorker1URL {
		t.Fatalf("Harness.Worker(1) mismatch: id=%d proxy=%q url=%q", h.Worker(1).ID(), h.Worker(1).Proxy(), h.Worker(1).URL())
	}

	var mu sync.Mutex
	seen := []WorkerID{}
	err = h.RunWorkers(ctx, map[WorkerID]WorkerFunc{
		1: func(ctx context.Context, w *Worker) error {
			mu.Lock()
			seen = append(seen, w.ID())
			mu.Unlock()
			return w.Checkpoint(ctx, "w1_cp")
		},
		2: func(ctx context.Context, w *Worker) error {
			mu.Lock()
			seen = append(seen, w.ID())
			mu.Unlock()
			return nil
		},
		3: func(ctx context.Context, w *Worker) error {
			mu.Lock()
			seen = append(seen, w.ID())
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("RunWorkers: %v", err)
	}
	slices.Sort(seen)
	if !reflect.DeepEqual(seen, []WorkerID{1, 3}) {
		t.Fatalf("seen workers = %v, want [1 3]", seen)
	}

	if _, err := DialHarness(ctx, HarnessEnv{}); !errors.Is(err, ErrInvalidEnv) {
		t.Fatalf("DialHarness zero env err = %v, want ErrInvalidEnv", err)
	}
}

func TestHarnessPreRegistrationOrderingAndCleanup(t *testing.T) {
	t.Run("all_registered_before_callbacks_and_auto_numbered", func(t *testing.T) {
		var mu sync.Mutex
		var events []string
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			mu.Lock()
			if req.Worker != nil {
				events = append(events, fmt.Sprintf("%s:%d", req.Op, *req.Worker))
			}
			mu.Unlock()
			return map[string]any{"status": "ok"}
		})
		defer srv.close()

		envMap := map[string]string{
			"PGSIM_RPC_ADDR":     srv.addr().String(),
			"PGSIM_PROXY_ADDR":   "127.0.0.1:6432",
			"PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
		}
		ctx := context.Background()
		h, err := FromEnvWithLookup(ctx, func(k string) (string, bool) {
			v, ok := envMap[k]
			return v, ok
		})
		if err != nil {
			t.Fatalf("FromEnvWithLookup: %v", err)
		}
		defer h.Close()

		var seenIDs []WorkerID
		err = h.Run(ctx,
			func(ctx context.Context, w *Worker) error {
				mu.Lock()
				events = append(events, fmt.Sprintf("cb:%d", w.ID()))
				seenIDs = append(seenIDs, w.ID())
				mu.Unlock()
				return nil
			},
			func(ctx context.Context, w *Worker) error {
				mu.Lock()
				events = append(events, fmt.Sprintf("cb:%d", w.ID()))
				seenIDs = append(seenIDs, w.ID())
				mu.Unlock()
				return nil
			},
			func(ctx context.Context, w *Worker) error {
				mu.Lock()
				events = append(events, fmt.Sprintf("cb:%d", w.ID()))
				seenIDs = append(seenIDs, w.ID())
				mu.Unlock()
				return nil
			},
		)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}

		slices.Sort(seenIDs)
		if !reflect.DeepEqual(seenIDs, []WorkerID{1, 2, 3}) {
			t.Fatalf("seenIDs = %v, want [1 2 3]", seenIDs)
		}
		if len(events) < 3 || !reflect.DeepEqual(events[:3], []string{"register:1", "register:2", "register:3"}) {
			t.Fatalf("expected all active workers registered in sorted order before callbacks, got %v", events)
		}
	})

	t.Run("failure_cleans_up_registered_workers", func(t *testing.T) {
		var mu sync.Mutex
		var events []string
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			mu.Lock()
			if req.Worker != nil {
				events = append(events, fmt.Sprintf("%s:%d", req.Op, *req.Worker))
			}
			mu.Unlock()
			if req.Op == "register" && req.Worker != nil && *req.Worker == 3 {
				return map[string]any{"status": "error", "message": "boom register 3"}
			}
			return map[string]any{"status": "ok"}
		})
		defer srv.close()

		envMap := map[string]string{
			"PGSIM_RPC_ADDR":     srv.addr().String(),
			"PGSIM_PROXY_ADDR":   "127.0.0.1:6432",
			"PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
		}
		ctx := context.Background()
		h, err := FromEnvWithLookup(ctx, func(k string) (string, bool) {
			v, ok := envMap[k]
			return v, ok
		})
		if err != nil {
			t.Fatalf("FromEnvWithLookup: %v", err)
		}
		defer h.Close()

		var cbRan atomic.Bool
		err = h.Run(ctx,
			func(ctx context.Context, w *Worker) error { cbRan.Store(true); return nil },
			func(ctx context.Context, w *Worker) error { cbRan.Store(true); return nil },
			func(ctx context.Context, w *Worker) error { cbRan.Store(true); return nil },
		)
		if err == nil || !strings.Contains(err.Error(), "boom register 3") {
			t.Fatalf("expected registration error for worker 3, got %v", err)
		}
		if cbRan.Load() {
			t.Fatal("expected no callbacks to run when pre-registration fails")
		}
		want := []string{"register:1", "register:2", "register:3", "done:1", "done:2"}
		if !reflect.DeepEqual(events, want) {
			t.Fatalf("events = %v, want %v", events, want)
		}
	})
}

func TestSidecarCloseBoundsShutdownTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(io.Discard, conn)
	}()

	sidecar, err := StartSidecar(
		context.Background(),
		"postgres://postgres@127.0.0.1:5432/db",
		WithBinary(testExecutable(t)),
		WithEnv(helperModeEnv+"=wedged_rpc", "PGSIM_GO_HELPER_RPC_ADDR="+ln.Addr().String()),
		WithStartupTimeout(2*time.Second),
		WithShutdownTimeout(150*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("start sidecar: %v", err)
	}

	start := time.Now()
	_ = sidecar.Close()
	elapsed := time.Since(start)
	if elapsed >= 2*time.Second {
		t.Fatalf("expected Close to honor ShutdownTimeout instead of 30s RPC default, took %v", elapsed)
	}
}

func TestSidecarRejectsMalformedReadyEvents(t *testing.T) {
	for _, tc := range []struct {
		name string
		line string
	}{
		{name: "null", line: "null"},
		{name: "missing_event", line: "{}"},
		{name: "number_event", line: `{"event":123}`},
		{name: "missing_schema_version", line: `{"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:1","rpc_listen":"127.0.0.1:2"}`},
		{name: "wrong_schema_version", line: `{"schema_version":2,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:1","rpc_listen":"127.0.0.1:2"}`},
		{name: "bad_proxy_listen", line: `{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"bad","rpc_listen":"127.0.0.1:2"}`},
		{name: "bad_rpc_listen", line: `{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:1","rpc_listen":"127.0.0.1:0"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			_, err := StartSidecar(
				context.Background(),
				"postgres://postgres@127.0.0.1:5432/db",
				WithBinary(testExecutable(t)),
				WithEnv(helperModeEnv+"=stdout_line", "PGSIM_GO_HELPER_LINE="+tc.line),
				WithStartupTimeout(2*time.Second),
			)
			elapsed := time.Since(start)
			var se *SidecarError
			if !errors.As(err, &se) {
				t.Fatalf("expected *SidecarError for line %q, got %T: %v", tc.line, err, err)
			}
			if elapsed >= 1500*time.Millisecond {
				t.Fatalf("expected fast failure before startup timeout, took %v (err=%v)", elapsed, err)
			}
		})
	}
}

func TestSidecarHandlesErrorEvents(t *testing.T) {
	t.Run("pre_ready", func(t *testing.T) {
		start := time.Now()
		_, err := StartSidecar(
			context.Background(),
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(testExecutable(t)),
			WithEnv(helperModeEnv+"=error_event_pre_ready"),
			WithStartupTimeout(2*time.Second),
		)
		elapsed := time.Since(start)
		var se *SidecarError
		if !errors.As(err, &se) || !strings.Contains(se.Message, "connection refused") {
			t.Fatalf("expected SidecarError with 'connection refused', got %T: %v", err, err)
		}
		if elapsed >= 1500*time.Millisecond {
			t.Fatalf("expected fast failure on event=error, took %v", elapsed)
		}
	})

	t.Run("post_ready", func(t *testing.T) {
		sidecar, err := StartSidecar(
			context.Background(),
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(testExecutable(t)),
			WithEnv(helperModeEnv+"=error_event_post_ready"),
			WithStartupTimeout(2*time.Second),
		)
		if err != nil {
			t.Fatalf("StartSidecar: %v", err)
		}
		closeErr := sidecar.Close()
		var se *SidecarError
		if !errors.As(closeErr, &se) || !strings.Contains(se.Message, "boom after ready") {
			t.Fatalf("expected SidecarError with 'boom after ready' on Close, got %T: %v", closeErr, closeErr)
		}
	})

	t.Run("post_ready_mid_flight", func(t *testing.T) {
		sidecar, err := StartSidecar(
			context.Background(),
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(testExecutable(t)),
			WithEnv(helperModeEnv+"=error_event_mid_flight"),
			WithStartupTimeout(2*time.Second),
			WithShutdownTimeout(1*time.Second),
		)
		if err != nil {
			t.Fatalf("StartSidecar: %v", err)
		}
		start := time.Now()
		_, rpcErr := sidecar.RPC().Status(context.Background())
		elapsed := time.Since(start)
		if rpcErr == nil {
			t.Fatal("expected in-flight RPC error on mid-flight error event")
		}
		if elapsed >= 2*time.Second {
			t.Fatalf("expected mid-flight error event to interrupt RPC promptly, took %v", elapsed)
		}
		closeErr := sidecar.Close()
		var se *SidecarError
		if !errors.As(closeErr, &se) || !strings.Contains(se.Message, "boom mid flight") {
			t.Fatalf("expected SidecarError with 'boom mid flight' on Close, got %T: %v", closeErr, closeErr)
		}
	})
}

func TestControlRPCStrictValidationAndCancelableWait(t *testing.T) {
	// Strict response validation rejects leading-zero worker keys, missing capabilities,
	// missing error message, and extra fields.
	badResponses := []string{
		`{"status":"ok","extra":1}`,
		`{"status":"hello","protocol_version":1,"pgsim_version":"0.1.0-dev"}`,
		`{"status":"hello","protocol_version":1,"pgsim_version":"0.1.0-dev","capabilities":[null]}`,
		`{"status":"status","workers":{"01":"runnable"},"step":0}`,
		`{"status":"error"}`,
		`{"status":"error","message":"x","extra":1}`,
	}
	for _, raw := range badResponses {
		t.Run(raw, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			defer ln.Close()
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				sc := bufio.NewScanner(conn)
				if sc.Scan() {
					_, _ = conn.Write([]byte(raw + "\n"))
				}
			}()
			client, err := DialControlRPC(context.Background(), mustParseHostPort(t, ln.Addr().String()))
			if err != nil {
				t.Fatalf("DialControlRPC: %v", err)
			}
			defer client.Close()
			switch {
			case strings.Contains(raw, `"status":"hello"`):
				_, err = client.Hello(context.Background(), "go", SDKVersion)
			case strings.Contains(raw, `"status":"status"`):
				_, err = client.Status(context.Background())
			default:
				err = client.Register(context.Background(), 1)
			}
			if err == nil {
				t.Fatalf("expected error for invalid response %s", raw)
			}
		})
	}

	// Second caller waiting while first caller is wedged returns promptly when its ctx expires.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	release := make(chan struct{})
	defer close(release)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		<-release
	}()
	client, err := DialControlRPC(
		context.Background(),
		mustParseHostPort(t, ln.Addr().String()),
		WithRPCTimeout(0),
	)
	if err != nil {
		t.Fatalf("DialControlRPC: %v", err)
	}
	defer client.Close()

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = client.Status(context.Background())
	}()
	time.Sleep(30 * time.Millisecond)

	waitCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = client.Shutdown(waitCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded while first RPC wedged, got %v", err)
	}
	if time.Since(start) >= time.Second {
		t.Fatalf("Shutdown blocked too long behind wedged RPC: %v", time.Since(start))
	}
	_ = client.Close()
	<-firstDone
}

func TestStrictEventAndBracketValidation(t *testing.T) {
	// CompletedEvent rejects null deadlock entry, non-object array entries, and extra keys.
	badCompleted := []string{
		`{"schema_version":1,"event":"completed","trace":{},"observed_sites":[],"faults_fired":[],"deadlocks":[[1,null]],"choices":[],"coverage_features":0,"duration_ms":0}`,
		`{"schema_version":1,"event":"completed","trace":{},"observed_sites":[123],"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"duration_ms":0}`,
		`{"schema_version":1,"event":"completed","trace":{},"observed_sites":[],"faults_fired":["bad"],"deadlocks":[],"choices":[],"coverage_features":0,"duration_ms":0}`,
		`{"schema_version":1,"event":"completed","trace":{},"observed_sites":[],"faults_fired":[],"deadlocks":[],"choices":[null],"coverage_features":0,"duration_ms":0}`,
		`{"schema_version":1,"event":"completed","trace":{},"observed_sites":[],"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"duration_ms":0,"extra":1}`,
	}
	for _, line := range badCompleted {
		if _, err := parseCompletedEvent([]byte(line)); err == nil {
			t.Errorf("expected parseCompletedEvent error for %s", line)
		}
	}

	// ErrorEvent requires schema_version, non-empty code, string message, and no extra fields.
	badErrors := []string{
		`{"event":"error","error":{"code":"x","message":"y"}}`,
		`{"schema_version":1,"event":"error","error":{"code":"","message":"y"}}`,
		`{"schema_version":1,"event":"error","error":{"code":"x"}}`,
		`{"schema_version":1,"event":"error","error":{"code":"x","message":"y","extra":1}}`,
		`{"schema_version":1,"event":"error","error":{"code":"x","message":"y"},"extra":1}`,
	}
	for _, line := range badErrors {
		se := parseErrorEvent([]byte(line))
		if !strings.Contains(se.Message, "malformed") && !strings.Contains(se.Message, "unexpected field") {
			t.Errorf("expected malformed error for %s, got %q", line, se.Message)
		}
	}

	// stdoutEventWriter reports oversized line on EOF without trailing newline and records post-ready errors.
	readyCh := make(chan readyResult, 1)
	w := &stdoutEventWriter{maxLine: 16, readyCh: readyCh}
	_, _ = w.Write([]byte(strings.Repeat("a", 32)))
	w.finish()
	res := <-readyCh
	if res.err == nil || !strings.Contains(res.err.Error(), "exceeded 16 bytes") {
		t.Fatalf("expected oversized EOF error, got %v", res.err)
	}

	var gotPostReady *SidecarError
	readyCh2 := make(chan readyResult, 1)
	w2 := &stdoutEventWriter{
		maxLine: 1024,
		readyCh: readyCh2,
		onError: func(err *SidecarError) { gotPostReady = err },
	}
	_, _ = w2.Write([]byte(`{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:1","rpc_listen":"127.0.0.1:2"}` + "\n"))
	_, _ = w2.Write([]byte("not-json\n"))
	if gotPostReady == nil {
		t.Fatal("expected post-ready invalid JSON to trigger onError")
	}

	// Unmatched/nested IPv6 brackets rejected.
	for _, bad := range []string{"[::1", "::1]", "[[::1]]"} {
		if _, err := NewHostPort(bad, 5432); !errors.Is(err, ErrInvalidHostPort) {
			t.Errorf("NewHostPort(%q) = %v, want ErrInvalidHostPort", bad, err)
		}
	}
	if _, err := ParseHostPort("[a[b]:5432"); !errors.Is(err, ErrInvalidHostPort) {
		t.Errorf("ParseHostPort nested bracket = %v, want ErrInvalidHostPort", err)
	}
}

func TestSidecarDrainsStderrOnEarlyExit(t *testing.T) {
	_, err := StartSidecar(
		context.Background(),
		"postgres://postgres@127.0.0.1:5432/db",
		WithBinary(testExecutable(t)),
		WithEnv(helperModeEnv+"=stderr_exit"),
		WithStartupTimeout(2*time.Second),
	)
	var se *SidecarError
	if !errors.As(err, &se) || !strings.Contains(se.Stderr, "startup-boom-line") {
		t.Fatalf("expected SidecarError with stderr detail, got %T: %v", err, err)
	}
}

func TestSidecarProtocolVersionMismatch(t *testing.T) {
	_, err := StartSidecar(
		context.Background(),
		"postgres://postgres@127.0.0.1:5432/db",
		WithBinary(testExecutable(t)),
		WithEnv(helperModeEnv+"=bad_proto"),
		WithStartupTimeout(2*time.Second),
	)
	var se *SidecarError
	var protoErr *ProtocolVersionError
	if !errors.As(err, &se) || !errors.As(err, &protoErr) {
		t.Fatalf("expected SidecarError wrapping ProtocolVersionError, got %T: %v", err, err)
	}
	if protoErr.ServerVersion != 9 || protoErr.ExpectedVersion != ProtocolVersion || protoErr.Source != "sidecar" {
		t.Fatalf("unexpected ProtocolVersionError: %+v", protoErr)
	}
}

func TestSidecarCompletedEventParsedOnceAndMalformedRejected(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		sidecar, err := StartSidecar(
			context.Background(),
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(testExecutable(t)),
			WithEnv(helperModeEnv+"=mock_ok"),
			WithStartupTimeout(2*time.Second),
		)
		if err != nil {
			t.Fatalf("StartSidecar: %v", err)
		}
		// UnregisteredWorker returns consistent handle without registering.
		unreg := sidecar.UnregisteredWorker(7)
		wantUnregURL := "postgres://postgres@127.0.0.1:6432/db?application_name=pgsim:7"
		if unreg.ID() != 7 || unreg.Proxy().String() != "127.0.0.1:6432" || unreg.URL() != wantUnregURL {
			t.Fatalf("unexpected UnregisteredWorker handle: id=%d proxy=%q url=%q", unreg.ID(), unreg.Proxy(), unreg.URL())
		}
		// Worker explicitly registers with caller ctx.
		reg, err := sidecar.Worker(context.Background(), 1)
		if err != nil || reg.ID() != 1 {
			t.Fatalf("Worker = (%v, %v)", reg, err)
		}
		if err := sidecar.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		ev1, err := sidecar.CompletedEvent()
		if err != nil || ev1 == nil {
			t.Fatalf("CompletedEvent = (%v, %v)", ev1, err)
		}
		ev2, err := sidecar.CompletedEvent()
		if err != nil || ev1 != ev2 {
			t.Fatalf("expected CompletedEvent to return cached pre-parsed event pointer, got %p vs %p (err=%v)", ev1, ev2, err)
		}
		if ev1.CoverageFeatures != 3 || ev1.DurationMS != 42 || !reflect.DeepEqual(ev1.Deadlocks, [][]WorkerID{{1, 2}}) {
			t.Fatalf("unexpected CompletedEvent: %+v", ev1)
		}
	})

	t.Run("malformed", func(t *testing.T) {
		sidecar, err := StartSidecar(
			context.Background(),
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(testExecutable(t)),
			WithEnv(
				helperModeEnv+"=mock_ok",
				`PGSIM_GO_HELPER_COMPLETED_LINE={"schema_version":1,"event":"completed","trace":[],"observed_sites":[],"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"duration_ms":1}`,
			),
			WithStartupTimeout(2*time.Second),
		)
		if err != nil {
			t.Fatalf("StartSidecar: %v", err)
		}
		err = sidecar.Close()
		var se *SidecarError
		if !errors.As(err, &se) || !strings.Contains(se.Message, "trace must be a JSON object") {
			t.Fatalf("expected Close() to return SidecarError for malformed completed event, got %T: %v", err, err)
		}
		_, err = sidecar.CompletedEvent()
		if !errors.As(err, &se) || !strings.Contains(se.Message, "trace must be a JSON object") {
			t.Fatalf("expected SidecarError for malformed completed event, got %T: %v", err, err)
		}
	})
}

func TestSidecarReplayArgs(t *testing.T) {
	argsFile := filepath.Join(t.TempDir(), "args.json")
	_, err := ReplaySidecar(
		context.Background(),
		"postgres://postgres@127.0.0.1:5432/db",
		"/tmp/fail.trace",
		WithBinary(testExecutable(t)),
		WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
		WithFaultPolicy(FaultPolicyPermissive),
		WithSetupSQL("CREATE TABLE t(id int);"),
		WithResetSQL("TRUNCATE t;"),
		WithDivergence(DivergenceFallback),
	)
	if err == nil {
		t.Fatal("expected ReplaySidecar failure from recorder")
	}

	raw, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read argsFile: %v", err)
	}
	var got []string
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal args: %v", err)
	}
	joined := strings.Join(got, "\n")
	for _, want := range []string{"replay\n/tmp/fail.trace", "--fault-policy\npermissive", "--setup-sql\nCREATE TABLE t(id int);", "--reset-sql\nTRUNCATE t;", "--divergence\nfallback"} {
		if !strings.Contains(joined, want) {
			t.Errorf("replay args missing %q:\n%s", want, joined)
		}
	}
	setupIdx := slices.Index(got, "--setup-sql")
	resetIdx := slices.Index(got, "--reset-sql")
	if setupIdx == -1 || resetIdx == -1 || setupIdx >= resetIdx {
		t.Errorf("expected --setup-sql before --reset-sql, got %v", got)
	}
}

func TestStartTestSidecar(t *testing.T) {
	var captured *ProxySidecar
	t.Run("cleanup_closes_sidecar", func(t *testing.T) {
		ctx := context.Background()
		captured = StartTestSidecar(
			t,
			ctx,
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(testExecutable(t)),
			WithEnv(helperModeEnv+"=mock_ok"),
			WithStartupTimeout(2*time.Second),
		)
		if captured.ProxyEndpoint().String() != "127.0.0.1:6432" {
			t.Fatalf("unexpected proxy endpoint: %q", captured.ProxyEndpoint())
		}
	})

	if err := captured.RPC().Register(context.Background(), 1); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("expected t.Cleanup to close sidecar RPC, got %v", err)
	}
	if _, err := captured.Worker(context.Background(), 1); !errors.Is(err, ErrSidecarClosed) {
		t.Fatalf("expected Worker after Close to return ErrSidecarClosed, got %v", err)
	}
	ev, err := captured.CompletedEvent()
	if err != nil || ev == nil {
		t.Fatalf("expected clean completed event after t.Cleanup, got (%v, %v)", ev, err)
	}
}

func TestSidecarCanceledContextBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := StartSidecar(
		ctx,
		"postgres://postgres@127.0.0.1:5432/db",
		WithBinary(testExecutable(t)),
		WithEnv(helperModeEnv+"=mock_ok"),
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled before cmd.Start, got %v", err)
	}
}

func TestSidecarOptionValidation(t *testing.T) {
	ep := "postgres://postgres@127.0.0.1:5432/db"
	ctx := context.Background()

	for _, tc := range []struct {
		name string
		opt  ProxyOption
	}{
		{"invalid_listen", WithListenAddr("bad")},
		{"invalid_rpc_listen", WithRPCListenAddr("127.0.0.1:99999")},
		{"zero_startup_timeout", WithStartupTimeout(0)},
		{"zero_shutdown_timeout", WithShutdownTimeout(0)},
		{"zero_max_line_bytes", WithMaxLineBytes(0)},
		{"zero_yield_budget", WithYieldBudget(0)},
		{"invalid_fault_policy", WithFaultPolicy(FaultPolicy("bogus"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := StartSidecar(ctx, ep, tc.opt); err == nil {
				t.Errorf("expected error for %s", tc.name)
			}
		})
	}

	if _, err := ReplaySidecar(ctx, ep, "/tmp/a.trace", WithDivergence(DivergenceMode("bogus"))); err == nil {
		t.Error("expected error for invalid divergence mode")
	}
	if _, err := ReplaySidecar(ctx, ep, ""); err == nil {
		t.Error("expected error for empty tracePath")
	}
	if _, err := StartSidecar(ctx, ""); !errors.Is(err, ErrInvalidEndpoint) {
		t.Errorf("expected ErrInvalidEndpoint for empty upstream")
	}
}

func TestLiveProxySidecar(t *testing.T) {
	binary := os.Getenv("PGSIM_BIN")
	dbURL := os.Getenv("PGSIM_TEST_DATABASE_URL")
	if binary == "" || dbURL == "" {
		t.Skip("PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	sidecar, err := StartSidecar(ctx, dbURL,
		WithBinary(binary),
		WithSeed(77),
		WithResetSQL("SELECT 1;"),
	)
	if err != nil {
		t.Fatalf("StartSidecar: %v", err)
	}

	hello, err := sidecar.RPC().Hello(ctx, "go", SDKVersion)
	if err != nil {
		_ = sidecar.Close()
		t.Fatalf("Hello: %v", err)
	}
	if hello.ProtocolVersion != ProtocolVersion {
		_ = sidecar.Close()
		t.Fatalf("hello ProtocolVersion = %d, want %d", hello.ProtocolVersion, ProtocolVersion)
	}

	worker, err := sidecar.Worker(ctx, 1)
	if err != nil {
		_ = sidecar.Close()
		t.Fatalf("sidecar.Worker: %v", err)
	}
	if err := worker.Checkpoint(ctx, "after_register"); err != nil {
		_ = sidecar.Close()
		t.Fatalf("worker.Checkpoint: %v", err)
	}
	if worker.ApplicationName() != "pgsim:1" {
		_ = sidecar.Close()
		t.Fatalf("ApplicationName = %q, want pgsim:1", worker.ApplicationName())
	}

	picked, err := worker.AnyRange(ctx, 10, 15)
	if err != nil || picked < 10 || picked >= 15 {
		_ = sidecar.Close()
		t.Fatalf("AnyRange(10, 15) = (%d, %v)", picked, err)
	}

	chosen, err := AnyChoice(ctx, worker, []string{"a", "b", "c"})
	if err != nil || (chosen != "a" && chosen != "b" && chosen != "c") {
		_ = sidecar.Close()
		t.Fatalf("AnyChoice = (%q, %v)", chosen, err)
	}

	status, err := sidecar.RPC().Status(ctx)
	if err != nil {
		_ = sidecar.Close()
		t.Fatalf("RPC Status: %v", err)
	}
	if _, ok := status.Workers[1]; !ok {
		_ = sidecar.Close()
		t.Fatalf("worker 1 missing from status: %v", status.Workers)
	}

	if err := worker.Done(ctx); err != nil {
		_ = sidecar.Close()
		t.Fatalf("worker.Done: %v", err)
	}

	if err := sidecar.Close(); err != nil {
		t.Fatalf("sidecar.Close: %v", err)
	}
	if len(sidecar.CompletedEventJSON()) == 0 {
		t.Fatal("expected completed event from pgsim proxy")
	}
	parsed, err := sidecar.CompletedEvent()
	if err != nil || parsed == nil {
		t.Fatalf("CompletedEvent = (%v, %v)", parsed, err)
	}
}

func makeTestTarGz(t *testing.T, entries []struct {
	name     string
	body     []byte
	typeflag byte
	linkname string
}) []byte {
	t.Helper()
	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Mode:     0o755,
			Size:     int64(len(e.body)),
			Typeflag: tf,
			Linkname: e.linkname,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("tar WriteHeader(%s): %v", e.name, err)
		}
		if len(e.body) > 0 {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatalf("tar Write(%s): %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	return buf.Bytes()
}

func makeTestZip(t *testing.T, entries []struct {
	name string
	body []byte
	mode os.FileMode
}) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range entries {
		hdr := &zip.FileHeader{
			Name:   e.name,
			Method: zip.Deflate,
		}
		if e.mode != 0 {
			hdr.SetMode(e.mode)
		} else {
			hdr.SetMode(0o755)
		}
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("zip CreateHeader(%s): %v", e.name, err)
		}
		if len(e.body) > 0 {
			if _, err := w.Write(e.body); err != nil {
				t.Fatalf("zip Write(%s): %v", e.name, err)
			}
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip Close: %v", err)
	}
	return buf.Bytes()
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestResolveBinaryPrecedenceAndValidation(t *testing.T) {
	t.Setenv("PGSIM_BIN", "/env/pgsim")
	got, err := ResolveBinary("/explicit/pgsim")
	if err != nil || got != "/explicit/pgsim" {
		t.Fatalf("explicit = (%q, %v), want /explicit/pgsim", got, err)
	}

	got, err = ResolveBinary("")
	if err != nil || got != "/env/pgsim" {
		t.Fatalf("env = (%q, %v), want /env/pgsim", got, err)
	}

	if _, err := ResolveBinary("   "); err == nil {
		t.Fatal("expected error for whitespace explicit path")
	}

	t.Setenv("PGSIM_BIN", "")
	if _, err := ResolveBinary(""); err == nil {
		t.Fatal("expected error for empty PGSIM_BIN")
	}
	if _, err := ResolveBinary("   "); err == nil {
		t.Fatal("expected error for whitespace explicit path when PGSIM_BIN empty")
	}

	t.Setenv("PGSIM_BIN", "   ")
	if _, err := ResolveBinary(""); err == nil {
		t.Fatal("expected error for whitespace PGSIM_BIN")
	}

	// Empty WithBinary("") passed explicitly to StartSidecar must fail.
	t.Setenv("PGSIM_BIN", "/env/pgsim")
	if _, err := StartSidecar(
		context.Background(),
		"postgres://postgres@127.0.0.1:5432/db",
		WithBinary(""),
	); err == nil {
		t.Fatal("expected error for explicit empty WithBinary")
	}

	// Unset PGSIM_BIN discovers cached binary under XDG_CACHE_HOME/HOME, or falls back to "pgsim".
	if runtime.GOOS == "linux" {
		cacheRoot := t.TempDir()
		t.Setenv("XDG_CACHE_HOME", cacheRoot)
		if err := os.Unsetenv("PGSIM_BIN"); err != nil {
			t.Fatalf("Unsetenv: %v", err)
		}
		got, err = ResolveBinary("")
		if err != nil || got != "pgsim" {
			t.Fatalf("fallback = (%q, %v), want pgsim", got, err)
		}

		cached := cachedBinaryPath(cacheRoot, SDKVersion, runtime.GOOS)
		if err := writeExecutableAtomic(cached, []byte("#!/bin/sh\n")); err != nil {
			t.Fatalf("write cached binary: %v", err)
		}
		got, err = ResolveBinary("")
		if err != nil || got != cached {
			t.Fatalf("cached = (%q, %v), want %q", got, err, cached)
		}
	}
}

func TestEnsureBinaryTarGzAndCacheHit(t *testing.T) {
	spec, _, err := releaseArchiveSpec("linux", "amd64", "0.1.0-dev")
	if err != nil {
		t.Fatalf("releaseArchiveSpec: %v", err)
	}
	payload := []byte("#!/bin/sh\necho pgsim-tar-ok\n")
	archive := makeTestTarGz(t, []struct {
		name     string
		body     []byte
		typeflag byte
		linkname string
	}{
		{name: "pgsim-0.1.0-dev-x86_64-unknown-linux-gnu/pgsim", body: payload},
	})
	sums := fmt.Sprintf("%s  %s\n", sha256Hex(archive), spec.name)

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/v0.1.0-dev/SHA256SUMS":
			_, _ = w.Write([]byte(sums))
		case "/v0.1.0-dev/" + spec.name:
			_, _ = w.Write(archive)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	path1, err := EnsureBinary(
		context.Background(),
		WithBinaryVersion("v0.1.0-dev"),
		WithBinaryCacheDir(cacheDir),
		WithBinaryBaseURL(srv.URL),
		WithBinaryHTTPClient(srv.Client()),
		WithBinaryPlatform("linux", "amd64"),
	)
	if err != nil {
		t.Fatalf("EnsureBinary(tar.gz): %v", err)
	}
	got, err := os.ReadFile(path1)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("cached binary mismatch: err=%v got=%q", err, got)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 HTTP requests on cache miss, got %d", hits.Load())
	}

	path2, err := EnsureBinary(
		context.Background(),
		WithBinaryVersion("0.1.0-dev"),
		WithBinaryCacheDir(cacheDir),
		WithBinaryBaseURL(srv.URL),
		WithBinaryHTTPClient(srv.Client()),
		WithBinaryPlatform("linux", "amd64"),
	)
	if err != nil || path2 != path1 {
		t.Fatalf("cache hit = (%q, %v), want %q", path2, err, path1)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected no HTTP requests on cache hit, got %d", hits.Load())
	}
}

func TestEnsureBinaryZip(t *testing.T) {
	spec, _, err := releaseArchiveSpec("windows", "amd64", "0.1.0-dev")
	if err != nil {
		t.Fatalf("releaseArchiveSpec: %v", err)
	}
	payload := []byte("MZ-stub-pgsim-exe")
	archive := makeTestZip(t, []struct {
		name string
		body []byte
		mode os.FileMode
	}{
		{name: "pgsim.exe", body: payload},
	})
	sums := fmt.Sprintf("%s *%s\n", strings.ToUpper(sha256Hex(archive)), spec.name)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v0.1.0-dev/SHA256SUMS":
			_, _ = w.Write([]byte(sums))
		case "/v0.1.0-dev/" + spec.name:
			_, _ = w.Write(archive)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	binPath, err := EnsureBinary(
		context.Background(),
		WithBinaryVersion("0.1.0-dev"),
		WithBinaryCacheDir(cacheDir),
		WithBinaryBaseURL(srv.URL),
		WithBinaryHTTPClient(srv.Client()),
		WithBinaryPlatform("windows", "amd64"),
	)
	if err != nil {
		t.Fatalf("EnsureBinary(zip): %v", err)
	}
	if filepath.Base(binPath) != "pgsim.exe" {
		t.Fatalf("expected pgsim.exe, got %q", binPath)
	}
	got, err := os.ReadFile(binPath)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("zip extracted payload mismatch: err=%v got=%q", err, got)
	}
}

func TestEnsureBinarySecurityRejections(t *testing.T) {
	linuxSpec, _, _ := releaseArchiveSpec("linux", "amd64", "0.1.0-dev")
	winSpec, _, _ := releaseArchiveSpec("windows", "amd64", "0.1.0-dev")

	badTarTraversal := makeTestTarGz(t, []struct {
		name     string
		body     []byte
		typeflag byte
		linkname string
	}{
		{name: "../pgsim", body: []byte("evil")},
	})
	badTarSymlink := makeTestTarGz(t, []struct {
		name     string
		body     []byte
		typeflag byte
		linkname string
	}{
		{name: "pgsim", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
	})
	badZipSlip := makeTestZip(t, []struct {
		name string
		body []byte
		mode os.FileMode
	}{
		{name: "../../pgsim.exe", body: []byte("evil")},
	})
	validTar := makeTestTarGz(t, []struct {
		name     string
		body     []byte
		typeflag byte
		linkname string
	}{
		{name: "pgsim", body: []byte("ok")},
	})

	cases := []struct {
		name    string
		goos    string
		spec    string
		archive []byte
		sums    string
		wantErr string
	}{
		{
			name:    "sha256_mismatch",
			goos:    "linux",
			spec:    linuxSpec.name,
			archive: validTar,
			sums:    strings.Repeat("0", 64) + "  " + linuxSpec.name + "\n",
			wantErr: "SHA-256 mismatch",
		},
		{
			name:    "missing_checksum_entry",
			goos:    "linux",
			spec:    linuxSpec.name,
			archive: validTar,
			sums:    sha256Hex(validTar) + "  other.tar.gz\n",
			wantErr: "missing entry",
		},
		{
			name:    "tar_traversal",
			goos:    "linux",
			spec:    linuxSpec.name,
			archive: badTarTraversal,
			sums:    sha256Hex(badTarTraversal) + "  " + linuxSpec.name + "\n",
			wantErr: "path traversal",
		},
		{
			name:    "tar_symlink",
			goos:    "linux",
			spec:    linuxSpec.name,
			archive: badTarSymlink,
			sums:    sha256Hex(badTarSymlink) + "  " + linuxSpec.name + "\n",
			wantErr: "disallowed link",
		},
		{
			name:    "zip_slip",
			goos:    "windows",
			spec:    winSpec.name,
			archive: badZipSlip,
			sums:    sha256Hex(badZipSlip) + "  " + winSpec.name + "\n",
			wantErr: "path traversal",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v0.1.0-dev/SHA256SUMS":
					_, _ = w.Write([]byte(tc.sums))
				case "/v0.1.0-dev/" + tc.spec:
					_, _ = w.Write(tc.archive)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			_, err := EnsureBinary(
				context.Background(),
				WithBinaryVersion("0.1.0-dev"),
				WithBinaryCacheDir(t.TempDir()),
				WithBinaryBaseURL(srv.URL),
				WithBinaryHTTPClient(srv.Client()),
				WithBinaryPlatform(tc.goos, "amd64"),
			)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}

	// Option validation.
	for _, badVer := range []string{"", "../1.0.0", "0.3", "0.1.0-dev/evil", "0.1.0-dev-", "0.1.0-dev+"} {
		if _, err := EnsureBinary(context.Background(), WithBinaryVersion(badVer)); err == nil {
			t.Errorf("expected error for version %q", badVer)
		}
	}
	for _, goodVer := range []string{"0.1.0-dev", "v0.1.0-dev", "0.1.0-dev-rc.1", "0.1.0-dev+build.1", "0.1.0-dev-rc.1+build.2"} {
		if _, err := normalizeBinaryVersion(goodVer); err != nil {
			t.Errorf("unexpected error for valid version %q: %v", goodVer, err)
		}
	}
	for _, badURL := range []string{
		"ftp://example.com",
		"http://example.com/releases",
		"https://example.com/releases?foo=bar",
		"https://example.com/releases#frag",
		"https://user:pass@example.com/releases",
	} {
		if _, err := EnsureBinary(context.Background(), WithBinaryBaseURL(badURL)); err == nil {
			t.Errorf("expected error for base URL %q", badURL)
		}
	}
	for _, goodURL := range []string{
		"https://example.com/releases",
		"http://127.0.0.1:8080/releases",
		"http://[::1]:8080/releases",
		"http://localhost:8080/releases",
	} {
		if err := validateBaseURL(goodURL); err != nil {
			t.Errorf("unexpected error for valid base URL %q: %v", goodURL, err)
		}
	}
	client := defaultBinaryHTTPClient()
	if client.Timeout <= 0 {
		t.Error("expected positive timeout on default binary HTTP client")
	}
	httpsReq, _ := http.NewRequest(http.MethodGet, "https://example.com/a", nil)
	httpReq, _ := http.NewRequest(http.MethodGet, "http://example.com/b", nil)
	if err := client.CheckRedirect(httpReq, []*http.Request{httpsReq}); err == nil {
		t.Error("expected default client to reject https-to-http redirect downgrade")
	}
	if _, err := EnsureBinary(context.Background(), WithBinaryPlatform("plan9", "amd64")); err == nil {
		t.Error("expected error for unsupported platform")
	}

	// Verify bounded decompression reader rejects streams exceeding limit.
	bdr := &boundedDecompressReader{
		r:     bytes.NewReader(bytes.Repeat([]byte("a"), 16)),
		limit: 8,
	}
	if _, err := io.ReadAll(bdr); err == nil || !strings.Contains(err.Error(), "exceeded maximum size") {
		t.Errorf("expected boundedDecompressReader overflow error, got %v", err)
	}
}

func TestRunnerExploreAndSweep(t *testing.T) {
	t.Run("ptr_helper", func(t *testing.T) {
		pi := Ptr(16)
		ps := Ptr("skip_and_continue")
		if pi == nil || *pi != 16 {
			t.Fatalf("Ptr(16) = %v, want *16", pi)
		}
		if ps == nil || *ps != "skip_and_continue" {
			t.Fatalf("Ptr(string) = %v, want *skip_and_continue", ps)
		}
	})

	t.Run("build_explore_args", func(t *testing.T) {
		args, err := buildExploreArgs([]string{"./harness", "-mode", "fixed"}, ExploreOptions{
			Upstream:       "postgres://postgres@127.0.0.1:5432/db",
			ResetSQL:       "TRUNCATE accounts;",
			TraceOut:       "/tmp/out.trace",
			MaxChoiceDepth: Ptr(4),
			MaxChoiceRuns:  2,
			MaxPreemptions: Ptr(uint32(3)),
			MaxDporRuns:    16,
			MaxSteps:       200,
			Divergence:     ExploreDivergenceSkipAndContinue,
			AutoShrink:     true,
		})
		if err != nil {
			t.Fatalf("buildExploreArgs: %v", err)
		}
		want := []string{
			"explore",
			"--upstream", "postgres://postgres@127.0.0.1:5432/db",
			"--max-choice-depth", "4",
			"--max-choice-runs", "2",
			"--max-preemptions", "3",
			"--max-dpor-runs", "16",
			"--max-steps", "200",
			"--divergence", "skip_and_continue",
			"--auto-shrink",
			"--reset-sql", "TRUNCATE accounts;",
			"--trace-out", "/tmp/out.trace",
			"--",
			"./harness", "-mode", "fixed",
		}
		if !reflect.DeepEqual(args, want) {
			t.Fatalf("explore args = %v, want %v", args, want)
		}

		failFastArgs, err := buildExploreArgs([]string{"./h"}, ExploreOptions{
			Upstream:   "postgres://postgres@127.0.0.1:5432/db",
			Divergence: ExploreDivergenceFailFast,
		})
		if err != nil {
			t.Fatalf("buildExploreArgs fail_fast: %v", err)
		}
		if !slices.Contains(failFastArgs, "fail_fast") {
			t.Fatalf("expected fail_fast in args, got %v", failFastArgs)
		}

		if _, err := buildExploreArgs(nil, ExploreOptions{Upstream: "postgres://postgres@127.0.0.1:5432/db"}); err == nil {
			t.Error("expected error for empty command")
		}
		if _, err := buildExploreArgs([]string{"./h"}, ExploreOptions{}); !errors.Is(err, ErrInvalidEndpoint) {
			t.Errorf("expected ErrInvalidEndpoint for empty upstream, got %v", err)
		}
		if _, err := buildExploreArgs([]string{"./h"}, ExploreOptions{Upstream: "postgres://127.0.0.1/db", MaxDporRuns: -1}); err == nil {
			t.Error("expected error for MaxDporRuns < 0")
		}
		if _, err := buildExploreArgs([]string{"./h"}, ExploreOptions{Upstream: "postgres://127.0.0.1/db", Divergence: ExploreDivergence("ignore")}); err == nil {
			t.Error("expected error for invalid Divergence")
		}
		if _, err := buildExploreArgs([]string{"./h"}, ExploreOptions{Upstream: "postgres://127.0.0.1/db", ExtraArgs: []string{"--"}}); err == nil {
			t.Error("expected error for '--' in ExtraArgs")
		}
	})

	t.Run("build_sweep_args", func(t *testing.T) {
		fpDeadbeef, err := ParseSQLFingerprintInput("0xdeadbeef")
		if err != nil {
			t.Fatalf("ParseSQLFingerprintInput: %v", err)
		}
		args, err := buildSweepArgs([]string{"./harness", "-mode", "fixed"}, SweepOptions{
			Upstream:         "postgres://postgres@127.0.0.1:5432/db",
			Seed:             Ptr(uint64(9)),
			MaxPreemptions:   Ptr(uint32(2)),
			YieldBudget:      5,
			FaultKinds:       []FaultKind{FaultKindAmbiguousCommit, FaultKindStatementTimeout},
			FaultPolicy:      FaultPolicyPermissive,
			MaxFaults:        Ptr(10),
			Workers:          []WorkerID{1, 3},
			SiteKinds:        []SiteKind{SiteKindCommitBoundary},
			Fingerprints:     []SQLFingerprint{fpDeadbeef},
			Sampling:         SamplingPrefix,
			IncludeTxControl: true,
			AutoShrink:       true,
			ResetSQL:         "TRUNCATE jobs;",
			TraceOut:         "/tmp/sweep.trace",
		})
		if err != nil {
			t.Fatalf("buildSweepArgs: %v", err)
		}
		want := []string{
			"sweep",
			"--upstream", "postgres://postgres@127.0.0.1:5432/db",
			"--seed", "9",
			"--max-preemptions", "2",
			"--yield-budget", "5",
			"--fault-kind", "ambiguous_commit",
			"--fault-kind", "statement_timeout",
			"--fault-policy", "permissive",
			"--max-faults", "10",
			"--worker", "1",
			"--worker", "3",
			"--site-kind", "commit_boundary",
			"--fingerprint", "00000000deadbeef",
			"--sampling", "prefix",
			"--include-tx-control",
			"--auto-shrink",
			"--reset-sql", "TRUNCATE jobs;",
			"--trace-out", "/tmp/sweep.trace",
			"--",
			"./harness", "-mode", "fixed",
		}
		if !reflect.DeepEqual(args, want) {
			t.Fatalf("sweep args = %v, want %v", args, want)
		}

		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", FaultPolicy: FaultPolicy("bogus")}); err == nil {
			t.Error("expected error for invalid FaultPolicy")
		}
		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", YieldBudget: -1}); err == nil {
			t.Error("expected error for YieldBudget < 0")
		}
		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", MaxFaults: Ptr(-1)}); err == nil {
			t.Error("expected error for MaxFaults < 0")
		}
		if zeroFaultArgs, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", MaxFaults: Ptr(0)}); err != nil {
			t.Errorf("expected MaxFaults=0 to succeed: %v", err)
		} else {
			idx := slices.Index(zeroFaultArgs, "--max-faults")
			if idx == -1 || idx+1 >= len(zeroFaultArgs) || zeroFaultArgs[idx+1] != "0" {
				t.Errorf("expected --max-faults 0 in sweep args, got %v", zeroFaultArgs)
			}
		}
		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", ExtraArgs: []string{"--"}}); err == nil {
			t.Error("expected error for '--' in ExtraArgs")
		}
		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", FaultKinds: []FaultKind{FaultKind("AmbiguousCommit")}}); err == nil {
			t.Error("expected error for PascalCase FaultKind")
		}
		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", SiteKinds: []SiteKind{SiteKind("CommitBoundary")}}); err == nil {
			t.Error("expected error for PascalCase SiteKind")
		}
		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", Sampling: SamplingStrategy("bogus")}); err == nil {
			t.Error("expected error for invalid SamplingStrategy")
		}
		if _, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", Fingerprints: []SQLFingerprint{{}}}); err == nil {
			t.Error("expected error for zero SQLFingerprint")
		}
		if _, err := ParseSQLFingerprintInput(""); err == nil {
			t.Error("expected error for empty Fingerprint")
		}
		if _, err := ParseSQLFingerprintInput("   "); err == nil {
			t.Error("expected error for whitespace Fingerprint")
		}
		if _, err := ParseSQLFingerprintInput("not-hex"); err == nil {
			t.Error("expected error for non-hex Fingerprint")
		}
		if _, err := ParseSQLFingerprintInput("10000000000000000"); err == nil {
			t.Error("expected error for overflowing Fingerprint")
		}
		fpZero, err := ParseSQLFingerprintInput("00000000000000000")
		if err != nil {
			t.Fatalf("expected leading-zero-padded zero fingerprint to succeed: %v", err)
		}
		fpPadded, err := ParseSQLFingerprintInput("0123456789abcdef0")
		if err != nil {
			t.Fatalf("expected leading-zero-padded u64 fingerprint to succeed: %v", err)
		}
		if paddedArgs, err := buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: "postgres://127.0.0.1/db", Fingerprints: []SQLFingerprint{fpZero, fpPadded}}); err != nil {
			t.Errorf("expected leading-zero-padded u64 fingerprints to succeed: %v", err)
		} else if !slices.Contains(paddedArgs, "0000000000000000") || !slices.Contains(paddedArgs, "123456789abcdef0") {
			t.Errorf("unexpected padded fingerprint args: %v", paddedArgs)
		}
		if _, err := buildExploreArgs([]string{"./h"}, ExploreOptions{Upstream: "postgres://127.0.0.1/db", TraceOut: "   "}); err == nil {
			t.Error("expected error for whitespace-only TraceOut in runner")
		}
		if _, err := buildSweepArgs([]string{"./h", ""}, SweepOptions{Upstream: "postgres://127.0.0.1/db"}); err == nil {
			t.Error("expected error for empty command entry")
		}
	})

	t.Run("build_fuzz_args", func(t *testing.T) {
		args, err := buildFuzzArgs([]string{"./harness", "-mode", "fixed"}, FuzzOptions{
			Upstream:       "postgres://postgres@127.0.0.1:5432/db",
			Seed:           Ptr(uint64(42)),
			MaxIterations:  25,
			InitialSeeds:   Ptr(3),
			MaxFaults:      Ptr(4),
			FaultKinds:     []FaultKind{FaultKindDeadlockDetected, FaultKindDisconnect},
			FaultPolicy:    FaultPolicyStrict,
			MaxPreemptions: Ptr(uint32(5)),
			YieldBudget:    8,
			AutoShrink:     true,
			ResetSQL:       "TRUNCATE ledger;",
			TraceOut:       "/tmp/fuzz.trace",
			ExtraArgs:      []string{"--compact"},
		})
		if err != nil {
			t.Fatalf("buildFuzzArgs: %v", err)
		}
		want := []string{
			"fuzz",
			"--upstream", "postgres://postgres@127.0.0.1:5432/db",
			"--seed", "42",
			"--max-iterations", "25",
			"--initial-seeds", "3",
			"--max-faults", "4",
			"--fault-kind", "deadlock_detected",
			"--fault-kind", "disconnect",
			"--fault-policy", "strict",
			"--max-preemptions", "5",
			"--yield-budget", "8",
			"--auto-shrink",
			"--reset-sql", "TRUNCATE ledger;",
			"--trace-out", "/tmp/fuzz.trace",
			"--compact",
			"--",
			"./harness", "-mode", "fixed",
		}
		if !reflect.DeepEqual(args, want) {
			t.Fatalf("fuzz args = %v, want %v", args, want)
		}

		badCases := []struct {
			name string
			cmd  []string
			opts FuzzOptions
		}{
			{"empty_command", nil, FuzzOptions{Upstream: "postgres://127.0.0.1/db"}},
			{"empty_upstream", []string{"./h"}, FuzzOptions{}},
			{"max_iterations_neg", []string{"./h"}, FuzzOptions{Upstream: "postgres://127.0.0.1/db", MaxIterations: -1}},
			{"initial_seeds_neg", []string{"./h"}, FuzzOptions{Upstream: "postgres://127.0.0.1/db", InitialSeeds: Ptr(-1)}},
			{"max_faults_neg", []string{"./h"}, FuzzOptions{Upstream: "postgres://127.0.0.1/db", MaxFaults: Ptr(-1)}},
			{"invalid_fault_policy", []string{"./h"}, FuzzOptions{Upstream: "postgres://127.0.0.1/db", FaultPolicy: FaultPolicy("bogus")}},
			{"yield_budget_neg", []string{"./h"}, FuzzOptions{Upstream: "postgres://127.0.0.1/db", YieldBudget: -1}},
			{"pascal_fault_kind", []string{"./h"}, FuzzOptions{Upstream: "postgres://127.0.0.1/db", FaultKinds: []FaultKind{FaultKind("StatementTimeout")}}},
			{"double_dash_extra", []string{"./h"}, FuzzOptions{Upstream: "postgres://127.0.0.1/db", ExtraArgs: []string{"--foo", "--"}}},
		}
		for _, tc := range badCases {
			if _, err := buildFuzzArgs(tc.cmd, tc.opts); err == nil {
				t.Errorf("%s: expected error", tc.name)
			}
		}
	})

	t.Run("build_shrink_args", func(t *testing.T) {
		args, err := buildShrinkArgs("/tmp/fail.trace", []string{"./harness", "-mode", "fixed"}, ShrinkOptions{
			Upstream:    "postgres://postgres@127.0.0.1:5432/db",
			YieldBudget: 6,
			FaultPolicy: FaultPolicyPermissive,
			ResetSQL:    "TRUNCATE jobs;",
			TraceOut:    "/tmp/min.trace",
			ExtraArgs:   []string{"--compact"},
		})
		if err != nil {
			t.Fatalf("buildShrinkArgs: %v", err)
		}
		want := []string{
			"shrink", "/tmp/fail.trace",
			"--upstream", "postgres://postgres@127.0.0.1:5432/db",
			"--yield-budget", "6",
			"--fault-policy", "permissive",
			"--reset-sql", "TRUNCATE jobs;",
			"--trace-out", "/tmp/min.trace",
			"--compact",
			"--",
			"./harness", "-mode", "fixed",
		}
		if !reflect.DeepEqual(args, want) {
			t.Fatalf("shrink args = %v, want %v", args, want)
		}

		badCases := []struct {
			name      string
			tracePath string
			cmd       []string
			opts      ShrinkOptions
		}{
			{"empty_trace_path", "", []string{"./h"}, ShrinkOptions{Upstream: "postgres://127.0.0.1/db"}},
			{"whitespace_trace_path", "   ", []string{"./h"}, ShrinkOptions{Upstream: "postgres://127.0.0.1/db"}},
			{"empty_command", "/tmp/a.trace", nil, ShrinkOptions{Upstream: "postgres://127.0.0.1/db"}},
			{"empty_upstream", "/tmp/a.trace", []string{"./h"}, ShrinkOptions{}},
			{"yield_budget_neg", "/tmp/a.trace", []string{"./h"}, ShrinkOptions{Upstream: "postgres://127.0.0.1/db", YieldBudget: -1}},
			{"invalid_fault_policy", "/tmp/a.trace", []string{"./h"}, ShrinkOptions{Upstream: "postgres://127.0.0.1/db", FaultPolicy: FaultPolicy("bad")}},
			{"double_dash_extra", "/tmp/a.trace", []string{"./h"}, ShrinkOptions{Upstream: "postgres://127.0.0.1/db", ExtraArgs: []string{"--"}}},
		}
		for _, tc := range badCases {
			if _, err := buildShrinkArgs(tc.tracePath, tc.cmd, tc.opts); err == nil {
				t.Errorf("%s: expected error", tc.name)
			}
		}
	})

	t.Run("explore_pass_and_domain_failure", func(t *testing.T) {
		passJSON := `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":12,"data":{"runs_executed":4,"pruned_branches":1,"diverged_branches":2,"choices":[],"observed_site_count":6,"deadlocks":[],"coverage_features":5}}`
		res, err := Explore(context.Background(), []string{"./h"}, ExploreOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + passJSON, "PGSIM_GO_HELPER_EXIT_CODE=0"},
		})
		if err != nil {
			t.Fatalf("Explore pass err: %v", err)
		}
		if !res.OK || res.ExitCode != 0 || res.Outcome != "all_passed" || res.RunsExecuted != 4 || res.CoverageFeatures != 5 {
			t.Fatalf("unexpected Explore pass result: %+v", res)
		}
		if res.PrunedBranches == nil || *res.PrunedBranches != 1 || res.DivergedBranches == nil || *res.DivergedBranches != 2 {
			t.Fatalf("expected PrunedBranches=1 DivergedBranches=2, got %v / %v", res.PrunedBranches, res.DivergedBranches)
		}

		failJSON := `{"schema_version":1,"command":"explore","outcome":"failure_found","duration_ms":25,"data":{"runs_executed":3,"run_index":2,"reason":"lost update","choices":[{"index":0,"worker":1,"domain_len":2,"value":1}],"trace_out":"/tmp/f.trace","observed_site_count":4,"deadlocks":[[1,2]],"coverage_features":7,"harness_exit_code":1,"harness_stderr_tail":"boom","shrunk":{"outcome":"not_reproduced","initial_size":2,"evaluations":1}}}`
		failRes, err := Explore(context.Background(), []string{"./h"}, ExploreOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + failJSON, "PGSIM_GO_HELPER_EXIT_CODE=1"},
		})
		if err != nil {
			t.Fatalf("Explore domain failure should return nil error, got: %v", err)
		}
		if failRes.OK || failRes.ExitCode != 1 || failRes.Outcome != "failure_found" || failRes.Reason != "lost update" || failRes.TraceOut != "/tmp/f.trace" {
			t.Fatalf("unexpected Explore failure result: %+v", failRes)
		}
		if len(failRes.Choices) != 1 || failRes.Choices[0].Worker != 1 || failRes.Choices[0].DomainLen != 2 || failRes.Choices[0].Value != 1 {
			t.Fatalf("unexpected choices: %+v", failRes.Choices)
		}
		if failRes.Shrunk == nil || failRes.Shrunk.Reproduced() || failRes.Shrunk.InitialSize != 2 || failRes.Shrunk.Evaluations != 1 {
			t.Fatalf("unexpected shrunk summary: %+v", failRes.Shrunk)
		}
		if failRes.HarnessStderrTail != "boom" || failRes.HarnessExitCode == nil || *failRes.HarnessExitCode != 1 {
			t.Fatalf("unexpected harness diagnostics: %+v", failRes)
		}
	})

	t.Run("sweep_domain_failure_and_errors", func(t *testing.T) {
		failJSON := `{"schema_version":1,"command":"sweep","outcome":"failure_found","duration_ms":30,"data":{"faults_tested":2,"reason":"duplicate ledger","fault":{"worker":1,"site_index":2,"kind":"ambiguous_commit"},"triggered_fault":{"worker":1,"site_index":2,"kind":"ambiguous_commit","site_kind":"commit_boundary","sql_fingerprint":"0123456789abcdef","isolation":"read_committed"},"observed_site_count":3,"faults_fired":[{"worker":1,"site_index":2,"kind":"ambiguous_commit"}],"deadlocks":[],"coverage_features":4,"shrunk":{"outcome":"reproduced","initial_size":5,"final_size":2,"evaluations":6,"workers":[1],"faults":[{"worker":1,"site_index":2,"kind":"ambiguous_commit"}],"preemptions":[],"choices":[]}}}`
		res, err := Sweep(context.Background(), []string{"./h"}, SweepOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + failJSON, "PGSIM_GO_HELPER_EXIT_CODE=1"},
		})
		if err != nil {
			t.Fatalf("Sweep domain failure should return nil error, got: %v", err)
		}
		if res.OK || res.ExitCode != 1 || res.Outcome != "failure_found" || res.FaultsTested != 2 || res.Reason != "duplicate ledger" {
			t.Fatalf("unexpected Sweep failure result: %+v", res)
		}
		if res.Fault == nil || res.Fault.Kind != "ambiguous_commit" {
			t.Fatalf("unexpected Fault: %+v", res.Fault)
		}
		if res.Shrunk == nil || !res.Shrunk.Reproduced() || res.Shrunk.FinalSize == nil || *res.Shrunk.FinalSize != 2 {
			t.Fatalf("unexpected Shrunk: %+v", res.Shrunk)
		}
		if res.TriggeredFault == nil || res.TriggeredFault.Kind != "ambiguous_commit" || res.TriggeredFault.SiteKind != "commit_boundary" || res.TriggeredFault.SQLFingerprint == nil || res.TriggeredFault.SQLFingerprint.String() != "0123456789abcdef" || res.TriggeredFault.Isolation != "read_committed" {
			t.Fatalf("unexpected TriggeredFault: %+v", res.TriggeredFault)
		}

		// Invalid sql_fingerprint formats (including empty and null) are rejected.
		for _, badFP := range []string{
			`""`,
			`null`,
			`"0123456789ABCDEf"`,
			`"deadbeef"`,
			`"0123456789abcdef0"`,
			`"0123456789abcdeg"`,
			`"0x0123456789abcd"`,
			`42`,
		} {
			badJSON := `{"schema_version":1,"command":"sweep","outcome":"failure_found","duration_ms":30,"data":{"faults_tested":1,"triggered_fault":{"worker":1,"site_index":0,"kind":"statement_timeout","sql_fingerprint":` + badFP + `},"observed_site_count":1,"faults_fired":[],"deadlocks":[],"coverage_features":1}}`
			if _, err := parseSweepResult([]byte(badJSON), nil, 1); err == nil {
				t.Errorf("expected error for invalid sql_fingerprint %s", badFP)
			}
		}

		// Omitted sql_fingerprint is valid and decodes as nil.
		omittedJSON := `{"schema_version":1,"command":"sweep","outcome":"failure_found","duration_ms":10,"data":{"faults_tested":1,"triggered_fault":{"worker":1,"site_index":0,"kind":"disconnect"},"observed_site_count":1,"faults_fired":[],"deadlocks":[],"coverage_features":1}}`
		omittedRes, err := parseSweepResult([]byte(omittedJSON), nil, 1)
		if err != nil {
			t.Fatalf("expected omitted sql_fingerprint to succeed, got %v", err)
		}
		if omittedRes.TriggeredFault == nil || omittedRes.TriggeredFault.SQLFingerprint != nil {
			t.Fatalf("expected nil SQLFingerprint, got %+v", omittedRes.TriggeredFault)
		}

		// Strict schema validation rejects missing fields, empty deadlock cycles, PascalCase enums, bad EvolutionInput, extra keys, and legacy fields.
		badExploreCases := []struct {
			name string
			raw  string
		}{
			{"missing_data", `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1}`},
			{"missing_required", `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{}}`},
			{"empty_deadlock_cycle", `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"choices":[],"observed_site_count":0,"deadlocks":[[]],"coverage_features":0}}`},
			{"choice_domain_zero", `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"choices":[{"index":0,"worker":1,"domain_len":0,"value":0}],"observed_site_count":0,"deadlocks":[],"coverage_features":0}}`},
			{"choice_old_domain_key", `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"choices":[{"index":0,"worker":1,"domain":2,"value":0}],"observed_site_count":0,"deadlocks":[],"coverage_features":0}}`},
			{"choice_extra_key", `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"choices":[{"index":0,"worker":1,"domain_len":2,"value":0,"extra":1}],"observed_site_count":0,"deadlocks":[],"coverage_features":0}}`},
			{"null_optional", `{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"pruned_branches":null,"choices":[],"observed_site_count":0,"deadlocks":[],"coverage_features":0}}`},
		}
		for _, tc := range badExploreCases {
			if _, err := parseExploreResult([]byte(tc.raw), nil, 0); err == nil {
				t.Errorf("explore %s: expected error", tc.name)
			}
		}

		badSweepCases := []struct {
			name string
			raw  string
		}{
			{"pascal_kind", `{"schema_version":1,"command":"sweep","outcome":"failure_found","duration_ms":1,"data":{"faults_tested":1,"triggered_fault":{"worker":1,"site_index":0,"kind":"AmbiguousCommit"},"observed_site_count":1,"faults_fired":[],"deadlocks":[],"coverage_features":0}}`},
			{"pascal_site_kind", `{"schema_version":1,"command":"sweep","outcome":"failure_found","duration_ms":1,"data":{"faults_tested":1,"triggered_fault":{"worker":1,"site_index":0,"kind":"disconnect","site_kind":"CommitBoundary"},"observed_site_count":1,"faults_fired":[],"deadlocks":[],"coverage_features":0}}`},
			{"pascal_isolation", `{"schema_version":1,"command":"sweep","outcome":"failure_found","duration_ms":1,"data":{"faults_tested":1,"triggered_fault":{"worker":1,"site_index":0,"kind":"disconnect","isolation":"ReadCommitted"},"observed_site_count":1,"faults_fired":[],"deadlocks":[],"coverage_features":0}}`},
			{"null_fault", `{"schema_version":1,"command":"sweep","outcome":"all_passed","duration_ms":1,"data":{"faults_tested":0,"fault":null,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"coverage_features":0}}`},
		}
		for _, tc := range badSweepCases {
			if _, err := parseSweepResult([]byte(tc.raw), nil, 0); err == nil {
				t.Errorf("sweep %s: expected error", tc.name)
			}
		}

		badFuzzCases := []struct {
			name string
			raw  string
		}{
			{"yield_budget_zero", `{"schema_version":1,"command":"fuzz","outcome":"failure_found","duration_ms":1,"data":{"runs_executed":1,"runs_attempted":1,"coverage_features":0,"input":{"seed":1,"max_preemptions":1,"yield_budget":0,"faults":[],"choice_prefix":[],"preemption_overrides":{}},"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}`},
			{"non_canonical_override_key", `{"schema_version":1,"command":"fuzz","outcome":"failure_found","duration_ms":1,"data":{"runs_executed":1,"runs_attempted":1,"coverage_features":0,"input":{"seed":1,"max_preemptions":1,"yield_budget":1,"faults":[],"choice_prefix":[],"preemption_overrides":{"01":1}},"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}`},
			{"old_total_features", `{"schema_version":1,"command":"fuzz","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":0,"runs_attempted":0,"total_features":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}`},
		}
		for _, tc := range badFuzzCases {
			if _, err := parseFuzzResult([]byte(tc.raw), nil, 0); err == nil {
				t.Errorf("fuzz %s: expected error", tc.name)
			}
		}

		// Invalid JSON returns error.
		if _, err := Sweep(context.Background(), []string{"./h"}, SweepOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=not-json", "PGSIM_GO_HELPER_EXIT_CODE=3"},
		}); err == nil {
			t.Error("expected error for invalid JSON stdout")
		}

		// Error envelope returns error.
		errEnv := `{"schema_version":1,"command":"sweep","outcome":"error","error":{"code":"pg_unreachable","message":"refused"}}`
		if _, err := Sweep(context.Background(), []string{"./h"}, SweepOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + errEnv, "PGSIM_GO_HELPER_EXIT_CODE=3"},
		}); err == nil || !strings.Contains(err.Error(), "pg_unreachable") {
			t.Errorf("expected pg_unreachable error, got %v", err)
		}
	})

	t.Run("fuzz_pass_domain_failure_and_errors", func(t *testing.T) {
		passJSON := `{"schema_version":1,"command":"fuzz","outcome":"all_passed","duration_ms":55,"data":{"runs_executed":10,"runs_attempted":12,"corpus_size":4,"coverage_features":19,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}`
		res, err := Fuzz(context.Background(), []string{"./h"}, FuzzOptions{
			Upstream:      "postgres://postgres@127.0.0.1:5432/db",
			Binary:        testExecutable(t),
			MaxIterations: 10,
			Env:           []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + passJSON, "PGSIM_GO_HELPER_EXIT_CODE=0"},
		})
		if err != nil {
			t.Fatalf("Fuzz pass err: %v", err)
		}
		if !res.OK || res.ExitCode != 0 || res.Outcome != "all_passed" || res.RunsExecuted != 10 || res.RunsAttempted != 12 || res.CoverageFeatures != 19 {
			t.Fatalf("unexpected Fuzz pass result: %+v", res)
		}
		if res.CorpusSize == nil || *res.CorpusSize != 4 {
			t.Fatalf("expected CorpusSize=4, got %v", res.CorpusSize)
		}

		failJSON := `{"schema_version":1,"command":"fuzz","outcome":"failure_found","duration_ms":42,"data":{"runs_executed":3,"runs_attempted":4,"coverage_features":11,"run_index":2,"reason":"invariant violated","input":{"seed":7,"max_preemptions":2,"yield_budget":10,"faults":[{"worker":1,"site_index":0,"kind":"statement_timeout"}],"choice_prefix":[1,0],"preemption_overrides":{"5":2}},"trace_out":"/tmp/fuzz.trace","observed_site_count":3,"faults_fired":[{"worker":1,"site_index":0,"kind":"statement_timeout"}],"deadlocks":[[1,2]],"choices":[{"index":0,"worker":1,"domain_len":2,"value":1}],"harness_exit_code":1,"harness_stderr_tail":"assertion failed","next_commands":{"inspect":"pgsim inspect /tmp/fuzz.trace","replay":"pgsim replay /tmp/fuzz.trace","shrink":"pgsim shrink /tmp/fuzz.trace"}}}`
		failRes, err := Fuzz(context.Background(), []string{"./h"}, FuzzOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + failJSON, "PGSIM_GO_HELPER_EXIT_CODE=1"},
		})
		if err != nil {
			t.Fatalf("Fuzz domain failure should return nil error, got: %v", err)
		}
		if failRes.OK || failRes.ExitCode != 1 || failRes.Outcome != "failure_found" || failRes.RunIndex == nil || *failRes.RunIndex != 2 || failRes.Reason != "invariant violated" || failRes.TraceOut != "/tmp/fuzz.trace" {
			t.Fatalf("unexpected Fuzz failure result: %+v", failRes)
		}
		if failRes.Input == nil || failRes.Input.Seed != 7 || failRes.Input.MaxPreemptions != 2 || failRes.Input.YieldBudget != 10 {
			t.Fatalf("unexpected Fuzz input: %+v", failRes.Input)
		}
		if len(failRes.Input.Faults) != 1 || failRes.Input.Faults[0].Kind != "statement_timeout" || !reflect.DeepEqual(failRes.Input.ChoicePrefix, []int{1, 0}) || failRes.Input.PreemptionOverrides[StepIndex(5)] != WorkerID(2) {
			t.Fatalf("unexpected Fuzz genome fields: %+v", failRes.Input)
		}
		if failRes.NextCommands == nil || failRes.NextCommands.Shrink != "pgsim shrink /tmp/fuzz.trace" {
			t.Fatalf("unexpected NextCommands: %+v", failRes.NextCommands)
		}

		// Unexpected outcome returns error.
		badOutcome := `{"schema_version":1,"command":"fuzz","outcome":"unknown","duration_ms":1,"data":{"runs_executed":0,"runs_attempted":0,"coverage_features":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}`
		if _, err := parseFuzzResult([]byte(badOutcome), nil, 0); err == nil {
			t.Error("expected error for unexpected fuzz outcome")
		}
	})

	t.Run("shrink_reproduced_not_reproduced_and_errors", func(t *testing.T) {
		reproJSON := `{"schema_version":1,"command":"shrink","outcome":"reproduced","duration_ms":80,"data":{"initial_size":6,"final_size":2,"evaluations":9,"workers":[1,2],"faults":[{"worker":1,"site_index":0,"kind":"ambiguous_commit"}],"preemptions":[{"step":4,"next_worker":2}],"choices":[{"index":0,"worker":1,"domain_len":2,"value":1}],"trace_out":"/tmp/min.trace","next_commands":{"inspect":"pgsim inspect /tmp/min.trace","replay":"pgsim replay /tmp/min.trace","shrink":"pgsim shrink /tmp/min.trace"}}}`
		res, err := Shrink(context.Background(), "/tmp/fail.trace", []string{"./h"}, ShrinkOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			TraceOut: "/tmp/min.trace",
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + reproJSON, "PGSIM_GO_HELPER_EXIT_CODE=0"},
		})
		if err != nil {
			t.Fatalf("Shrink reproduced err: %v", err)
		}
		if !res.OK || res.ExitCode != 0 || res.Outcome != "reproduced" || !res.Reproduced() || res.InitialSize != 6 || res.FinalSize == nil || *res.FinalSize != 2 || res.Evaluations != 9 {
			t.Fatalf("unexpected Shrink reproduced result: %+v", res)
		}
		if !reflect.DeepEqual(res.Workers, []WorkerID{1, 2}) || len(res.Faults) != 1 || res.Faults[0].Kind != "ambiguous_commit" {
			t.Fatalf("unexpected Shrink workers/faults: %+v", res)
		}
		if len(res.Preemptions) != 1 || res.Preemptions[0].Step != 4 || res.Preemptions[0].NextWorker != WorkerID(2) {
			t.Fatalf("unexpected Shrink preemptions: %+v", res.Preemptions)
		}
		if len(res.Choices) != 1 || res.Choices[0].DomainLen != 2 || res.Choices[0].Value != 1 || res.TraceOut != "/tmp/min.trace" {
			t.Fatalf("unexpected Shrink choices/trace_out: %+v", res)
		}

		notReproJSON := `{"schema_version":1,"command":"shrink","outcome":"not_reproduced","duration_ms":15,"data":{"initial_size":6,"evaluations":1}}`
		nrRes, err := Shrink(context.Background(), "/tmp/fail.trace", []string{"./h"}, ShrinkOptions{
			Upstream: "postgres://postgres@127.0.0.1:5432/db",
			Binary:   testExecutable(t),
			Env:      []string{helperModeEnv + "=cli_json", "PGSIM_GO_HELPER_STDOUT=" + notReproJSON, "PGSIM_GO_HELPER_EXIT_CODE=1"},
		})
		if err != nil {
			t.Fatalf("Shrink not_reproduced should return nil error, got: %v", err)
		}
		if nrRes.OK || nrRes.ExitCode != 1 || nrRes.Outcome != "not_reproduced" || nrRes.Reproduced() || nrRes.FinalSize != nil || nrRes.Evaluations != 1 {
			t.Fatalf("unexpected Shrink not_reproduced result: %+v", nrRes)
		}

		// Reproduced without final_size returns error.
		missingFinal := `{"schema_version":1,"command":"shrink","outcome":"reproduced","duration_ms":5,"data":{"initial_size":1,"evaluations":1,"workers":[],"faults":[],"preemptions":[],"choices":[]}}`
		if _, err := parseShrinkResult([]byte(missingFinal), nil, 0); err == nil {
			t.Error("expected error for shrink reproduced missing final_size")
		}
	})

	t.Run("spec_vector_cli_envelopes", func(t *testing.T) {
		rawDoc, err := os.ReadFile(filepath.Join("..", "..", "spec", "vectors", "cli-envelopes.json"))
		if err != nil {
			t.Fatalf("read cli-envelopes.json: %v", err)
		}
		var doc struct {
			Envelopes []struct {
				Name    string          `json:"name"`
				Payload json.RawMessage `json:"payload"`
			} `json:"envelopes"`
			ServerEvents []struct {
				Name    string          `json:"name"`
				Payload json.RawMessage `json:"payload"`
			} `json:"server_events"`
		}
		if err := json.Unmarshal(rawDoc, &doc); err != nil {
			t.Fatalf("unmarshal cli-envelopes.json: %v", err)
		}
		for _, ev := range doc.ServerEvents {
			switch {
			case strings.HasPrefix(ev.Name, "ready"):
				if _, err := parseReadyEvent(ev.Payload); err != nil {
					t.Errorf("server_event %s: %v", ev.Name, err)
				}
			case strings.HasPrefix(ev.Name, "completed"):
				if _, err := parseCompletedEvent(ev.Payload); err != nil {
					t.Errorf("server_event %s: %v", ev.Name, err)
				}
			case strings.HasPrefix(ev.Name, "error"):
				if se := parseErrorEvent(ev.Payload); se.Op != "event" {
					t.Errorf("server_event %s: unexpected error op %q: %v", ev.Name, se.Op, se)
				}
			}
		}
		byName := make(map[string]json.RawMessage, len(doc.Envelopes))
		for _, e := range doc.Envelopes {
			byName[e.Name] = e.Payload
		}
		if res, err := parseSweepResult(byName["sweep_all_passed"], nil, 0); err != nil || !res.OK {
			t.Errorf("sweep_all_passed: res=%+v err=%v", res, err)
		}
		if res, err := parseSweepResult(byName["sweep_baseline_failed"], nil, 1); err != nil || res.OK || res.Outcome != "baseline_failed" {
			t.Errorf("sweep_baseline_failed: res=%+v err=%v", res, err)
		}
		if res, err := parseSweepResult(byName["sweep_failure_found_with_shrunk"], nil, 1); err != nil || res.Shrunk == nil || !res.Shrunk.Reproduced() {
			t.Errorf("sweep_failure_found_with_shrunk: res=%+v err=%v", res, err)
		}
		if res, err := parseShrinkResult(byName["shrink_reproduced"], nil, 0); err != nil || !res.OK || res.Choices[0].DomainLen != 4 {
			t.Errorf("shrink_reproduced: res=%+v err=%v", res, err)
		}
		if res, err := parseShrinkResult(byName["shrink_not_reproduced"], nil, 1); err != nil || res.OK || res.FinalSize != nil {
			t.Errorf("shrink_not_reproduced: res=%+v err=%v", res, err)
		}
		if res, err := parseExploreResult(byName["explore_all_passed"], nil, 0); err != nil || !res.OK {
			t.Errorf("explore_all_passed: res=%+v err=%v", res, err)
		}
		if res, err := parseExploreResult(byName["explore_failure_found"], nil, 1); err != nil || res.OK || res.Shrunk == nil || res.Shrunk.Reproduced() {
			t.Errorf("explore_failure_found: res=%+v err=%v", res, err)
		}
		if res, err := parseFuzzResult(byName["fuzz_all_passed"], nil, 0); err != nil || !res.OK || res.CoverageFeatures != 42 {
			t.Errorf("fuzz_all_passed: res=%+v err=%v", res, err)
		}
		if res, err := parseFuzzResult(byName["fuzz_failure_found"], nil, 1); err != nil || res.OK || res.CoverageFeatures != 19 {
			t.Errorf("fuzz_failure_found: res=%+v err=%v", res, err)
		}
		if res, err := parseReplayResult(byName["replay_passed"], nil, 0); err != nil || !res.OK || res.Outcome != "passed" || res.ObservedSiteCount != 3 || len(res.Choices) != 1 || res.Choices[0].DomainLen != 2 || res.CoverageFeatures != 5 {
			t.Errorf("replay_passed: res=%+v err=%v", res, err)
		}
		if res, err := parseReplayResult(byName["replay_failed"], nil, 1); err != nil || res.OK || res.Outcome != "failed" || res.Reason != "exit status exit status: 1: invariant violated" || res.ObservedSiteCount != 4 || len(res.FaultsFired) != 1 || res.FaultsFired[0].SiteIndex != 3 || res.CoverageFeatures != 7 || res.HarnessStdoutTail != "out\n" || res.HarnessStderrTail != "invariant violated\n" || res.HarnessExitCode == nil || *res.HarnessExitCode != 1 || res.TraceOut != "replayed.trace" || res.NextCommands == nil || res.NextCommands.Inspect != "pgsim inspect replayed.trace" {
			t.Errorf("replay_failed: res=%+v err=%v", res, err)
		}
		// Parity checks: passed with non-zero exit, failed with exit 0, failed missing reason,
		// and passed ignores failure-only fields.
		if _, err := parseReplayResult(byName["replay_passed"], nil, 1); err == nil {
			t.Errorf("expected error for replay_passed with non-zero exit code")
		}
		if _, err := parseReplayResult(byName["replay_failed"], nil, 0); err == nil {
			t.Errorf("expected error for replay_failed with exit code 0")
		}
		missingReason := []byte(`{"schema_version":1,"command":"replay","outcome":"failed","duration_ms":5,"data":{"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}}`)
		if _, err := parseReplayResult(missingReason, nil, 1); err == nil {
			t.Errorf("expected error for replay_failed without reason")
		}
		passedWithExtra := []byte(`{"schema_version":1,"command":"replay","outcome":"passed","duration_ms":5,"data":{"reason":"ignored","trace_out":"ignored.trace","observed_site_count":1,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":2}}`)
		if res, err := parseReplayResult(passedWithExtra, nil, 0); err != nil || !res.OK || res.Reason != "" || res.TraceOut != "" || res.NextCommands != nil || res.HarnessExitCode != nil {
			t.Errorf("expected replay_passed to omit failure-only fields, got res=%+v err=%v", res, err)
		}
		if _, _, _, _, err := checkCLIEnvelope("inspect", byName["error_invalid_trace"], nil, 2); err == nil || !strings.Contains(err.Error(), "invalid_trace") || !strings.Contains(err.Error(), "expected value at line 1 column 1") {
			t.Errorf("error_invalid_trace: expected invalid_trace error, got %v", err)
		}
	})

	t.Run("replay_and_setup_sql_args", func(t *testing.T) {
		upstream := "postgres://postgres@127.0.0.1:5432/db"
		setup := "CREATE TABLE t(id int);"
		reset := "TRUNCATE t;"

		args, err := buildReplayArgs("/tmp/min.trace", []string{"./harness"}, ReplayOptions{
			Upstream:    upstream,
			Divergence:  DivergenceFallback,
			FaultPolicy: FaultPolicyPermissive,
			SetupSQL:    setup,
			ResetSQL:    reset,
			TraceOut:    "/tmp/out.trace",
			ExtraArgs:   []string{"--compact"},
		})
		if err != nil {
			t.Fatalf("buildReplayArgs failed: %v", err)
		}
		want := []string{
			"replay", "/tmp/min.trace",
			"--upstream", upstream,
			"--divergence", "fallback",
			"--fault-policy", "permissive",
			"--setup-sql", setup,
			"--reset-sql", reset,
			"--trace-out", "/tmp/out.trace",
			"--compact",
			"--", "./harness",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("buildReplayArgs = %v, want %v", args, want)
		}

		cases := []struct {
			name string
			fn   func() ([]string, error)
		}{
			{"explore", func() ([]string, error) {
				return buildExploreArgs([]string{"./h"}, ExploreOptions{Upstream: upstream, SetupSQL: setup, ResetSQL: reset})
			}},
			{"sweep", func() ([]string, error) {
				return buildSweepArgs([]string{"./h"}, SweepOptions{Upstream: upstream, SetupSQL: setup, ResetSQL: reset})
			}},
			{"fuzz", func() ([]string, error) {
				return buildFuzzArgs([]string{"./h"}, FuzzOptions{Upstream: upstream, SetupSQL: setup, ResetSQL: reset})
			}},
			{"shrink", func() ([]string, error) {
				return buildShrinkArgs("/tmp/in.trace", []string{"./h"}, ShrinkOptions{Upstream: upstream, SetupSQL: setup, ResetSQL: reset})
			}},
		}
		for _, tc := range cases {
			got, err := tc.fn()
			if err != nil {
				t.Fatalf("%s args error: %v", tc.name, err)
			}
			setupIdx := slices.Index(got, "--setup-sql")
			resetIdx := slices.Index(got, "--reset-sql")
			if setupIdx == -1 || resetIdx == -1 || setupIdx >= resetIdx {
				t.Errorf("%s: expected --setup-sql before --reset-sql, got %v", tc.name, got)
			}
		}

		if _, err := buildReplayArgs("", []string{"./h"}, ReplayOptions{Upstream: upstream}); err == nil {
			t.Error("expected error for empty trace path")
		}
		if _, err := buildReplayArgs("/tmp/in.trace", []string{"./h"}, ReplayOptions{Upstream: upstream, Divergence: DivergenceMode("bogus")}); err == nil {
			t.Error("expected error for invalid divergence")
		}
		if _, err := buildReplayArgs("/tmp/in.trace", []string{"./h"}, ReplayOptions{Upstream: upstream, ExtraArgs: []string{"--"}}); err == nil {
			t.Error("expected error for '--' in extra_args")
		}
	})
}

func TestProofCarryingDomainTypesAndSidecarModes(t *testing.T) {
	t.Run("sql_fingerprint", func(t *testing.T) {
		fp, err := ParseSQLFingerprint("0123456789abcdef")
		if err != nil || !fp.Valid() || fp.IsZero() || fp.String() != "0123456789abcdef" {
			t.Fatalf("ParseSQLFingerprint failed: (%v, %v)", fp, err)
		}
		encoded, err := json.Marshal(fp)
		if err != nil || string(encoded) != `"0123456789abcdef"` {
			t.Fatalf("MarshalJSON = (%s, %v)", encoded, err)
		}
		var decoded SQLFingerprint
		if err := json.Unmarshal(encoded, &decoded); err != nil || decoded != fp {
			t.Fatalf("UnmarshalJSON = (%v, %v)", decoded, err)
		}
		for _, bad := range []string{"", "deadbeef", "0x0123456789abcd", "0123456789ABCDEF"} {
			if _, err := ParseSQLFingerprint(bad); err == nil {
				t.Errorf("ParseSQLFingerprint(%q) succeeded, want error", bad)
			}
		}
		norm, err := ParseSQLFingerprintInput("0xDEADBEEF")
		if err != nil || norm.String() != "00000000deadbeef" {
			t.Fatalf("ParseSQLFingerprintInput(0xDEADBEEF) = (%q, %v)", norm, err)
		}
		if padded, err := ParseSQLFingerprintInput("0123456789abcdef0"); err != nil || padded.String() != "123456789abcdef0" {
			t.Fatalf("ParseSQLFingerprintInput(0123456789abcdef0) = (%q, %v)", padded, err)
		}
		for _, bad := range []string{"", "0x", "xyz", "10000000000000000"} {
			if _, err := ParseSQLFingerprintInput(bad); err == nil {
				t.Errorf("ParseSQLFingerprintInput(%q) succeeded, want error", bad)
			}
		}
		var zero SQLFingerprint
		if zero.Valid() || !zero.IsZero() || zero.String() != "" {
			t.Fatalf("unexpected zero SQLFingerprint: %+v", zero)
		}
	})

	t.Run("enums_and_command", func(t *testing.T) {
		if k, err := ParseFaultKind("statement_timeout"); err != nil || !k.Valid() {
			t.Fatalf("ParseFaultKind failed: (%q, %v)", k, err)
		}
		if _, err := ParseFaultKind("StatementTimeout"); err == nil {
			t.Error("expected error for invalid FaultKind")
		}
		if sk, err := ParseSiteKind("commit_boundary"); err != nil || !sk.Valid() {
			t.Fatalf("ParseSiteKind failed: (%q, %v)", sk, err)
		}
		if _, err := ParseSiteKind("CommitBoundary"); err == nil {
			t.Error("expected error for invalid SiteKind")
		}
		if iso, err := ParseIsolationLevel("serializable"); err != nil || !iso.Valid() {
			t.Fatalf("ParseIsolationLevel failed: (%q, %v)", iso, err)
		}
		if _, err := ParseIsolationLevel("Serializable"); err == nil {
			t.Error("expected error for invalid IsolationLevel")
		}
		if s, err := ParseSamplingStrategy("uniform"); err != nil || !s.Valid() {
			t.Fatalf("ParseSamplingStrategy failed: (%q, %v)", s, err)
		}
		if d, err := ParseExploreDivergence("fail_fast"); err != nil || !d.Valid() {
			t.Fatalf("ParseExploreDivergence failed: (%q, %v)", d, err)
		}
		if step, err := ParseStepIndex("42"); err != nil || step.String() != "42" {
			t.Fatalf("ParseStepIndex failed: (%v, %v)", step, err)
		}
		if _, err := ParseStepIndex("01"); err == nil {
			t.Error("expected error for non-canonical StepIndex")
		}
		cmd, err := NewNonEmptyCommand("./harness", "-mode", "fixed")
		if err != nil || !cmd.Valid() {
			t.Fatalf("NewNonEmptyCommand failed: (%+v, %v)", cmd, err)
		}
		args := cmd.Args()
		args[0] = "mutated"
		if cmd.Args()[0] != "./harness" {
			t.Fatal("NonEmptyCommand.Args did not return a defensive copy")
		}
		if _, err := NewNonEmptyCommand(); err == nil {
			t.Error("expected error for empty command")
		}
		if _, err := NewNonEmptyCommand("./h", ""); err == nil {
			t.Error("expected error for empty command entry")
		}
	})

	t.Run("fault_spec_and_sidecar_modes", func(t *testing.T) {
		spec, err := ParseFaultSpec("1:2:ambiguous_commit")
		if err != nil || !spec.Valid() || spec.String() != "w1:2:ambiguous_commit" {
			t.Fatalf("ParseFaultSpec failed: (%q, %v)", spec, err)
		}
		spec2, err := ParseFaultSpec("w3:0:disconnect")
		if err != nil || spec2.String() != "w3:0:disconnect" {
			t.Fatalf("ParseFaultSpec(w3) failed: (%q, %v)", spec2, err)
		}
		for _, bad := range []string{"", "1:2", "x1:0:disconnect", "1:-1:disconnect", "1:0:BadKind"} {
			if _, err := ParseFaultSpec(bad); err == nil {
				t.Errorf("ParseFaultSpec(%q) succeeded, want error", bad)
			}
		}

		ep := mustParseEndpoint(t, "postgres://postgres@127.0.0.1:5432/db")
		common := defaultCommonSidecarConfig(ep)
		proxy := &proxyModeConfig{seed: Ptr(uint64(7)), faults: []FaultSpec{spec}}
		proxyArgs := buildSidecarArgs(common, proxy, parsedTLSOptions{})
		if proxyArgs[0] != "proxy" || !slices.Contains(proxyArgs, "w1:2:ambiguous_commit") {
			t.Fatalf("unexpected proxy args: %v", proxyArgs)
		}
		replay := &replayModeConfig{tracePath: "/tmp/a.trace", divergence: DivergenceStrict}
		replayArgs := buildSidecarArgs(common, replay, parsedTLSOptions{})
		if replayArgs[0] != "replay" || replayArgs[1] != "/tmp/a.trace" || !slices.Contains(replayArgs, "strict") {
			t.Fatalf("unexpected replay args: %v", replayArgs)
		}
		if _, err := ReplaySidecar(context.Background(), ep.String(), "   "); err == nil {
			t.Error("expected error for whitespace-only tracePath")
		}
		if _, err := StartSidecar(context.Background(), ep.String(), WithFaults("invalid-spec")); err == nil {
			t.Error("expected error for invalid fault spec in WithFaults")
		}
		if _, err := StartSidecar(context.Background(), ep.String(), WithTraceOut("   ")); err == nil {
			t.Error("expected error for whitespace-only TraceOut")
		}
		if _, err := StartSidecar(context.Background(), ep.String(), WithTraceOut("")); err == nil {
			t.Error("expected error for empty TraceOut")
		}
		if _, err := StartSidecar(context.Background(), ep.String(), WithExtraArgs("--")); err == nil {
			t.Error("expected error for '--' in WithExtraArgs")
		}
		if _, err := ParseHostPort("127.0.0.1:05432"); err == nil {
			t.Error("expected error for leading-zero TCP port")
		}
		if _, err := parseChoiceDecisionArray(map[string]json.RawMessage{
			"choices": json.RawMessage(`[{"index":0,"worker":1,"domain_len":2,"value":5}]`),
		}, "choices", "test"); err == nil {
			t.Error("expected error for out-of-bounds ChoiceDecision value >= domain_len")
		}
	})

	t.Run("worker_filter_zero_and_worker_url", func(t *testing.T) {
		var zero WorkerFilter
		if !zero.IsAll() || !zero.Allows(99) || zero.IDs() != nil {
			t.Fatalf("unexpected zero WorkerFilter behavior: %+v", zero)
		}
		proxyHP, err := ParseHostPort("127.0.0.1:6432")
		if err != nil {
			t.Fatal(err)
		}
		ep := mustParseEndpoint(t, "postgres://postgres@127.0.0.1:5432/db")
		w := NewWorkerWithURL(3, nil, proxyHP, ep)
		want := "postgres://postgres@127.0.0.1:6432/db?application_name=pgsim:3"
		if got := w.URL(); got != want {
			t.Fatalf("Worker.URL() = %q, want %q", got, want)
		}
		if NewWorker(3, nil, proxyHP).URL() != "" {
			t.Fatal("expected empty URL when proxyURL is zero")
		}
	})

	t.Run("parse_rpc_response_sealed_variants", func(t *testing.T) {
		if resp, poison, err := parseRPCResponse("reg", []byte(`{"status":"ok"}`)); err != nil || poison {
			t.Fatalf("ok parse failed: (%T, %v, %v)", resp, poison, err)
		} else if _, ok := resp.(okRPCResponse); !ok {
			t.Fatalf("expected okRPCResponse, got %T", resp)
		}
		if resp, poison, err := parseRPCResponse("err", []byte(`{"status":"error","message":"boom"}`)); err == nil || poison {
			t.Fatalf("error parse unexpected: (%T, %v, %v)", resp, poison, err)
		} else if errResp, ok := resp.(errorRPCResponse); !ok || errResp.message != "boom" {
			t.Fatalf("expected errorRPCResponse{message:boom}, got %#v", resp)
		}
		if _, poison, err := parseRPCResponse("ok", []byte(`{"status":"ok","extra":1}`)); err == nil || !poison {
			t.Fatalf("expected poison error for extra key, got (poison=%v, err=%v)", poison, err)
		}
		if _, poison, err := parseRPCResponse("ok", []byte(`{"status":"ok"}{"trailing":true}`)); err == nil || !poison {
			t.Fatalf("expected poison error for trailing JSON, got (poison=%v, err=%v)", poison, err)
		}
		if resp, poison, err := parseRPCResponse("x", []byte(`{"status":"future_status"}`)); err != nil || poison || resp.statusName() != "future_status" {
			t.Fatalf("unexpected unknown status result: (%T, %v, %v)", resp, poison, err)
		}
	})
}

func TestSegmentBRegressions(t *testing.T) {
	t.Run("url_parse_errors_redact_credentials", func(t *testing.T) {
		cases := []struct {
			raw    string
			secret string
		}{
			{"postgres://alice:topsecret@127.0.0.1:99999/db", "topsecret"},
			{"postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "pw1"},
			{"postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "qpass"},
			{"postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "spass"},
			{"postgres://alice:pa/ss?w=1@127.0.0.1:99999/db", "pa/ss?w=1"},
			{"postgres://alice:pa/ss@127.0.0.1:bad/db?Password=CapSecret", "pa/ss"},
			{"postgres://alice:pa/ss@127.0.0.1:bad/db?Password=CapSecret", "CapSecret"},
			{"postgres:/alice:noscheme_pw@127.0.0.1:5432/db", "noscheme_pw"},
			{"alice:bare_pw@127.0.0.1:5432/db", "bare_pw"},
			{"host=127.0.0.1 user=alice password=kv_secret sslpassword='ssl secret'", "kv_secret"},
			{"host=127.0.0.1 user=alice password=kv_secret sslpassword='ssl secret'", "ssl secret"},
		}
		for _, tc := range cases {
			if got := redactURLCredentials(tc.raw); strings.Contains(got, tc.secret) {
				t.Errorf("redactURLCredentials(%q) leaked %q: %q", tc.raw, tc.secret, got)
			}
			_, err := ParseEndpoint(tc.raw)
			if err == nil {
				t.Fatalf("ParseEndpoint(%q) unexpectedly succeeded", tc.raw)
			}
			if strings.Contains(err.Error(), tc.secret) {
				t.Errorf("ParseEndpoint(%q) error leaked %q: %v", tc.raw, tc.secret, err)
			}
		}
		if got := redactURLCredentials("postgres://127.0.0.1:5432/db?sslmode=disable"); got != "postgres://127.0.0.1:5432/db?sslmode=disable" {
			t.Errorf("benign URL changed: %q", got)
		}
	})

	t.Run("rpc_read_bounded_line_exact_and_crlf", func(t *testing.T) {
		const limit = 16
		newClient := func(data string) *ControlRPCClient {
			return &ControlRPCClient{reader: bufio.NewReaderSize(strings.NewReader(data), 8)}
		}
		exactLF := strings.Repeat("a", limit) + "\n"
		if got, err := newClient(exactLF).readBoundedLine("op", limit); err != nil || len(got) != limit {
			t.Fatalf("exact LF: got (%q, %v), want len=%d", got, err, limit)
		}
		exactCRLF := strings.Repeat("b", limit) + "\r\n"
		if got, err := newClient(exactCRLF).readBoundedLine("op", limit); err != nil || len(got) != limit {
			t.Fatalf("exact CRLF: got (%q, %v), want len=%d", got, err, limit)
		}
		overLF := strings.Repeat("c", limit+1) + "\n"
		if _, err := newClient(overLF).readBoundedLine("op", limit); err == nil {
			t.Fatal("expected error for limit+1 LF")
		}
		overCRLF := strings.Repeat("d", limit+1) + "\r\n"
		if _, err := newClient(overCRLF).readBoundedLine("op", limit); err == nil {
			t.Fatal("expected error for limit+1 CRLF")
		}
	})

	t.Run("stdout_event_writer_exact_and_crlf", func(t *testing.T) {
		ready := `{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:5000","rpc_listen":"127.0.0.1:5001"}`
		limit := len(ready)

		runWrite := func(chunks ...string) (readyResult, *SidecarError) {
			readyCh := make(chan readyResult, 1)
			var runtimeErr *SidecarError
			w := &stdoutEventWriter{
				maxLine: limit,
				readyCh: readyCh,
				onError: func(err *SidecarError) { runtimeErr = err },
			}
			for _, ch := range chunks {
				_, _ = w.Write([]byte(ch))
			}
			w.finish()
			return <-readyCh, runtimeErr
		}

		if res, err := runWrite(ready + "\n"); res.err != nil || err != nil {
			t.Fatalf("exact LF failed: (%v, %v)", res.err, err)
		}
		if res, err := runWrite(ready + "\r\n"); res.err != nil || err != nil {
			t.Fatalf("exact CRLF failed: (%v, %v)", res.err, err)
		}
		// Split right between '\r' and '\n'.
		if res, err := runWrite(ready+"\r", "\n"); res.err != nil || err != nil {
			t.Fatalf("split exact CRLF failed: (%v, %v)", res.err, err)
		}
		if res, _ := runWrite(ready + " \n"); res.err == nil {
			t.Fatal("expected error for limit+1 LF")
		}
		if res, _ := runWrite(ready + " \r\n"); res.err == nil {
			t.Fatal("expected error for limit+1 CRLF")
		}
		if res, _ := runWrite(ready + "\r"); res.err == nil {
			t.Fatal("expected error for limit+1 trailing CR at EOF")
		}
	})

	t.Run("rpc_malformed_responses_poison", func(t *testing.T) {
		poisonCases := []string{
			`{"status":null}`,
			`{"status":123}`,
			`{"status":""}`,
			`{"status":"error","message":null}`,
			`{"status":"hello","pgsim_version":"0.1.0","capabilities":[]}`,
			`{"status":"hello","protocol_version":null,"pgsim_version":"0.1.0","capabilities":[]}`,
			`{"status":"hello","protocol_version":999,"pgsim_version":"0.1.0","capabilities":[]}`,
			`{"status":"hello","protocol_version":1,"capabilities":[]}`,
			`{"status":"hello","protocol_version":1,"pgsim_version":"0.1.0"}`,
			`{"status":"hello","protocol_version":1,"pgsim_version":"0.1.0","capabilities":[null]}`,
			`{"status":"choice"}`,
			`{"status":"choice","value":null}`,
			`{"status":"status","step":0}`,
			`{"status":"status","workers":null,"step":0}`,
			`{"status":"status","workers":{}}`,
			`{"status":"status","workers":{},"step":null}`,
			`{"status":"status","workers":{"01":"runnable"},"step":0}`,
			`{"status":"status","workers":{"99999999999":"runnable"},"step":0}`,
			`{"status":"status","workers":{"1":"bogus_state"},"step":0}`,
		}
		for _, raw := range poisonCases {
			_, poison, err := parseRPCResponse("op", []byte(raw))
			if err == nil || !poison {
				t.Errorf("parseRPCResponse(%s) = (poison=%v, err=%v), want (poison=true, err!=nil)", raw, poison, err)
			}
		}
	})

	t.Run("sidecar_close_surfaces_malformed_completed_event", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("shell script test")
		}
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			return map[string]any{"status": "ok"}
		})
		defer srv.close()

		dir := t.TempDir()
		script := filepath.Join(dir, "bad_completed.sh")
		body := fmt.Sprintf(`#!/bin/sh
printf '{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:54321","rpc_listen":"%s"}\n'
printf '{"schema_version":1,"event":"completed","trace":"not-an-object","observed_sites":[],"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"duration_ms":1}\n'
sleep 0.1
exit 0
`, srv.addr().String())
		if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		sc, err := StartSidecar(
			context.Background(),
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(script),
			WithStartupTimeout(5*time.Second),
			WithShutdownTimeout(2*time.Second),
		)
		if err != nil {
			t.Fatalf("StartSidecar: %v", err)
		}
		closeErr := sc.Close()
		var se *SidecarError
		if !errors.As(closeErr, &se) || se.Op != "completed" {
			t.Fatalf("Close() err = %T (%v), want *SidecarError with Op=completed", closeErr, closeErr)
		}
	})

	t.Run("runner_cancel_terminates_process_group", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("shell script test")
		}
		dir := t.TempDir()
		pidFile := filepath.Join(dir, "grandchild.pid")
		termFile := filepath.Join(dir, "got_term")
		script := filepath.Join(dir, "hang_pg.sh")
		body := fmt.Sprintf(`#!/bin/sh
trap 'echo term > "%s"; exit 143' TERM
(sleep 30) &
echo "$!" > "%s"
wait
`, termFile, pidFile)
		if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, _, _, err := runCLICommand(ctx, "explore", script, "", []string{}, nil)
			done <- err
		}()

		deadline := time.Now().Add(3 * time.Second)
		var pidBytes []byte
		for time.Now().Before(deadline) {
			data, err := os.ReadFile(pidFile)
			if err == nil && strings.TrimSpace(string(data)) != "" {
				pidBytes = data
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if len(pidBytes) == 0 {
			cancel()
			t.Fatal("grandchild pid file was not written")
		}

		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("runCLICommand err = %v, want context.Canceled", err)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("runCLICommand did not terminate after context cancel")
		}

		if _, err := os.Stat(termFile); err != nil {
			t.Fatalf("expected parent to receive SIGTERM from process-group cancel: %v", err)
		}
		var grandchildPID int
		if _, err := fmt.Sscanf(strings.TrimSpace(string(pidBytes)), "%d", &grandchildPID); err != nil {
			t.Fatalf("parse grandchild pid %q: %v", string(pidBytes), err)
		}
		reapDeadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(reapDeadline) {
			proc, err := os.FindProcess(grandchildPID)
			if err != nil {
				break
			}
			if runtime.GOOS == "linux" {
				if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", grandchildPID)); statErr != nil {
					return
				}
			} else if proc.Pid == 0 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		if runtime.GOOS == "linux" {
			if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", grandchildPID)); statErr == nil {
				t.Fatalf("grandchild pid %d still alive after process-group cancel", grandchildPID)
			}
		}
	})

	t.Run("runner_leading_dash_trace_path_guarded", func(t *testing.T) {
		const upstream = "postgres://postgres@127.0.0.1:5432/db"
		shrinkArgs, err := buildShrinkArgs("-weird.trace", []string{"app"}, ShrinkOptions{Upstream: upstream})
		if err != nil {
			t.Fatalf("buildShrinkArgs: %v", err)
		}
		if shrinkArgs[1] != "./-weird.trace" {
			t.Fatalf("shrink trace arg = %q, want %q", shrinkArgs[1], "./-weird.trace")
		}
		replayArgs, err := buildReplayArgs("-weird.trace", []string{"app"}, ReplayOptions{Upstream: upstream})
		if err != nil {
			t.Fatalf("buildReplayArgs: %v", err)
		}
		if replayArgs[1] != "./-weird.trace" {
			t.Fatalf("replay trace arg = %q, want %q", replayArgs[1], "./-weird.trace")
		}
		normalArgs, err := buildReplayArgs("sub/ok.trace", []string{"app"}, ReplayOptions{Upstream: upstream})
		if err != nil {
			t.Fatalf("buildReplayArgs normal: %v", err)
		}
		if normalArgs[1] != "sub/ok.trace" {
			t.Fatalf("normal replay trace arg = %q, want %q", normalArgs[1], "sub/ok.trace")
		}
	})

	t.Run("runner_dir_forwarded_to_subprocess", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("shell script test")
		}
		dir := t.TempDir()
		workDir := filepath.Join(dir, "work")
		if err := os.Mkdir(workDir, 0o755); err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		pwdFile := filepath.Join(dir, "pwd.txt")
		script := filepath.Join(dir, "fake_cli.sh")
		body := fmt.Sprintf(`#!/bin/sh
pwd > "%s"
case "$1" in
  explore) echo '{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"choices":[],"observed_site_count":0,"deadlocks":[],"coverage_features":0}}' ;;
  sweep)   echo '{"schema_version":1,"command":"sweep","outcome":"all_passed","duration_ms":1,"data":{"faults_tested":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"coverage_features":0}}' ;;
  fuzz)    echo '{"schema_version":1,"command":"fuzz","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"runs_attempted":1,"coverage_features":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}' ;;
  shrink)  echo '{"schema_version":1,"command":"shrink","outcome":"reproduced","duration_ms":1,"data":{"initial_size":1,"final_size":1,"evaluations":1,"workers":[],"faults":[],"preemptions":[],"choices":[]}}' ;;
  replay)  echo '{"schema_version":1,"command":"replay","outcome":"passed","duration_ms":1,"data":{"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}}' ;;
esac
`, pwdFile)
		if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		resolvedWorkDir, err := filepath.EvalSymlinks(workDir)
		if err != nil {
			resolvedWorkDir = workDir
		}
		checkPwd := func(name string) {
			t.Helper()
			gotBytes, err := os.ReadFile(pwdFile)
			if err != nil {
				t.Fatalf("%s: ReadFile pwd: %v", name, err)
			}
			got := strings.TrimSpace(string(gotBytes))
			if resolvedGot, err := filepath.EvalSymlinks(got); err == nil {
				got = resolvedGot
			}
			if got != resolvedWorkDir {
				t.Fatalf("%s: cmd.Dir = %q, want %q", name, got, resolvedWorkDir)
			}
		}
		const upstream = "postgres://postgres@127.0.0.1:5432/db"
		if _, err := Explore(context.Background(), []string{"app"}, ExploreOptions{Upstream: upstream, Binary: script, Dir: workDir}); err != nil {
			t.Fatalf("Explore: %v", err)
		}
		checkPwd("explore")
		if _, err := Sweep(context.Background(), []string{"app"}, SweepOptions{Upstream: upstream, Binary: script, Dir: workDir}); err != nil {
			t.Fatalf("Sweep: %v", err)
		}
		checkPwd("sweep")
		if _, err := Fuzz(context.Background(), []string{"app"}, FuzzOptions{Upstream: upstream, Binary: script, Dir: workDir}); err != nil {
			t.Fatalf("Fuzz: %v", err)
		}
		checkPwd("fuzz")
		if _, err := Shrink(context.Background(), "t.trace", []string{"app"}, ShrinkOptions{Upstream: upstream, Binary: script, Dir: workDir}); err != nil {
			t.Fatalf("Shrink: %v", err)
		}
		checkPwd("shrink")
		if _, err := Replay(context.Background(), "t.trace", []string{"app"}, ReplayOptions{Upstream: upstream, Binary: script, Dir: workDir}); err != nil {
			t.Fatalf("Replay: %v", err)
		}
		checkPwd("replay")
	})

	t.Run("check_cli_envelope_returns_protocol_version_error", func(t *testing.T) {
		raw := []byte(`{"schema_version":99,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{}}`)
		_, err := parseExploreResult(raw, nil, 0)
		var protoErr *ProtocolVersionError
		if !errors.As(err, &protoErr) {
			t.Fatalf("expected wrapped *ProtocolVersionError, got %T: %v", err, err)
		}
		if protoErr.ServerVersion != 99 || protoErr.ExpectedVersion != CLISchemaVersion {
			t.Fatalf("unexpected ProtocolVersionError: %+v", protoErr)
		}
	})

	t.Run("sidecar_connection_url_rejected_after_close", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("shell script test")
		}
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			return map[string]any{"status": "ok"}
		})
		defer srv.close()

		dir := t.TempDir()
		script := filepath.Join(dir, "mock_sidecar.sh")
		body := fmt.Sprintf(`#!/bin/sh
printf '{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:54321","rpc_listen":"%s"}\n'
sleep 5
`, srv.addr().String())
		if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		sc, err := StartSidecar(
			context.Background(),
			"postgres://postgres@127.0.0.1:5432/db",
			WithBinary(script),
			WithStartupTimeout(5*time.Second),
			WithShutdownTimeout(2*time.Second),
		)
		if err != nil {
			t.Fatalf("StartSidecar: %v", err)
		}
		base := mustParseEndpoint(t, "postgres://postgres@127.0.0.1:5432/db")
		if got := sc.ConnectionURL(base, "pgsim:1"); !strings.Contains(got.String(), "127.0.0.1:54321") {
			t.Fatalf("ConnectionURL before Close = %q, want proxy endpoint", got)
		}
		_ = sc.Close()
		if _, err := sc.Worker(context.Background(), 1); !errors.Is(err, ErrSidecarClosed) {
			t.Fatalf("Worker after Close err = %v, want ErrSidecarClosed", err)
		}
	})

	t.Run("runner_decode_rejects_contradictory_exit_code_and_outcome", func(t *testing.T) {
		explorePass := []byte(`{"schema_version":1,"command":"explore","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"choices":[],"observed_site_count":0,"deadlocks":[],"coverage_features":0}}`)
		exploreFail := []byte(`{"schema_version":1,"command":"explore","outcome":"failure_found","duration_ms":1,"data":{"runs_executed":1,"choices":[],"observed_site_count":0,"deadlocks":[],"coverage_features":0}}`)
		if _, err := parseExploreResult(explorePass, nil, 1); err == nil {
			t.Fatal("expected explore all_passed with exit 1 to fail")
		}
		if _, err := parseExploreResult(exploreFail, nil, 0); err == nil {
			t.Fatal("expected explore failure_found with exit 0 to fail")
		}

		sweepPass := []byte(`{"schema_version":1,"command":"sweep","outcome":"all_passed","duration_ms":1,"data":{"faults_tested":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"coverage_features":0}}`)
		sweepBaseFail := []byte(`{"schema_version":1,"command":"sweep","outcome":"baseline_failed","duration_ms":1,"data":{"faults_tested":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"coverage_features":0}}`)
		sweepFail := []byte(`{"schema_version":1,"command":"sweep","outcome":"failure_found","duration_ms":1,"data":{"faults_tested":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"coverage_features":0}}`)
		if _, err := parseSweepResult(sweepPass, nil, 1); err == nil {
			t.Fatal("expected sweep all_passed with exit 1 to fail")
		}
		if _, err := parseSweepResult(sweepBaseFail, nil, 0); err == nil {
			t.Fatal("expected sweep baseline_failed with exit 0 to fail")
		}
		if _, err := parseSweepResult(sweepFail, nil, 0); err == nil {
			t.Fatal("expected sweep failure_found with exit 0 to fail")
		}

		fuzzPass := []byte(`{"schema_version":1,"command":"fuzz","outcome":"all_passed","duration_ms":1,"data":{"runs_executed":1,"runs_attempted":1,"coverage_features":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}`)
		fuzzFail := []byte(`{"schema_version":1,"command":"fuzz","outcome":"failure_found","duration_ms":1,"data":{"runs_executed":1,"runs_attempted":1,"coverage_features":0,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[]}}`)
		if _, err := parseFuzzResult(fuzzPass, nil, 1); err == nil {
			t.Fatal("expected fuzz all_passed with exit 1 to fail")
		}
		if _, err := parseFuzzResult(fuzzFail, nil, 0); err == nil {
			t.Fatal("expected fuzz failure_found with exit 0 to fail")
		}

		shrinkRepro := []byte(`{"schema_version":1,"command":"shrink","outcome":"reproduced","duration_ms":1,"data":{"initial_size":1,"final_size":1,"evaluations":1,"workers":[],"faults":[],"preemptions":[],"choices":[]}}`)
		shrinkNotRepro := []byte(`{"schema_version":1,"command":"shrink","outcome":"not_reproduced","duration_ms":1,"data":{"initial_size":1,"evaluations":1}}`)
		if _, err := parseShrinkResult(shrinkRepro, nil, 1); err == nil {
			t.Fatal("expected shrink reproduced with exit 1 to fail")
		}
		if _, err := parseShrinkResult(shrinkNotRepro, nil, 0); err == nil {
			t.Fatal("expected shrink not_reproduced with exit 0 to fail")
		}

		replayPass := []byte(`{"schema_version":1,"command":"replay","outcome":"passed","duration_ms":1,"data":{"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}}`)
		replayFail := []byte(`{"schema_version":1,"command":"replay","outcome":"failed","duration_ms":1,"data":{"reason":"boom","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}}`)
		if _, err := parseReplayResult(replayPass, nil, 1); err == nil {
			t.Fatal("expected replay passed with exit 1 to fail")
		}
		if _, err := parseReplayResult(replayFail, nil, 0); err == nil {
			t.Fatal("expected replay failed with exit 0 to fail")
		}
	})
}

type recordingTB struct {
	testing.TB
	helperCalled bool
	fatalfCalled bool
	message      string
}

func (r *recordingTB) Helper() { r.helperCalled = true }

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.fatalfCalled = true
	r.message = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func runReplayDirWithTB(tb *recordingTB, ctx context.Context, traceDir string, cmd []string, opts VerifyOptions) VerifyResult {
	var res VerifyResult
	done := make(chan struct{})
	go func() {
		defer close(done)
		res = ReplayDir(tb, ctx, traceDir, cmd, opts)
	}()
	<-done
	return res
}

func TestVerifyArgsAndValidation(t *testing.T) {
	const upstream = "postgres://postgres@127.0.0.1:5432/db"

	t.Run("full_options", func(t *testing.T) {
		args, err := buildVerifyArgs("./traces", []string{"./harness", "-flag"}, VerifyOptions{
			Upstream:    upstream,
			FaultPolicy: FaultPolicyPermissive,
			Divergence:  DivergenceFallback,
			FailFast:    true,
			SetupSQL:    "CREATE TABLE t(id int);",
			ResetSQL:    "TRUNCATE t;",
			ExtraArgs:   []string{"--compact"},
		})
		if err != nil {
			t.Fatalf("buildVerifyArgs: %v", err)
		}
		want := []string{
			"verify", "./traces",
			"--upstream", upstream,
			"--divergence", "fallback",
			"--fault-policy", "permissive",
			"--fail-fast",
			"--setup-sql", "CREATE TABLE t(id int);",
			"--reset-sql", "TRUNCATE t;",
			"--compact",
			"--", "./harness", "-flag",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("buildVerifyArgs = %v, want %v", args, want)
		}
	})

	t.Run("minimal_options_and_leading_dash_dir", func(t *testing.T) {
		args, err := buildVerifyArgs("-traces", []string{"app"}, VerifyOptions{Upstream: upstream})
		if err != nil {
			t.Fatalf("buildVerifyArgs: %v", err)
		}
		want := []string{"verify", "./-traces", "--upstream", upstream, "--", "app"}
		if !slices.Equal(args, want) {
			t.Fatalf("buildVerifyArgs = %v, want %v", args, want)
		}
	})

	t.Run("empty_upstream_omits_flag_for_database_url_fallback", func(t *testing.T) {
		args, err := buildVerifyArgs("./traces", []string{"app"}, VerifyOptions{})
		if err != nil {
			t.Fatalf("buildVerifyArgs with empty upstream: %v", err)
		}
		want := []string{"verify", "./traces", "--", "app"}
		if !slices.Equal(args, want) {
			t.Fatalf("buildVerifyArgs = %v, want %v", args, want)
		}
	})

	t.Run("validation_errors_and_url_redaction", func(t *testing.T) {
		if _, err := buildVerifyArgs("", []string{"./h"}, VerifyOptions{Upstream: upstream}); err == nil {
			t.Error("expected error for empty trace_dir")
		}
		if _, err := buildVerifyArgs("   ", []string{"./h"}, VerifyOptions{Upstream: upstream}); err == nil {
			t.Error("expected error for whitespace trace_dir")
		}
		if _, err := buildVerifyArgs("./traces", nil, VerifyOptions{Upstream: upstream}); err == nil {
			t.Error("expected error for empty command")
		}
		if _, err := buildVerifyArgs("./traces", []string{"./h"}, VerifyOptions{Upstream: "   "}); !errors.Is(err, ErrInvalidEndpoint) {
			t.Errorf("expected ErrInvalidEndpoint for whitespace upstream, got %v", err)
		}
		_, err := buildVerifyArgs("./traces", []string{"./h"}, VerifyOptions{Upstream: "postgres://alice:supersecret@127.0.0.1:99999/db"})
		if !errors.Is(err, ErrInvalidEndpoint) {
			t.Errorf("expected ErrInvalidEndpoint for invalid upstream, got %v", err)
		}
		if strings.Contains(err.Error(), "supersecret") {
			t.Errorf("expected redacted upstream URL in error, got %q", err.Error())
		}
		if _, err := buildVerifyArgs("./traces", []string{"./h"}, VerifyOptions{Upstream: upstream, FaultPolicy: FaultPolicy("bogus")}); err == nil {
			t.Error("expected error for invalid fault_policy")
		}
		if _, err := buildVerifyArgs("./traces", []string{"./h"}, VerifyOptions{Upstream: upstream, Divergence: DivergenceMode("bogus")}); err == nil {
			t.Error("expected error for invalid divergence")
		}
		if _, err := buildVerifyArgs("./traces", []string{"./h"}, VerifyOptions{Upstream: upstream, ExtraArgs: []string{"--"}}); err == nil {
			t.Error("expected error for '--' in extra_args")
		}
	})
}

func TestVerifyDecode(t *testing.T) {
	t.Run("passed", func(t *testing.T) {
		raw := []byte(`{
			"schema_version": 1,
			"command": "verify",
			"outcome": "passed",
			"duration_ms": 120,
			"data": {
				"traces_replayed": 2,
				"passed_count": 2,
				"failed_count": 0,
				"results": [
					{
						"name": "001.trace",
						"path": "./traces/001.trace",
						"status": "passed",
						"duration_ms": 50,
						"observed_site_count": 3,
						"faults_fired": [{"worker": 1, "site_index": 2, "kind": "serialization_failure"}],
						"deadlocks": [],
						"choices": [{"index": 0, "worker": 1, "domain_len": 2, "value": 1}],
						"coverage_features": 7
					},
					{
						"name": "002.trace",
						"path": "./traces/002.trace",
						"status": "passed",
						"duration_ms": 70,
						"observed_site_count": 1,
						"faults_fired": [],
						"deadlocks": [[1, 2]],
						"choices": [],
						"coverage_features": 2
					}
				]
			}
		}`)

		res, err := parseVerifyResult(raw, nil, 0)
		if err != nil {
			t.Fatalf("parseVerifyResult: %v", err)
		}
		if !res.OK || res.ExitCode != 0 || res.SchemaVersion != CLISchemaVersion || res.Command != "verify" || res.Outcome != "passed" {
			t.Fatalf("unexpected header: %+v", res)
		}
		if res.DurationMS != 120 || res.TracesReplayed != 2 || res.PassedCount != 2 || res.FailedCount != 0 {
			t.Fatalf("unexpected counts: %+v", res)
		}
		if len(res.Results) != 2 || !res.Results[0].Passed() || !res.Results[1].Passed() {
			t.Fatalf("unexpected results: %+v", res.Results)
		}
		if res.Results[0].Name != "001.trace" || res.Results[0].Path != "./traces/001.trace" || res.Results[0].DurationMS != 50 || res.Results[0].ObservedSiteCount != 3 || res.Results[0].CoverageFeatures != 7 {
			t.Fatalf("unexpected entry[0]: %+v", res.Results[0])
		}
		if len(res.Results[0].FaultsFired) != 1 || res.Results[0].FaultsFired[0].Kind != FaultKindSerializationFailure {
			t.Fatalf("unexpected faults_fired: %+v", res.Results[0].FaultsFired)
		}
		if len(res.Results[0].Choices) != 1 || res.Results[0].Choices[0].DomainLen != 2 || res.Results[0].Choices[0].Value != 1 {
			t.Fatalf("unexpected choices: %+v", res.Results[0].Choices)
		}
		if len(res.Results[1].Deadlocks) != 1 || !slices.Equal(res.Results[1].Deadlocks[0], []WorkerID{1, 2}) {
			t.Fatalf("unexpected deadlocks: %+v", res.Results[1].Deadlocks)
		}
		if len(res.Raw) == 0 {
			t.Fatal("expected Raw JSON to be preserved")
		}
	})

	t.Run("failed_invariant", func(t *testing.T) {
		raw := []byte(`{
			"schema_version": 1,
			"command": "verify",
			"outcome": "failed",
			"duration_ms": 95,
			"data": {
				"traces_replayed": 2,
				"passed_count": 1,
				"failed_count": 1,
				"results": [
					{
						"name": "001.trace",
						"path": "./traces/001.trace",
						"status": "passed",
						"duration_ms": 40,
						"observed_site_count": 1,
						"faults_fired": [],
						"deadlocks": [],
						"choices": [],
						"coverage_features": 2
					},
					{
						"name": "002.trace",
						"path": "./traces/002.trace",
						"status": "failed",
						"duration_ms": 55,
						"reason": "exit status 1: lost update",
						"observed_site_count": 4,
						"faults_fired": [],
						"deadlocks": [],
						"choices": [],
						"coverage_features": 5,
						"harness_stdout_tail": "stdout\n",
						"harness_stderr_tail": "lost update\n",
						"harness_exit_code": 1
					}
				]
			}
		}`)

		res, err := parseVerifyResult(raw, nil, 1)
		if err != nil {
			t.Fatalf("parseVerifyResult: %v", err)
		}
		if res.OK || res.ExitCode != 1 || res.Outcome != "failed" || res.PassedCount != 1 || res.FailedCount != 1 {
			t.Fatalf("unexpected result: %+v", res)
		}
		failed := res.Results[1]
		if failed.Passed() || failed.Status != VerifyTraceStatusFailed || failed.Reason != "exit status 1: lost update" {
			t.Fatalf("unexpected failed entry: %+v", failed)
		}
		if failed.HarnessStdoutTail != "stdout\n" || failed.HarnessStderrTail != "lost update\n" || failed.HarnessExitCode == nil || *failed.HarnessExitCode != 1 {
			t.Fatalf("unexpected harness diagnostics: %+v", failed)
		}
	})

	t.Run("failed_diverged_and_error_exit_3", func(t *testing.T) {
		raw := []byte(`{
			"schema_version": 1,
			"command": "verify",
			"outcome": "failed",
			"duration_ms": 30,
			"data": {
				"traces_replayed": 2,
				"passed_count": 0,
				"failed_count": 2,
				"results": [
					{
						"name": "001.trace",
						"path": "./traces/001.trace",
						"status": "diverged",
						"duration_ms": 15,
						"reason": "schedule diverged at step 3",
						"observed_site_count": 0,
						"faults_fired": [],
						"deadlocks": [],
						"choices": [],
						"coverage_features": 0
					},
					{
						"name": "002.trace",
						"path": "./traces/002.trace",
						"status": "error",
						"duration_ms": 15,
						"reason": "connection reset",
						"observed_site_count": 0,
						"faults_fired": [],
						"deadlocks": [],
						"choices": [],
						"coverage_features": 0
					}
				]
			}
		}`)

		res, err := parseVerifyResult(raw, nil, 3)
		if err != nil {
			t.Fatalf("parseVerifyResult: %v", err)
		}
		if res.OK || res.ExitCode != 3 || res.Results[0].Status != VerifyTraceStatusDiverged || res.Results[1].Status != VerifyTraceStatusError {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("error_and_invalid_envelopes", func(t *testing.T) {
		errEnv := []byte(`{"schema_version":1,"command":"verify","outcome":"error","error":{"code":"empty_trace_suite","message":"no .trace files found"}}`)
		if _, err := parseVerifyResult(errEnv, nil, 2); err == nil || !strings.Contains(err.Error(), "empty_trace_suite") || !strings.Contains(err.Error(), "no .trace files found") {
			t.Errorf("expected empty_trace_suite error, got %v", err)
		}

		badVersion := []byte(`{"schema_version":99,"command":"verify","outcome":"passed","duration_ms":1,"data":{}}`)
		_, err := parseVerifyResult(badVersion, nil, 0)
		var protoErr *ProtocolVersionError
		if !errors.As(err, &protoErr) {
			t.Errorf("expected *ProtocolVersionError, got %T: %v", err, err)
		}

		validPassed := []byte(`{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`)
		validFailed := []byte(`{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"failed","duration_ms":1,"reason":"boom","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`)
		validDiverged := []byte(`{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"diverged","duration_ms":1,"reason":"step mismatch","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`)

		if _, err := parseVerifyResult(validPassed, nil, 1); err == nil {
			t.Error("expected error for passed with non-zero exit code")
		}
		if _, err := parseVerifyResult(validFailed, nil, 0); err == nil {
			t.Error("expected error for failed with exit code 0")
		}
		if _, err := parseVerifyResult(validDiverged, nil, 1); err == nil {
			t.Error("expected error for diverged entry with exit code 1")
		}
		if _, err := parseVerifyResult(validFailed, nil, 3); err == nil {
			t.Error("expected error for failed-only envelope with exit code 3")
		}
		if _, err := parseVerifyResult(validFailed, nil, 2); err == nil {
			t.Error("expected error for failed envelope with unexpected exit code 2")
		}
		if _, err := parseVerifyResult(validFailed, nil, 42); err == nil {
			t.Error("expected error for failed envelope with unexpected exit code 42")
		}

		cases := []struct {
			name string
			raw  string
			exit int
		}{
			{"empty_stdout", "", 1},
			{"invalid_json", "{nope", 1},
			{"wrong_command", `{"schema_version":1,"command":"replay","outcome":"passed","duration_ms":1,"data":{"traces_replayed":0,"passed_count":0,"failed_count":0,"results":[]}}`, 0},
			{"unexpected_outcome", `{"schema_version":1,"command":"verify","outcome":"all_passed","duration_ms":1,"data":{"traces_replayed":0,"passed_count":0,"failed_count":0,"results":[]}}`, 0},
			{"invalid_status", `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"skipped","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 1},
			{"mismatched_traces_replayed", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":2,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"mismatched_sum", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"mismatched_actual_counts", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"failed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"passed_with_failed_count", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"failed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"failed_with_zero_failed_count", `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 1},
			{"missing_name", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"blank_name", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"   ","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"blank_path", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":" \t ","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"unknown_entry_key", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"extra":true}]}}`, 0},
			{"passed_with_reason", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"reason":"should not be set","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"passed_with_empty_reason", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"reason":"","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 0},
			{"passed_with_harness_stdout", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"harness_stdout_tail":""}]}}`, 0},
			{"passed_with_harness_stderr", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"harness_stderr_tail":"warn"}]}}`, 0},
			{"passed_with_harness_exit_code", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"a.trace","path":"a.trace","status":"passed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"harness_exit_code":0}]}}`, 0},
			{"failed_without_reason", `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"failed","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 1},
			{"diverged_without_reason", `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"diverged","duration_ms":1,"observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 3},
			{"error_with_blank_reason", `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"error","duration_ms":1,"reason":"   ","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`, 3},
			{"harness_exit_code_int32_overflow", `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"failed","duration_ms":1,"reason":"boom","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"harness_exit_code":2147483648}]}}`, 1},
			{"harness_exit_code_int32_underflow", `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":1,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"a.trace","path":"a.trace","status":"failed","duration_ms":1,"reason":"boom","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0,"harness_exit_code":-2147483649}]}}`, 1},
			{"empty_results_passed", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":0,"passed_count":0,"failed_count":0,"results":[]}}`, 0},
			{"missing_results", `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":1,"data":{"traces_replayed":0,"passed_count":0,"failed_count":0}}`, 0},
		}
		for _, tc := range cases {
			if _, err := parseVerifyResult([]byte(tc.raw), []byte("stderr detail"), tc.exit); err == nil {
				t.Errorf("%s: expected error, got nil", tc.name)
			}
		}

		if _, err := ParseVerifyTraceStatus("unknown"); err == nil {
			t.Error("expected error for invalid VerifyTraceStatus")
		}
	})
}

func TestVerifyRunnerAndReplayDir(t *testing.T) {
	const upstream = "postgres://postgres@127.0.0.1:5432/db"
	passedJSON := `{"schema_version":1,"command":"verify","outcome":"passed","duration_ms":10,"data":{"traces_replayed":1,"passed_count":1,"failed_count":0,"results":[{"name":"001.trace","path":"./traces/001.trace","status":"passed","duration_ms":10,"observed_site_count":2,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":3}]}}`
	failedJSON := `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":12,"data":{"traces_replayed":2,"passed_count":1,"failed_count":1,"results":[{"name":"001.trace","path":"./traces/001.trace","status":"passed","duration_ms":5,"observed_site_count":1,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":1},{"name":"002.trace","path":"./traces/002.trace","status":"failed","duration_ms":7,"reason":"invariant violated","observed_site_count":3,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":4}]}}`
	divergedJSON := `{"schema_version":1,"command":"verify","outcome":"failed","duration_ms":8,"data":{"traces_replayed":1,"passed_count":0,"failed_count":1,"results":[{"name":"001.trace","path":"./traces/001.trace","status":"diverged","duration_ms":8,"reason":"step mismatch","observed_site_count":0,"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":0}]}}`
	errorJSON := `{"schema_version":1,"command":"verify","outcome":"error","error":{"code":"empty_trace_suite","message":"directory has no traces"}}`

	t.Run("verify_passed_failed_diverged_error_and_cancel", func(t *testing.T) {
		ctx := context.Background()
		exe := testExecutable(t)

		res, err := Verify(ctx, "./traces", []string{"app"}, VerifyOptions{
			Upstream: upstream,
			Binary:   exe,
			Env: []string{
				helperModeEnv + "=cli_json",
				"PGSIM_GO_HELPER_STDOUT=" + passedJSON,
				"PGSIM_GO_HELPER_EXIT_CODE=0",
			},
		})
		if err != nil || !res.OK || res.PassedCount != 1 || res.FailedCount != 0 {
			t.Fatalf("Verify passed = (%+v, %v)", res, err)
		}

		res, err = Verify(ctx, "./traces", []string{"app"}, VerifyOptions{
			Upstream: upstream,
			Binary:   exe,
			Env: []string{
				helperModeEnv + "=cli_json",
				"PGSIM_GO_HELPER_STDOUT=" + failedJSON,
				"PGSIM_GO_HELPER_EXIT_CODE=1",
			},
		})
		if err != nil || res.OK || res.ExitCode != 1 || res.FailedCount != 1 {
			t.Fatalf("Verify failed = (%+v, %v)", res, err)
		}

		res, err = Verify(ctx, "./traces", []string{"app"}, VerifyOptions{
			Upstream: upstream,
			Binary:   exe,
			Env: []string{
				helperModeEnv + "=cli_json",
				"PGSIM_GO_HELPER_STDOUT=" + divergedJSON,
				"PGSIM_GO_HELPER_EXIT_CODE=3",
			},
		})
		if err != nil || res.OK || res.ExitCode != 3 || res.Results[0].Status != VerifyTraceStatusDiverged {
			t.Fatalf("Verify diverged = (%+v, %v)", res, err)
		}

		if _, err := Verify(ctx, "./traces", []string{"app"}, VerifyOptions{
			Upstream: upstream,
			Binary:   exe,
			Env: []string{
				helperModeEnv + "=cli_json",
				"PGSIM_GO_HELPER_STDOUT=" + errorJSON,
				"PGSIM_GO_HELPER_EXIT_CODE=2",
			},
		}); err == nil || !strings.Contains(err.Error(), "empty_trace_suite") {
			t.Fatalf("Verify error envelope = %v, want empty_trace_suite", err)
		}

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := Verify(canceled, "./traces", []string{"app"}, VerifyOptions{Upstream: upstream, Binary: exe}); !errors.Is(err, context.Canceled) {
			t.Fatalf("Verify canceled err = %v, want context.Canceled", err)
		}
	})

	t.Run("replay_dir_pass_fail_and_error", func(t *testing.T) {
		ctx := context.Background()
		exe := testExecutable(t)

		passTB := &recordingTB{}
		passRes := runReplayDirWithTB(passTB, ctx, "./traces", []string{"app"}, VerifyOptions{
			Upstream: upstream,
			Binary:   exe,
			Env: []string{
				helperModeEnv + "=cli_json",
				"PGSIM_GO_HELPER_STDOUT=" + passedJSON,
				"PGSIM_GO_HELPER_EXIT_CODE=0",
			},
		})
		if !passTB.helperCalled || passTB.fatalfCalled {
			t.Fatalf("ReplayDir passed: helper=%v fatalf=%v msg=%q", passTB.helperCalled, passTB.fatalfCalled, passTB.message)
		}
		if !passRes.OK || passRes.PassedCount != 1 || passRes.TracesReplayed != 1 {
			t.Fatalf("ReplayDir passed returned unexpected result: %+v", passRes)
		}

		failTB := &recordingTB{}
		runReplayDirWithTB(failTB, ctx, "./traces", []string{"app"}, VerifyOptions{
			Upstream: upstream,
			Binary:   exe,
			Env: []string{
				helperModeEnv + "=cli_json",
				"PGSIM_GO_HELPER_STDOUT=" + failedJSON,
				"PGSIM_GO_HELPER_EXIT_CODE=1",
			},
		})
		if !failTB.helperCalled || !failTB.fatalfCalled {
			t.Fatalf("ReplayDir failed: helper=%v fatalf=%v", failTB.helperCalled, failTB.fatalfCalled)
		}
		if !strings.Contains(failTB.message, "002.trace") || !strings.Contains(failTB.message, "invariant violated") || !strings.Contains(failTB.message, "1/2 passed") {
			t.Fatalf("ReplayDir failed unexpected message: %q", failTB.message)
		}

		errTB := &recordingTB{}
		runReplayDirWithTB(errTB, ctx, "./traces", []string{"app"}, VerifyOptions{
			Upstream: upstream,
			Binary:   exe,
			Env: []string{
				helperModeEnv + "=cli_json",
				"PGSIM_GO_HELPER_STDOUT=" + errorJSON,
				"PGSIM_GO_HELPER_EXIT_CODE=2",
			},
		})
		if !errTB.helperCalled || !errTB.fatalfCalled || !strings.Contains(errTB.message, "empty_trace_suite") {
			t.Fatalf("ReplayDir error: helper=%v fatalf=%v msg=%q", errTB.helperCalled, errTB.fatalfCalled, errTB.message)
		}
	})

	t.Run("format_verify_failure_includes_harness_diagnostics", func(t *testing.T) {
		exitCode := 42
		msg := formatVerifyFailure("./traces", VerifyResult{
			ExitCode:       1,
			TracesReplayed: 2,
			PassedCount:    1,
			FailedCount:    1,
			Results: []VerifyEntryResult{
				{Name: "001.trace", Status: VerifyTraceStatusPassed},
				{
					Name:              "002.trace",
					Status:            VerifyTraceStatusFailed,
					Reason:            "invariant violated",
					HarnessExitCode:   &exitCode,
					HarnessStderrTail: "boom stderr\n",
					HarnessStdoutTail: "boom stdout\n",
				},
			},
		})
		for _, want := range []string{"002.trace (failed): invariant violated", "exit_code=42", `stderr="boom stderr"`, `stdout="boom stdout"`, "1/2 passed", "exit 1"} {
			if !strings.Contains(msg, want) {
				t.Errorf("formatVerifyFailure(%q) missing %q", msg, want)
			}
		}
		if strings.Contains(msg, "001.trace") {
			t.Errorf("formatVerifyFailure should omit passing trace, got %q", msg)
		}
	})
}

func TestAttributionModeArgsAndValidation(t *testing.T) {
	const upstream = "postgres://postgres@127.0.0.1:5432/db"
	const tracePath = "/tmp/fail.trace"
	cmd := []string{"app"}

	recordArgs := func(t *testing.T, launch func(argsFile string) error) []string {
		t.Helper()
		argsFile := filepath.Join(t.TempDir(), "args.json")
		if err := launch(argsFile); err == nil {
			t.Fatal("expected recorder failure")
		}
		raw, err := os.ReadFile(argsFile)
		if err != nil {
			t.Fatalf("read argsFile: %v", err)
		}
		var got []string
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal args: %v", err)
		}
		return got
	}

	t.Run("sidecar_args_and_validation", func(t *testing.T) {
		ctx := context.Background()
		exe := testExecutable(t)

		proxyArgs := recordArgs(t, func(argsFile string) error {
			_, err := StartSidecar(
				ctx,
				upstream,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithAttribution(AttributionModeDynamicSession),
			)
			return err
		})
		if idx := slices.Index(proxyArgs, "--attribution"); idx == -1 || idx+1 >= len(proxyArgs) || proxyArgs[idx+1] != "dynamic_session" {
			t.Errorf("StartSidecar args missing --attribution dynamic_session: %v", proxyArgs)
		}

		replayArgs := recordArgs(t, func(argsFile string) error {
			_, err := ReplaySidecar(
				ctx,
				upstream,
				tracePath,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithAttribution(AttributionModeAutoAssign),
			)
			return err
		})
		if idx := slices.Index(replayArgs, "--attribution"); idx == -1 || idx+1 >= len(replayArgs) || replayArgs[idx+1] != "auto_assign" {
			t.Errorf("ReplaySidecar args missing --attribution auto_assign: %v", replayArgs)
		}

		defaultArgs := buildSidecarArgs(defaultCommonSidecarConfig(mustParseEndpoint(t, upstream)), &proxyModeConfig{}, parsedTLSOptions{})
		if slices.Contains(defaultArgs, "--attribution") {
			t.Errorf("default sidecar args should omit --attribution: %v", defaultArgs)
		}

		for _, bad := range []AttributionMode{"", "bogus"} {
			if _, err := StartSidecar(ctx, upstream, WithAttribution(bad)); err == nil {
				t.Errorf("StartSidecar accepted invalid attribution mode %q", bad)
			}
			if _, err := ReplaySidecar(ctx, upstream, tracePath, WithAttribution(bad)); err == nil {
				t.Errorf("ReplaySidecar accepted invalid attribution mode %q", bad)
			}
		}
	})

	t.Run("runner_args_and_validation", func(t *testing.T) {
		builders := []struct {
			name  string
			build func(mode AttributionMode) ([]string, error)
		}{
			{
				name: "explore",
				build: func(mode AttributionMode) ([]string, error) {
					return buildExploreArgs(cmd, ExploreOptions{Upstream: upstream, Attribution: mode})
				},
			},
			{
				name: "sweep",
				build: func(mode AttributionMode) ([]string, error) {
					return buildSweepArgs(cmd, SweepOptions{Upstream: upstream, Attribution: mode})
				},
			},
			{
				name: "fuzz",
				build: func(mode AttributionMode) ([]string, error) {
					return buildFuzzArgs(cmd, FuzzOptions{Upstream: upstream, Attribution: mode})
				},
			},
			{
				name: "shrink",
				build: func(mode AttributionMode) ([]string, error) {
					return buildShrinkArgs(tracePath, cmd, ShrinkOptions{Upstream: upstream, Attribution: mode})
				},
			},
			{
				name: "replay",
				build: func(mode AttributionMode) ([]string, error) {
					return buildReplayArgs(tracePath, cmd, ReplayOptions{Upstream: upstream, Attribution: mode})
				},
			},
			{
				name: "verify",
				build: func(mode AttributionMode) ([]string, error) {
					return buildVerifyArgs("./traces", cmd, VerifyOptions{Upstream: upstream, Attribution: mode})
				},
			},
		}

		for _, b := range builders {
			t.Run(b.name, func(t *testing.T) {
				unsetArgs, err := b.build("")
				if err != nil {
					t.Fatalf("unexpected error for unset attribution: %v", err)
				}
				if slices.Contains(unsetArgs, "--attribution") {
					t.Errorf("expected --attribution to be omitted when unset, got %v", unsetArgs)
				}

				for _, mode := range []AttributionMode{
					AttributionModeExplicit,
					AttributionModeDynamicSession,
					AttributionModeAutoAssign,
				} {
					args, err := b.build(mode)
					if err != nil {
						t.Fatalf("unexpected error for mode %q: %v", mode, err)
					}
					idx := slices.Index(args, "--attribution")
					if idx == -1 || idx+1 >= len(args) || args[idx+1] != mode.String() {
						t.Errorf("args missing --attribution %s: %v", mode, args)
					}
					sepIdx := slices.Index(args, "--")
					if sepIdx != -1 && idx >= sepIdx {
						t.Errorf("--attribution must precede \"--\" separator: %v", args)
					}
				}

				if _, err := b.build(AttributionMode("bogus")); err == nil {
					t.Errorf("expected error for invalid attribution mode")
				}
			})
		}
	})
}

func TestVirtualClockConstantsAndWorkerSQL(t *testing.T) {
	if MinSimTimestampMicros != 0 {
		t.Fatalf("MinSimTimestampMicros = %d, want 0", MinSimTimestampMicros)
	}
	if MaxSimTimestampMicros != 253_402_300_799_999_999 {
		t.Fatalf("MaxSimTimestampMicros = %d, want 253402300799999999", MaxSimTimestampMicros)
	}
	const wantSQL = `SET search_path = pgsim_clock, "$user", public, pg_catalog;`
	if VirtualClockSearchPathSQL != wantSQL {
		t.Fatalf("VirtualClockSearchPathSQL = %q, want %q", VirtualClockSearchPathSQL, wantSQL)
	}
	w := NewWorker(WorkerID(7), nil, HostPort{})
	if got := w.VirtualClockSearchPathSQL(); got != wantSQL {
		t.Fatalf("worker.VirtualClockSearchPathSQL() = %q, want %q", got, wantSQL)
	}
}

func TestVirtualClockRPCFramingAndDecoding(t *testing.T) {
	t.Run("rpc_and_worker_roundtrip", func(t *testing.T) {
		var clockUs atomic.Int64
		clockUs.Store(1_700_000_000_000_000)

		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			switch req.Op {
			case "clock_now":
				return map[string]any{"status": "clock", "now_us": clockUs.Load()}
			case "advance_clock":
				next := clockUs.Add(int64(*req.DeltaUs))
				return map[string]any{"status": "clock", "now_us": next}
			default:
				return map[string]any{"status": "ok"}
			}
		})
		defer srv.close()

		ctx := context.Background()
		rpc, err := DialControlRPC(ctx, srv.addr())
		if err != nil {
			t.Fatalf("DialControlRPC: %v", err)
		}
		defer rpc.Close()

		now, err := rpc.ClockNow(ctx)
		if err != nil || now != 1_700_000_000_000_000 {
			t.Fatalf("rpc.ClockNow() = (%d, %v), want (1700000000000000, nil)", now, err)
		}

		// Delta 0 and omitted worker.
		now, err = rpc.AdvanceClock(ctx, 0)
		if err != nil || now != 1_700_000_000_000_000 {
			t.Fatalf("rpc.AdvanceClock(0) = (%d, %v)", now, err)
		}

		// Positive delta via RPC client (worker omitted).
		now, err = rpc.AdvanceClock(ctx, 250)
		if err != nil || now != 1_700_000_000_000_250 {
			t.Fatalf("rpc.AdvanceClock(250) = (%d, %v)", now, err)
		}

		// Via Worker (worker=0 must still be serialized on the wire).
		w0 := NewWorker(WorkerID(0), rpc, HostPort{})
		now, err = w0.ClockNow(ctx)
		if err != nil || now != 1_700_000_000_000_250 {
			t.Fatalf("w0.ClockNow() = (%d, %v)", now, err)
		}
		now, err = w0.AdvanceClock(ctx, 750)
		if err != nil || now != 1_700_000_000_001_000 {
			t.Fatalf("w0.AdvanceClock(750) = (%d, %v)", now, err)
		}

		// Via Worker (worker=5).
		w5 := NewWorker(WorkerID(5), rpc, HostPort{})
		now, err = w5.AdvanceClock(ctx, 500)
		if err != nil || now != 1_700_000_000_001_500 {
			t.Fatalf("w5.AdvanceClock(500) = (%d, %v)", now, err)
		}

		rawReqs := srv.rawRequests()
		wantReqs := []string{
			`{"op":"clock_now"}`,
			`{"op":"advance_clock","delta_us":0}`,
			`{"op":"advance_clock","delta_us":250}`,
			`{"op":"clock_now"}`,
			`{"op":"advance_clock","worker":0,"delta_us":750}`,
			`{"op":"advance_clock","worker":5,"delta_us":500}`,
		}
		if len(rawReqs) != len(wantReqs) {
			t.Fatalf("got %d requests, want %d", len(rawReqs), len(wantReqs))
		}
		for i, want := range wantReqs {
			var gotObj, wantObj map[string]any
			if err := json.Unmarshal(rawReqs[i], &gotObj); err != nil {
				t.Fatalf("unmarshal got[%d]: %v", i, err)
			}
			if err := json.Unmarshal([]byte(want), &wantObj); err != nil {
				t.Fatalf("unmarshal want[%d]: %v", i, err)
			}
			if !reflect.DeepEqual(gotObj, wantObj) {
				t.Errorf("request[%d] = %s, want %s", i, rawReqs[i], want)
			}
		}
	})

	t.Run("boundary_and_max_uint64_delta", func(t *testing.T) {
		var seenDelta atomic.Uint64
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			switch req.Op {
			case "clock_now":
				return map[string]any{"status": "clock", "now_us": MinSimTimestampMicros}
			case "advance_clock":
				seenDelta.Store(*req.DeltaUs)
				return map[string]any{"status": "clock", "now_us": MaxSimTimestampMicros}
			default:
				return map[string]any{"status": "ok"}
			}
		})
		defer srv.close()

		ctx := context.Background()
		rpc, err := DialControlRPC(ctx, srv.addr())
		if err != nil {
			t.Fatalf("DialControlRPC: %v", err)
		}
		defer rpc.Close()

		gotMin, err := rpc.ClockNow(ctx)
		if err != nil || gotMin != MinSimTimestampMicros {
			t.Fatalf("ClockNow() min = (%d, %v)", gotMin, err)
		}
		gotMax, err := rpc.AdvanceClock(ctx, math.MaxUint64)
		if err != nil || gotMax != MaxSimTimestampMicros {
			t.Fatalf("AdvanceClock(MaxUint64) = (%d, %v)", gotMax, err)
		}
		if seenDelta.Load() != math.MaxUint64 {
			t.Fatalf("server saw delta_us=%d, want %d", seenDelta.Load(), uint64(math.MaxUint64))
		}
	})

	t.Run("parse_clock_response_strict_validation", func(t *testing.T) {
		badCases := []struct {
			name string
			raw  string
		}{
			{"missing_now_us", `{"status":"clock"}`},
			{"null_now_us", `{"status":"clock","now_us":null}`},
			{"string_now_us", `{"status":"clock","now_us":"123"}`},
			{"float_now_us", `{"status":"clock","now_us":123.0}`},
			{"fractional_now_us", `{"status":"clock","now_us":123.5}`},
			{"bool_now_us", `{"status":"clock","now_us":true}`},
			{"negative_now_us", `{"status":"clock","now_us":-1}`},
			{"above_max_now_us", fmt.Sprintf(`{"status":"clock","now_us":%d}`, MaxSimTimestampMicros+1)},
			{"overflow_int64", `{"status":"clock","now_us":9223372036854775808}`},
			{"extra_field", `{"status":"clock","now_us":0,"extra":1}`},
		}
		for _, tc := range badCases {
			_, poison, err := parseRPCResponse("clock_now", []byte(tc.raw))
			if err == nil {
				t.Errorf("%s: expected error for %s", tc.name, tc.raw)
			}
			if !poison {
				t.Errorf("%s: expected poison=true for %s", tc.name, tc.raw)
			}
		}

		for _, valid := range []int64{MinSimTimestampMicros, 1_700_000_000_000_000, MaxSimTimestampMicros} {
			raw := fmt.Sprintf(`{"status":"clock","now_us":%d}`, valid)
			resp, poison, err := parseRPCResponse("clock_now", []byte(raw))
			if err != nil || poison {
				t.Errorf("valid now_us=%d: got (poison=%v, err=%v)", valid, poison, err)
				continue
			}
			clk, ok := resp.(clockRPCResponse)
			if !ok || clk.nowUs != valid {
				t.Errorf("valid now_us=%d: got %#v", valid, resp)
			}
		}
	})

	t.Run("unexpected_status_and_server_error", func(t *testing.T) {
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			switch req.Op {
			case "clock_now":
				return map[string]any{"status": "error", "message": "virtual clock disabled"}
			case "advance_clock":
				return map[string]any{"status": "ok"}
			default:
				return map[string]any{"status": "ok"}
			}
		})
		defer srv.close()

		ctx := context.Background()
		rpc, err := DialControlRPC(ctx, srv.addr())
		if err != nil {
			t.Fatalf("DialControlRPC: %v", err)
		}
		defer rpc.Close()

		_, err = rpc.ClockNow(ctx)
		var rpcErr *ControlRPCError
		if !errors.As(err, &rpcErr) || rpcErr.Op != "clock_now" || rpcErr.Status != "error" || !strings.Contains(rpcErr.Message, "virtual clock disabled") {
			t.Fatalf("ClockNow server error = %v", err)
		}

		// Connection must remain healthy after a server-level error response.
		_, err = rpc.AdvanceClock(ctx, 10)
		if !errors.As(err, &rpcErr) || rpcErr.Op != "advance_clock" || rpcErr.Status != "ok" {
			t.Fatalf("AdvanceClock unexpected status err = %v", err)
		}
	})
}

func TestVirtualClockSidecarAndRunnerArgs(t *testing.T) {
	const upstream = "postgres://postgres@127.0.0.1:5432/db"
	const tracePath = "/tmp/fail.trace"
	cmd := []string{"app"}

	recordArgs := func(t *testing.T, launch func(argsFile string) error) []string {
		t.Helper()
		argsFile := filepath.Join(t.TempDir(), "args.json")
		if err := launch(argsFile); err == nil {
			t.Fatal("expected recorder failure")
		}
		raw, err := os.ReadFile(argsFile)
		if err != nil {
			t.Fatalf("read argsFile: %v", err)
		}
		var got []string
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal args: %v", err)
		}
		return got
	}

	assertFlag := func(t *testing.T, args []string, flag, want string) {
		t.Helper()
		idx := slices.Index(args, flag)
		if idx == -1 || idx+1 >= len(args) || args[idx+1] != want {
			t.Errorf("args missing %s %s: %v", flag, want, args)
			return
		}
		if sep := slices.Index(args, "--"); sep != -1 && idx >= sep {
			t.Errorf("%s must precede \"--\" separator: %v", flag, args)
		}
	}

	t.Run("sidecar_args_and_validation", func(t *testing.T) {
		ctx := context.Background()
		exe := testExecutable(t)

		proxyArgs := recordArgs(t, func(argsFile string) error {
			_, err := StartSidecar(
				ctx,
				upstream,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithClockInitialUs(0),
				WithClockStepUs(0),
			)
			return err
		})
		assertFlag(t, proxyArgs, "--clock-initial-us", "0")
		assertFlag(t, proxyArgs, "--clock-step-us", "0")

		replayArgs := recordArgs(t, func(argsFile string) error {
			_, err := ReplaySidecar(
				ctx,
				upstream,
				tracePath,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithClockInitialUs(MaxSimTimestampMicros),
				WithClockStepUs(math.MaxUint64),
			)
			return err
		})
		assertFlag(t, replayArgs, "--clock-initial-us", "253402300799999999")
		assertFlag(t, replayArgs, "--clock-step-us", "18446744073709551615")

		defaultArgs := buildSidecarArgs(defaultCommonSidecarConfig(mustParseEndpoint(t, upstream)), &proxyModeConfig{}, parsedTLSOptions{})
		if slices.Contains(defaultArgs, "--clock-initial-us") || slices.Contains(defaultArgs, "--clock-step-us") {
			t.Errorf("default sidecar args should omit clock flags: %v", defaultArgs)
		}

		for _, bad := range []int64{-1, MaxSimTimestampMicros + 1} {
			if _, err := StartSidecar(ctx, upstream, WithClockInitialUs(bad)); err == nil {
				t.Errorf("StartSidecar accepted invalid WithClockInitialUs(%d)", bad)
			}
			if _, err := ReplaySidecar(ctx, upstream, tracePath, WithClockInitialUs(bad)); err == nil {
				t.Errorf("ReplaySidecar accepted invalid WithClockInitialUs(%d)", bad)
			}
		}
	})

	t.Run("runner_args_and_validation", func(t *testing.T) {
		builders := []struct {
			name  string
			build func(initialUs *int64, stepUs *uint64) ([]string, error)
		}{
			{
				name: "explore",
				build: func(initialUs *int64, stepUs *uint64) ([]string, error) {
					return buildExploreArgs(cmd, ExploreOptions{Upstream: upstream, ClockInitialUs: initialUs, ClockStepUs: stepUs})
				},
			},
			{
				name: "sweep",
				build: func(initialUs *int64, stepUs *uint64) ([]string, error) {
					return buildSweepArgs(cmd, SweepOptions{Upstream: upstream, ClockInitialUs: initialUs, ClockStepUs: stepUs})
				},
			},
			{
				name: "fuzz",
				build: func(initialUs *int64, stepUs *uint64) ([]string, error) {
					return buildFuzzArgs(cmd, FuzzOptions{Upstream: upstream, ClockInitialUs: initialUs, ClockStepUs: stepUs})
				},
			},
			{
				name: "shrink",
				build: func(initialUs *int64, stepUs *uint64) ([]string, error) {
					return buildShrinkArgs(tracePath, cmd, ShrinkOptions{Upstream: upstream, ClockInitialUs: initialUs, ClockStepUs: stepUs})
				},
			},
			{
				name: "replay",
				build: func(initialUs *int64, stepUs *uint64) ([]string, error) {
					return buildReplayArgs(tracePath, cmd, ReplayOptions{Upstream: upstream, ClockInitialUs: initialUs, ClockStepUs: stepUs})
				},
			},
			{
				name: "verify",
				build: func(initialUs *int64, stepUs *uint64) ([]string, error) {
					return buildVerifyArgs("./traces", cmd, VerifyOptions{Upstream: upstream, ClockInitialUs: initialUs, ClockStepUs: stepUs})
				},
			},
		}

		for _, b := range builders {
			t.Run(b.name, func(t *testing.T) {
				unsetArgs, err := b.build(nil, nil)
				if err != nil {
					t.Fatalf("unexpected error for unset clock options: %v", err)
				}
				if slices.Contains(unsetArgs, "--clock-initial-us") || slices.Contains(unsetArgs, "--clock-step-us") {
					t.Errorf("expected clock flags omitted when nil, got %v", unsetArgs)
				}

				zeroArgs, err := b.build(Ptr(int64(0)), Ptr(uint64(0)))
				if err != nil {
					t.Fatalf("unexpected error for zero clock options: %v", err)
				}
				assertFlag(t, zeroArgs, "--clock-initial-us", "0")
				assertFlag(t, zeroArgs, "--clock-step-us", "0")

				maxArgs, err := b.build(Ptr(MaxSimTimestampMicros), Ptr(uint64(math.MaxUint64)))
				if err != nil {
					t.Fatalf("unexpected error for max clock options: %v", err)
				}
				assertFlag(t, maxArgs, "--clock-initial-us", "253402300799999999")
				assertFlag(t, maxArgs, "--clock-step-us", "18446744073709551615")

				for _, bad := range []int64{-1, MaxSimTimestampMicros + 1} {
					if _, err := b.build(Ptr(bad), nil); err == nil {
						t.Errorf("expected error for invalid ClockInitialUs(%d)", bad)
					}
				}
			})
		}
	})
}

func TestUpstreamTlsModeAndTLSOptionsValidation(t *testing.T) {
	wantModes := []struct {
		mode UpstreamTlsMode
		raw  string
	}{
		{UpstreamTLSDisabled, "disabled"},
		{UpstreamTLSRequire, "require"},
		{UpstreamTLSVerifyCA, "verify_ca"},
		{UpstreamTLSVerifyFull, "verify_full"},
	}
	for _, tc := range wantModes {
		if tc.mode.String() != tc.raw {
			t.Errorf("mode %q String() = %q, want %q", tc.mode, tc.mode.String(), tc.raw)
		}
		parsed, err := ParseUpstreamTlsMode(tc.raw)
		if err != nil || parsed != tc.mode || !parsed.Valid() {
			t.Errorf("ParseUpstreamTlsMode(%q) = (%q, %v), want (%q, nil)", tc.raw, parsed, err, tc.mode)
		}
	}
	for _, bad := range []string{"", "verify-ca", "verify-full", "prefer", "bogus"} {
		if _, err := ParseUpstreamTlsMode(bad); err == nil {
			t.Errorf("expected error for invalid UpstreamTlsMode %q", bad)
		}
		if UpstreamTlsMode(bad).Valid() {
			t.Errorf("expected UpstreamTlsMode(%q).Valid() == false", bad)
		}
	}

	validCases := []struct {
		name string
		opts TLSOptions
	}{
		{"zero", TLSOptions{}},
		{"disabled", TLSOptions{UpstreamTLS: UpstreamTLSDisabled}},
		{"require", TLSOptions{UpstreamTLS: UpstreamTLSRequire}},
		{"verify_ca_system", TLSOptions{UpstreamTLS: UpstreamTLSVerifyCA}},
		{"verify_full_system", TLSOptions{UpstreamTLS: UpstreamTLSVerifyFull}},
		{"verify_ca_file", TLSOptions{UpstreamTLS: UpstreamTLSVerifyCA, UpstreamCACert: "/etc/ssl/ca.pem"}},
		{"verify_full_file", TLSOptions{UpstreamTLS: UpstreamTLSVerifyFull, UpstreamCACert: "/etc/ssl/ca.pem"}},
		{"client_only", TLSOptions{ClientTLSCert: "/cert.pem", ClientTLSKey: "/key.pem"}},
		{"full_mutual", TLSOptions{
			UpstreamTLS:    UpstreamTLSVerifyFull,
			UpstreamCACert: "/ca.pem",
			ClientTLSCert:  "/cert.pem",
			ClientTLSKey:   "/key.pem",
		}},
	}
	for _, tc := range validCases {
		if err := tc.opts.Validate(); err != nil {
			t.Errorf("%s: unexpected Validate error: %v", tc.name, err)
		}
	}

	invalidCases := []struct {
		name string
		opts TLSOptions
	}{
		{"invalid_mode", TLSOptions{UpstreamTLS: UpstreamTlsMode("bogus")}},
		{"ca_with_unset_mode", TLSOptions{UpstreamCACert: "/ca.pem"}},
		{"ca_with_disabled", TLSOptions{UpstreamTLS: UpstreamTLSDisabled, UpstreamCACert: "/ca.pem"}},
		{"ca_with_require", TLSOptions{UpstreamTLS: UpstreamTLSRequire, UpstreamCACert: "/ca.pem"}},
		{"ca_whitespace", TLSOptions{UpstreamTLS: UpstreamTLSVerifyFull, UpstreamCACert: "   "}},
		{"ca_leading_dash", TLSOptions{UpstreamTLS: UpstreamTLSVerifyFull, UpstreamCACert: "-ca.pem"}},
		{"client_cert_only", TLSOptions{ClientTLSCert: "/cert.pem"}},
		{"client_key_only", TLSOptions{ClientTLSKey: "/key.pem"}},
		{"client_cert_whitespace", TLSOptions{ClientTLSCert: " \t ", ClientTLSKey: "/key.pem"}},
		{"client_key_whitespace", TLSOptions{ClientTLSCert: "/cert.pem", ClientTLSKey: " \n "}},
		{"client_cert_leading_dash", TLSOptions{ClientTLSCert: "--cert", ClientTLSKey: "/key.pem"}},
		{"client_key_leading_dash", TLSOptions{ClientTLSCert: "/cert.pem", ClientTLSKey: "-key.pem"}},
	}
	for _, tc := range invalidCases {
		if err := tc.opts.Validate(); err == nil {
			t.Errorf("%s: expected Validate error for %+v", tc.name, tc.opts)
		}
	}
}

func TestTLSSidecarAndRunnerArgs(t *testing.T) {
	const upstream = "postgres://postgres@127.0.0.1:5432/db"
	const tracePath = "/tmp/fail.trace"
	cmd := []string{"app"}

	recordArgs := func(t *testing.T, launch func(argsFile string) error) []string {
		t.Helper()
		argsFile := filepath.Join(t.TempDir(), "args.json")
		if err := launch(argsFile); err == nil {
			t.Fatal("expected recorder failure")
		}
		raw, err := os.ReadFile(argsFile)
		if err != nil {
			t.Fatalf("read argsFile: %v", err)
		}
		var got []string
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal args: %v", err)
		}
		return got
	}

	assertFlag := func(t *testing.T, args []string, flag, want string) {
		t.Helper()
		idx := slices.Index(args, flag)
		if idx == -1 || idx+1 >= len(args) || args[idx+1] != want {
			t.Errorf("args missing %s %s: %v", flag, want, args)
			return
		}
		if sep := slices.Index(args, "--"); sep != -1 && idx >= sep {
			t.Errorf("%s must precede \"--\" separator: %v", flag, args)
		}
	}

	assertNoTLSFlags := func(t *testing.T, args []string) {
		t.Helper()
		for _, flag := range []string{"--upstream-tls", "--upstream-ca-cert", "--client-tls-cert", "--client-tls-key"} {
			if slices.Contains(args, flag) {
				t.Errorf("expected %s to be omitted, got %v", flag, args)
			}
		}
	}

	t.Run("sidecar_args_and_validation", func(t *testing.T) {
		ctx := context.Background()
		exe := testExecutable(t)

		// Option order independence: WithUpstreamCACert before WithUpstreamTLS.
		proxyArgs := recordArgs(t, func(argsFile string) error {
			_, err := StartSidecar(
				ctx,
				upstream,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithUpstreamCACert("/ca.pem"),
				WithUpstreamTLS(UpstreamTLSVerifyFull),
				WithClientTLS("/cert.pem", "/key.pem"),
			)
			return err
		})
		assertFlag(t, proxyArgs, "--upstream-tls", "verify_full")
		assertFlag(t, proxyArgs, "--upstream-ca-cert", "/ca.pem")
		assertFlag(t, proxyArgs, "--client-tls-cert", "/cert.pem")
		assertFlag(t, proxyArgs, "--client-tls-key", "/key.pem")

		replayArgs := recordArgs(t, func(argsFile string) error {
			_, err := ReplaySidecar(
				ctx,
				upstream,
				tracePath,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithUpstreamTLS(UpstreamTLSVerifyCA),
				WithUpstreamCACert("/replay-ca.pem"),
				WithClientTLS("/replay-cert.pem", "/replay-key.pem"),
			)
			return err
		})
		assertFlag(t, replayArgs, "--upstream-tls", "verify_ca")
		assertFlag(t, replayArgs, "--upstream-ca-cert", "/replay-ca.pem")
		assertFlag(t, replayArgs, "--client-tls-cert", "/replay-cert.pem")
		assertFlag(t, replayArgs, "--client-tls-key", "/replay-key.pem")

		defaultArgs := buildSidecarArgs(defaultCommonSidecarConfig(mustParseEndpoint(t, upstream)), &proxyModeConfig{}, parsedTLSOptions{})
		assertNoTLSFlags(t, defaultArgs)

		badSidecarCases := []struct {
			name string
			opts []CommonOption
		}{
			{"empty_mode", []CommonOption{WithUpstreamTLS("")}},
			{"invalid_mode", []CommonOption{WithUpstreamTLS(UpstreamTlsMode("verify-full"))}},
			{"ca_without_mode", []CommonOption{WithUpstreamCACert("/ca.pem")}},
			{"ca_with_disabled", []CommonOption{WithUpstreamTLS(UpstreamTLSDisabled), WithUpstreamCACert("/ca.pem")}},
			{"ca_with_require", []CommonOption{WithUpstreamTLS(UpstreamTLSRequire), WithUpstreamCACert("/ca.pem")}},
			{"ca_empty", []CommonOption{WithUpstreamTLS(UpstreamTLSVerifyFull), WithUpstreamCACert("")}},
			{"ca_whitespace", []CommonOption{WithUpstreamTLS(UpstreamTLSVerifyFull), WithUpstreamCACert("   ")}},
			{"ca_leading_dash", []CommonOption{WithUpstreamTLS(UpstreamTLSVerifyFull), WithUpstreamCACert("-ca.pem")}},
			{"client_empty_cert", []CommonOption{WithClientTLS("", "/key.pem")}},
			{"client_empty_key", []CommonOption{WithClientTLS("/cert.pem", "")}},
			{"client_whitespace_cert", []CommonOption{WithClientTLS("   ", "/key.pem")}},
			{"client_whitespace_key", []CommonOption{WithClientTLS("/cert.pem", "   ")}},
			{"client_leading_dash_cert", []CommonOption{WithClientTLS("-cert.pem", "/key.pem")}},
			{"client_leading_dash_key", []CommonOption{WithClientTLS("/cert.pem", "-key.pem")}},
		}
		for _, tc := range badSidecarCases {
			proxyOpts := make([]ProxyOption, len(tc.opts))
			replayOpts := make([]ReplayOption, len(tc.opts))
			for i, opt := range tc.opts {
				proxyOpts[i] = opt
				replayOpts[i] = opt
			}

			var se *SidecarError
			if _, err := StartSidecar(ctx, upstream, proxyOpts...); !errors.As(err, &se) || se.Op != "config" {
				t.Errorf("StartSidecar %s: err = %v, want config SidecarError", tc.name, err)
			}
			se = nil
			if _, err := ReplaySidecar(ctx, upstream, tracePath, replayOpts...); !errors.As(err, &se) || se.Op != "config" {
				t.Errorf("ReplaySidecar %s: err = %v, want config SidecarError", tc.name, err)
			}
		}
	})

	t.Run("runner_args_and_validation", func(t *testing.T) {
		builders := []struct {
			name  string
			build func(opts TLSOptions) ([]string, error)
		}{
			{
				name: "explore",
				build: func(opts TLSOptions) ([]string, error) {
					return buildExploreArgs(cmd, ExploreOptions{Upstream: upstream, TLS: opts})
				},
			},
			{
				name: "sweep",
				build: func(opts TLSOptions) ([]string, error) {
					return buildSweepArgs(cmd, SweepOptions{Upstream: upstream, TLS: opts})
				},
			},
			{
				name: "fuzz",
				build: func(opts TLSOptions) ([]string, error) {
					return buildFuzzArgs(cmd, FuzzOptions{Upstream: upstream, TLS: opts})
				},
			},
			{
				name: "shrink",
				build: func(opts TLSOptions) ([]string, error) {
					return buildShrinkArgs(tracePath, cmd, ShrinkOptions{Upstream: upstream, TLS: opts})
				},
			},
			{
				name: "replay",
				build: func(opts TLSOptions) ([]string, error) {
					return buildReplayArgs(tracePath, cmd, ReplayOptions{Upstream: upstream, TLS: opts})
				},
			},
			{
				name: "verify",
				build: func(opts TLSOptions) ([]string, error) {
					return buildVerifyArgs("./traces", cmd, VerifyOptions{Upstream: upstream, TLS: opts})
				},
			},
		}

		for _, b := range builders {
			t.Run(b.name, func(t *testing.T) {
				unsetArgs, err := b.build(TLSOptions{})
				if err != nil {
					t.Fatalf("unexpected error for unset TLS options: %v", err)
				}
				assertNoTLSFlags(t, unsetArgs)

				for _, mode := range []UpstreamTlsMode{
					UpstreamTLSDisabled,
					UpstreamTLSRequire,
					UpstreamTLSVerifyCA,
					UpstreamTLSVerifyFull,
				} {
					args, err := b.build(TLSOptions{UpstreamTLS: mode})
					if err != nil {
						t.Fatalf("unexpected error for mode %q: %v", mode, err)
					}
					assertFlag(t, args, "--upstream-tls", mode.String())
				}

				fullArgs, err := b.build(TLSOptions{
					UpstreamTLS:    UpstreamTLSVerifyFull,
					UpstreamCACert: "/ca.pem",
					ClientTLSCert:  "/cert.pem",
					ClientTLSKey:   "/key.pem",
				})
				if err != nil {
					t.Fatalf("unexpected error for full TLS options: %v", err)
				}
				assertFlag(t, fullArgs, "--upstream-tls", "verify_full")
				assertFlag(t, fullArgs, "--upstream-ca-cert", "/ca.pem")
				assertFlag(t, fullArgs, "--client-tls-cert", "/cert.pem")
				assertFlag(t, fullArgs, "--client-tls-key", "/key.pem")

				badOpts := []TLSOptions{
					{UpstreamTLS: UpstreamTlsMode("bogus")},
					{UpstreamCACert: "/ca.pem"},
					{UpstreamTLS: UpstreamTLSDisabled, UpstreamCACert: "/ca.pem"},
					{UpstreamTLS: UpstreamTLSRequire, UpstreamCACert: "/ca.pem"},
					{UpstreamTLS: UpstreamTLSVerifyFull, UpstreamCACert: "   "},
					{UpstreamTLS: UpstreamTLSVerifyFull, UpstreamCACert: "-ca.pem"},
					{ClientTLSCert: "/cert.pem"},
					{ClientTLSKey: "/key.pem"},
					{ClientTLSCert: "   ", ClientTLSKey: "/key.pem"},
					{ClientTLSCert: "/cert.pem", ClientTLSKey: "-key.pem"},
				}
				for _, opts := range badOpts {
					if _, err := b.build(opts); err == nil {
						t.Errorf("expected error for invalid TLS options %+v", opts)
					}
				}
			})
		}
	})
}

func TestExternalFaultAndEffectLabelValidation(t *testing.T) {
	wantFaults := []struct {
		fault ExternalFault
		raw   string
	}{
		{ExternalFaultTimeout, "timeout"},
		{ExternalFaultUnavailable, "unavailable"},
		{ExternalFaultAmbiguousOutcome, "ambiguous_outcome"},
	}
	for _, tc := range wantFaults {
		if tc.fault.String() != tc.raw {
			t.Errorf("fault %q String() = %q, want %q", tc.fault, tc.fault.String(), tc.raw)
		}
		if !tc.fault.Valid() {
			t.Errorf("expected %q Valid() == true", tc.fault)
		}
		if err := tc.fault.Validate(); err != nil {
			t.Errorf("unexpected Validate error for %q: %v", tc.fault, err)
		}
		parsed, err := ParseExternalFault(tc.raw)
		if err != nil || parsed != tc.fault {
			t.Errorf("ParseExternalFault(%q) = (%q, %v), want (%q, nil)", tc.raw, parsed, err, tc.fault)
		}
	}

	for _, bad := range []string{"", "TIMEOUT", "disconnect", "ambiguous-outcome", "bogus"} {
		f := ExternalFault(bad)
		if f.Valid() {
			t.Errorf("expected ExternalFault(%q).Valid() == false", bad)
		}
		if err := f.Validate(); err == nil {
			t.Errorf("expected ExternalFault(%q).Validate() error", bad)
		}
		if _, err := ParseExternalFault(bad); err == nil {
			t.Errorf("expected ParseExternalFault(%q) error", bad)
		}
	}

	var zero EffectLabel
	if !zero.IsZero() || zero.String() != "" {
		t.Fatalf("zero EffectLabel mismatch: isZero=%v str=%q", zero.IsZero(), zero.String())
	}

	// Valid labels including exact 128-byte ASCII and multi-byte UTF-8 boundary.
	exact128 := strings.Repeat("e", MaxEffectLabelBytes)
	utf8Exact128 := strings.Repeat("é", MaxEffectLabelBytes/2) // 64 * 2 = 128 UTF-8 bytes
	for _, valid := range []string{"a", "charge_stripe", exact128, utf8Exact128} {
		if err := ValidateEffectLabel(valid); err != nil {
			t.Errorf("ValidateEffectLabel(%q) unexpected error: %v", valid, err)
		}
		parsed, err := ParseEffectLabel(valid)
		if err != nil || parsed.String() != valid || parsed.IsZero() {
			t.Errorf("ParseEffectLabel(%q) = (%+v, %v)", valid, parsed, err)
		}
		if _, err := ParseCheckpointLabel(valid); err != nil {
			t.Errorf("ParseCheckpointLabel(%q) unexpected error: %v", valid, err)
		}
	}

	// Invalid labels must be rejected identically by EffectLabel and CheckpointLabel.
	invalidLabels := []string{
		"",
		"a\nb",
		"a\rb",
		"a\tb",
		"a\x00b",
		"a\x1fb",
		"a\x7fb",
		strings.Repeat("x", MaxEffectLabelBytes+1),
		strings.Repeat("é", MaxEffectLabelBytes/2) + "a", // 129 UTF-8 bytes
	}
	for _, bad := range invalidLabels {
		if err := ValidateEffectLabel(bad); !errors.Is(err, ErrInvalidEffectLabel) {
			t.Errorf("ValidateEffectLabel(%q) err = %v, want ErrInvalidEffectLabel", bad, err)
		}
		if _, err := ParseEffectLabel(bad); !errors.Is(err, ErrInvalidEffectLabel) {
			t.Errorf("ParseEffectLabel(%q) err = %v, want ErrInvalidEffectLabel", bad, err)
		}
		if _, err := ParseCheckpointLabel(bad); !errors.Is(err, ErrInvalidCheckpointLabel) {
			t.Errorf("ParseCheckpointLabel(%q) err = %v, want ErrInvalidCheckpointLabel", bad, err)
		}
	}
}

func TestRPCAndWorkerExternalStep(t *testing.T) {
	ctx := context.Background()

	t.Run("proceed_and_fault_variants", func(t *testing.T) {
		var call atomic.Int32
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			switch call.Add(1) {
			case 1:
				return json.RawMessage(`{"status":"external_step"}`)
			case 2:
				return json.RawMessage(`{"status":"external_step","fault":null}`)
			case 3:
				return json.RawMessage(`{"status":"external_step","fault":"timeout"}`)
			case 4:
				return json.RawMessage(`{"status":"external_step","fault":"unavailable"}`)
			case 5:
				return json.RawMessage(`{"status":"external_step","fault":"ambiguous_outcome"}`)
			case 6:
				return json.RawMessage(`{"status":"external_step"}`)
			case 7:
				return json.RawMessage(`{"status":"external_step","fault":"ambiguous_outcome"}`)
			default:
				return json.RawMessage(`{"status":"ok"}`)
			}
		})
		defer srv.close()

		rpc, err := DialControlRPC(ctx, srv.addr())
		if err != nil {
			t.Fatalf("DialControlRPC: %v", err)
		}
		defer rpc.Close()

		cases := []struct {
			name   string
			worker WorkerID
			label  string
			want   ExternalFault
		}{
			{"omitted_fault", 1, "charge_card", ""},
			{"null_fault", 2, "send_email", ""},
			{"timeout", 3, "call_bank", ExternalFaultTimeout},
			{"unavailable", 4, "push_webhook", ExternalFaultUnavailable},
			{"ambiguous_outcome", 5, "refund", ExternalFaultAmbiguousOutcome},
		}
		for _, tc := range cases {
			got, err := rpc.ExternalStep(ctx, tc.worker, tc.label)
			if err != nil || got != tc.want {
				t.Fatalf("%s: ExternalStep = (%q, %v), want (%q, nil)", tc.name, got, err, tc.want)
			}
		}

		// Invalid labels fail client-side without sending a wire frame.
		for _, bad := range []string{"", "bad\nlabel", strings.Repeat("z", MaxEffectLabelBytes+1)} {
			_, err := rpc.ExternalStep(ctx, 1, bad)
			var rpcErr *ControlRPCError
			if !errors.As(err, &rpcErr) || rpcErr.Op != "external_step" || !errors.Is(err, ErrInvalidEffectLabel) {
				t.Errorf("rpc.ExternalStep(%q) err = %v, want ControlRPCError wrapping ErrInvalidEffectLabel", bad, err)
			}
		}

		w := NewWorker(7, rpc, HostPort{})
		got, err := w.ExternalStep(ctx, "worker_proceed")
		if err != nil || got != "" {
			t.Fatalf("worker proceed = (%q, %v), want (\"\", nil)", got, err)
		}
		got, err = w.ExternalStep(ctx, "worker_fault")
		if err != nil || got != ExternalFaultAmbiguousOutcome {
			t.Fatalf("worker fault = (%q, %v), want (%q, nil)", got, err, ExternalFaultAmbiguousOutcome)
		}
		if _, err := w.ExternalStep(ctx, ""); !errors.Is(err, ErrInvalidEffectLabel) {
			t.Fatalf("worker empty label err = %v, want ErrInvalidEffectLabel", err)
		}

		rawReqs := srv.rawRequests()
		if len(rawReqs) != 7 {
			t.Fatalf("got %d wire requests, want 7", len(rawReqs))
		}
		wantWire := []map[string]any{
			{"op": "external_step", "worker": float64(1), "label": "charge_card"},
			{"op": "external_step", "worker": float64(2), "label": "send_email"},
			{"op": "external_step", "worker": float64(3), "label": "call_bank"},
			{"op": "external_step", "worker": float64(4), "label": "push_webhook"},
			{"op": "external_step", "worker": float64(5), "label": "refund"},
			{"op": "external_step", "worker": float64(7), "label": "worker_proceed"},
			{"op": "external_step", "worker": float64(7), "label": "worker_fault"},
		}
		for i, raw := range rawReqs {
			var gotObj map[string]any
			if err := json.Unmarshal(raw, &gotObj); err != nil {
				t.Fatalf("unmarshal req[%d]: %v", i, err)
			}
			if !reflect.DeepEqual(gotObj, wantWire[i]) {
				t.Errorf("req[%d] = %#v, want %#v", i, gotObj, wantWire[i])
			}
		}
	})

	t.Run("server_error_and_unexpected_status", func(t *testing.T) {
		var call atomic.Int32
		srv := startMockRPCServer(t, func(req typedMockRequest) any {
			switch call.Add(1) {
			case 1:
				return json.RawMessage(`{"status":"error","message":"unknown worker"}`)
			case 2:
				return json.RawMessage(`{"status":"ok"}`)
			default:
				return json.RawMessage(`{"status":"ok"}`)
			}
		})
		defer srv.close()

		rpc, err := DialControlRPC(ctx, srv.addr())
		if err != nil {
			t.Fatalf("DialControlRPC: %v", err)
		}
		defer rpc.Close()

		_, err = rpc.ExternalStep(ctx, 99, "charge")
		var rpcErr *ControlRPCError
		if !errors.As(err, &rpcErr) || rpcErr.Op != "external_step" || rpcErr.Status != "error" || rpcErr.Message != "unknown worker" {
			t.Fatalf("server error = %v", err)
		}

		_, err = rpc.ExternalStep(ctx, 1, "charge")
		rpcErr = nil
		if !errors.As(err, &rpcErr) || rpcErr.Op != "external_step" || rpcErr.Status != "ok" {
			t.Fatalf("unexpected status error = %v", err)
		}
	})

	t.Run("malformed_responses_poison_client", func(t *testing.T) {
		badPayloads := []struct {
			name string
			raw  string
		}{
			{"extra_field", `{"status":"external_step","extra":true}`},
			{"non_string_fault", `{"status":"external_step","fault":42}`},
			{"empty_fault", `{"status":"external_step","fault":""}`},
			{"unknown_fault", `{"status":"external_step","fault":"network_partition"}`},
		}
		for _, tc := range badPayloads {
			t.Run(tc.name, func(t *testing.T) {
				srv := startMockRPCServer(t, func(req typedMockRequest) any {
					return json.RawMessage(tc.raw)
				})
				defer srv.close()

				rpc, err := DialControlRPC(ctx, srv.addr())
				if err != nil {
					t.Fatalf("DialControlRPC: %v", err)
				}
				defer rpc.Close()

				if _, err := rpc.ExternalStep(ctx, 1, "charge"); err == nil {
					t.Fatalf("expected error for %s", tc.raw)
				}
				if _, err := rpc.Status(ctx); !errors.Is(err, ErrClientClosed) {
					t.Fatalf("expected client closed after %s, got %v", tc.name, err)
				}
			})
		}
	})
}

func TestExternalFaultSidecarAndRunnerArgs(t *testing.T) {
	const upstream = "postgres://postgres@127.0.0.1:5432/db"
	const tracePath = "/tmp/fail.trace"
	cmd := []string{"app"}

	recordArgs := func(t *testing.T, launch func(argsFile string) error) []string {
		t.Helper()
		argsFile := filepath.Join(t.TempDir(), "args.json")
		if err := launch(argsFile); err == nil {
			t.Fatal("expected recorder failure")
		}
		raw, err := os.ReadFile(argsFile)
		if err != nil {
			t.Fatalf("read argsFile: %v", err)
		}
		var got []string
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal args: %v", err)
		}
		return got
	}

	assertRepeatedFlag := func(t *testing.T, args []string, flag string, want []string) {
		t.Helper()
		sep := slices.Index(args, "--")
		var got []string
		for i := 0; i < len(args); i++ {
			if args[i] == flag {
				if sep != -1 && i >= sep {
					t.Errorf("%s must precede \"--\" separator: %v", flag, args)
				}
				if i+1 >= len(args) {
					t.Fatalf("dangling %s flag in %v", flag, args)
				}
				got = append(got, args[i+1])
				i++
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s values = %v, want %v (full args: %v)", flag, got, want, args)
		}
	}

	t.Run("sidecar_args_and_validation", func(t *testing.T) {
		ctx := context.Background()
		exe := testExecutable(t)

		proxyArgs := recordArgs(t, func(argsFile string) error {
			_, err := StartSidecar(
				ctx,
				upstream,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithExternalFault("w1:0:timeout"),
				WithExternalFaults("w2:charge_stripe:1:ambiguous_outcome", "1:2:unavailable"),
			)
			return err
		})
		assertRepeatedFlag(t, proxyArgs, "--external-fault", []string{
			"w1:0:timeout",
			"w2:charge_stripe:1:ambiguous_outcome",
			"1:2:unavailable",
		})

		replayArgs := recordArgs(t, func(argsFile string) error {
			_, err := ReplaySidecar(
				ctx,
				upstream,
				tracePath,
				WithBinary(exe),
				WithEnv(helperModeEnv+"=record_args", "PGSIM_GO_HELPER_ARGS_FILE="+argsFile),
				WithExternalFaults("w1:0:timeout", "w1:send_email:1:unavailable"),
			)
			return err
		})
		assertRepeatedFlag(t, replayArgs, "--external-fault", []string{
			"w1:0:timeout",
			"w1:send_email:1:unavailable",
		})

		defaultArgs := buildSidecarArgs(defaultCommonSidecarConfig(mustParseEndpoint(t, upstream)), &proxyModeConfig{}, parsedTLSOptions{})
		if slices.Contains(defaultArgs, "--external-fault") {
			t.Errorf("expected --external-fault omitted by default, got %v", defaultArgs)
		}

		// Colon-in-label and unlabeled specs parse losslessly.
		colonSpec, err := ParseExternalFaultSpec("w1:stripe:charge:0:timeout")
		if err != nil {
			t.Fatalf("ParseExternalFaultSpec colon label: %v", err)
		}
		colonLabel, colonHasLabel := colonSpec.Label()
		if colonSpec.Worker() != 1 || !colonHasLabel || colonLabel.String() != "stripe:charge" || colonSpec.Occurrence() != 0 || colonSpec.Fault() != ExternalFaultTimeout || colonSpec.String() != "w1:stripe:charge:0:timeout" {
			t.Fatalf("unexpected colonSpec: %+v", colonSpec)
		}
		unlabeledSpec, err := ParseExternalFaultSpec("1:0:unavailable")
		if err != nil {
			t.Fatalf("ParseExternalFaultSpec unlabeled: %v", err)
		}
		_, unlabeledHasLabel := unlabeledSpec.Label()
		if unlabeledSpec.Worker() != 1 || unlabeledHasLabel || unlabeledSpec.Occurrence() != 0 || unlabeledSpec.Fault() != ExternalFaultUnavailable || unlabeledSpec.String() != "1:0:unavailable" {
			t.Fatalf("unexpected unlabeledSpec: %+v", unlabeledSpec)
		}
		labeledSpec, err := ParseExternalFaultSpec("w2:refund:3:ambiguous_outcome")
		if err != nil {
			t.Fatalf("ParseExternalFaultSpec labeled: %v", err)
		}
		labeledLabel, labeledHasLabel := labeledSpec.Label()
		if labeledSpec.Worker() != 2 || !labeledHasLabel || labeledLabel.String() != "refund" || labeledSpec.Occurrence() != 3 || labeledSpec.Fault() != ExternalFaultAmbiguousOutcome || labeledSpec.String() != "w2:refund:3:ambiguous_outcome" {
			t.Fatalf("unexpected labeledSpec: %+v", labeledSpec)
		}
		var zeroSpec ExternalFaultSpec
		if zeroSpec.String() != "" {
			t.Fatalf("expected zero ExternalFaultSpec.String() == \"\", got %q", zeroSpec.String())
		}

		// WithExternalFaults must validate all entries without partially mutating config.
		cfg := defaultCommonSidecarConfig(mustParseEndpoint(t, upstream))
		if err := WithExternalFaults("w1:0:timeout", "-bad").applyProxy(&cfg, &proxyModeConfig{}); err == nil {
			t.Fatal("expected error for invalid spec in WithExternalFaults")
		}
		if len(cfg.externalFaults) != 0 {
			t.Fatalf("expected externalFaults unchanged after failed WithExternalFaults, got %v", cfg.externalFaults)
		}

		malformed := []string{
			"",
			"   ",
			"\t\n",
			"-timeout",
			"--external-fault",
			"bogus",
			"1:0:unknown",
			"1:-1:timeout",
			"w1::0:timeout",
			"4294967296:0:timeout",
			"1:4294967296:timeout",
			"+1:0:timeout",
		}
		for _, bad := range malformed {
			if _, err := ParseExternalFaultSpec(bad); err == nil {
				t.Errorf("ParseExternalFaultSpec(%q): expected error", bad)
			}
			for _, opt := range []CommonOption{WithExternalFault(bad), WithExternalFaults(bad)} {
				var se *SidecarError
				if _, err := StartSidecar(ctx, upstream, opt); !errors.As(err, &se) || se.Op != "config" {
					t.Errorf("StartSidecar(%q): err = %v, want config SidecarError", bad, err)
				}
				se = nil
				if _, err := ReplaySidecar(ctx, upstream, tracePath, opt); !errors.As(err, &se) || se.Op != "config" {
					t.Errorf("ReplaySidecar(%q): err = %v, want config SidecarError", bad, err)
				}
			}
		}
	})

	t.Run("runner_args_and_validation", func(t *testing.T) {
		builders := []struct {
			name  string
			build func(faults []string) ([]string, error)
		}{
			{
				name: "explore",
				build: func(faults []string) ([]string, error) {
					return buildExploreArgs(cmd, ExploreOptions{Upstream: upstream, ExternalFaults: faults})
				},
			},
			{
				name: "sweep",
				build: func(faults []string) ([]string, error) {
					return buildSweepArgs(cmd, SweepOptions{Upstream: upstream, ExternalFaults: faults})
				},
			},
			{
				name: "fuzz",
				build: func(faults []string) ([]string, error) {
					return buildFuzzArgs(cmd, FuzzOptions{Upstream: upstream, ExternalFaults: faults})
				},
			},
			{
				name: "shrink",
				build: func(faults []string) ([]string, error) {
					return buildShrinkArgs(tracePath, cmd, ShrinkOptions{Upstream: upstream, ExternalFaults: faults})
				},
			},
			{
				name: "replay",
				build: func(faults []string) ([]string, error) {
					return buildReplayArgs(tracePath, cmd, ReplayOptions{Upstream: upstream, ExternalFaults: faults})
				},
			},
			{
				name: "verify",
				build: func(faults []string) ([]string, error) {
					return buildVerifyArgs("./traces", cmd, VerifyOptions{Upstream: upstream, ExternalFaults: faults})
				},
			},
		}

		for _, b := range builders {
			t.Run(b.name, func(t *testing.T) {
				unsetArgs, err := b.build(nil)
				if err != nil {
					t.Fatalf("unexpected error for nil ExternalFaults: %v", err)
				}
				if slices.Contains(unsetArgs, "--external-fault") {
					t.Errorf("expected --external-fault omitted when nil, got %v", unsetArgs)
				}

				specs := []string{
					"w1:stripe:charge:0:timeout",
					"1:0:unavailable",
					"w2:refund:3:ambiguous_outcome",
				}
				gotArgs, err := b.build(specs)
				if err != nil {
					t.Fatalf("unexpected error for valid ExternalFaults: %v", err)
				}
				assertRepeatedFlag(t, gotArgs, "--external-fault", specs)

				for _, bad := range [][]string{
					{""},
					{"   "},
					{"-bad"},
					{"w1:0:timeout", "--flag"},
					{"bogus"},
					{"1:0:unknown"},
					{"1:-1:timeout"},
					{"w1::0:timeout"},
					{"4294967296:0:timeout"},
					{"1:4294967296:timeout"},
					{"+1:0:timeout"},
				} {
					if _, err := b.build(bad); err == nil {
						t.Errorf("expected error for invalid ExternalFaults %v", bad)
					}
				}
			})
		}
	})
}
