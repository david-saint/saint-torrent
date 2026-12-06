package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"sainttorrent/pkg/downloader"
	"sainttorrent/pkg/logging"
	"sainttorrent/pkg/mse"
	"sainttorrent/pkg/storage"
	"sainttorrent/pkg/torrent"
)

func TestGetSpaceActionHelp(t *testing.T) {
	tests := []struct {
		isPaused    bool
		isCompleted bool
		want        string
	}{
		{isPaused: false, isCompleted: false, want: "Pause"},
		{isPaused: true, isCompleted: false, want: "Resume"},
		{isPaused: false, isCompleted: true, want: "Stop Seeding"},
		{isPaused: true, isCompleted: true, want: "Start Seeding"},
	}

	for _, tt := range tests {
		got := getSpaceActionHelp(tt.isPaused, tt.isCompleted)
		if got != tt.want {
			t.Errorf("getSpaceActionHelp(paused=%v, completed=%v) = %q; want %q",
				tt.isPaused, tt.isCompleted, got, tt.want)
		}
	}
}

func TestParseCLIArgsNetworkingDefaultsAndOverrides(t *testing.T) {
	defaults := parseCLIArgs(nil)
	if defaults.listenPort != defaultPeerPort || defaults.httpAddr != "" || defaults.httpAllowRemote || defaults.headless || !defaults.natEnabled || defaults.encryption != mse.PolicyPrefer || defaults.storage != storage.BackendFile || defaults.err != nil {
		t.Fatalf("unexpected networking defaults: %+v", defaults)
	}

	overrides := parseCLIArgs([]string{"--port", "52000", "--http-addr", "127.0.0.1:16666", "--http-allow-remote", "--headless", "--no-nat", "--encryption", "require", "--storage", "mmap", "--log", "/tmp/sainttorrent.log", "--log-level", "warn", "--fallback-dir", "/fallback/one", "--fallback-dir", "/fallback/two"})
	if overrides.listenPort != 52000 || overrides.httpAddr != "127.0.0.1:16666" || !overrides.httpAllowRemote || !overrides.headless || overrides.natEnabled || overrides.encryption != mse.PolicyRequire || overrides.storage != storage.BackendMMap || overrides.err != nil {
		t.Fatalf("unexpected networking overrides: %+v", overrides)
	}
	if overrides.logPath != "/tmp/sainttorrent.log" || !overrides.logLevelSet || overrides.logLevel != logging.LevelWarn {
		t.Fatalf("unexpected logging overrides: %+v", overrides)
	}
	if got, want := overrides.fallbackDownloadDirs, []string{"/fallback/one", "/fallback/two"}; !slices.Equal(got, want) {
		t.Fatalf("fallback directories = %v, want %v", got, want)
	}

	invalid := parseCLIArgs([]string{"--port", "70000"})
	if invalid.err == nil {
		t.Fatal("expected invalid port error")
	}

	missingHTTPAddr := parseCLIArgs([]string{"--http-addr"})
	if missingHTTPAddr.err == nil {
		t.Fatal("expected missing HTTP address error")
	}

	invalidEncryption := parseCLIArgs([]string{"--encryption", "bogus"})
	if invalidEncryption.err == nil {
		t.Fatal("expected invalid encryption policy error")
	}

	invalidStorage := parseCLIArgs([]string{"--storage", "bogus"})
	if invalidStorage.err == nil {
		t.Fatal("expected invalid storage backend error")
	}

	invalidLogLevel := parseCLIArgs([]string{"--log-level", "verbose"})
	if invalidLogLevel.err == nil {
		t.Fatal("expected invalid log level error")
	}

	missingFallbackDir := parseCLIArgs([]string{"--fallback-dir"})
	if missingFallbackDir.err == nil {
		t.Fatal("expected missing fallback directory error")
	}

	missingConfigDir := parseCLIArgs([]string{"--config"})
	if missingConfigDir.err == nil {
		t.Fatal("expected missing config directory error")
	}
}

func TestParseCLIArgsHelpAndVersion(t *testing.T) {
	for _, arg := range []string{"-h", "--help"} {
		opts := parseCLIArgs([]string{arg})
		if !opts.help || opts.err != nil {
			t.Fatalf("expected help flag for %q, got %+v", arg, opts)
		}
	}

	for _, arg := range []string{"-v", "--version"} {
		opts := parseCLIArgs([]string{arg})
		if !opts.showVersion || opts.err != nil {
			t.Fatalf("expected version flag for %q, got %+v", arg, opts)
		}
	}

	defaults := parseCLIArgs(nil)
	if defaults.help || defaults.showVersion || defaults.kill {
		t.Fatalf("expected help/version/kill unset by default, got %+v", defaults)
	}
}

func TestParseCLIArgsKill(t *testing.T) {
	for _, arg := range []string{"-k", "--kill", "--stop", "kill", "stop"} {
		opts := parseCLIArgs([]string{arg})
		if !opts.kill || opts.err != nil {
			t.Fatalf("expected kill flag for %q, got %+v", arg, opts)
		}
	}
}

func TestUsageTextMentionsKeyFlags(t *testing.T) {
	usage := usageText()
	for _, want := range []string{"Usage:", "--help", "--version", "--dir", "--fallback-dir", "--encryption", "--storage", "--http-addr", "--http-allow-remote", "--kill", "kill"} {
		if !strings.Contains(usage, want) {
			t.Errorf("usage text missing %q", want)
		}
	}
}

func TestPIDFileReadWriteRemove(t *testing.T) {
	tmpDir := t.TempDir()
	// Hold the instance lock as a running instance would: on Windows it locks
	// the lock file's first byte, which must not hide the PID from readers.
	lockFile, err := acquireLock(filepath.Join(tmpDir, "sainttorrent.lock"))
	if err != nil {
		t.Fatalf("failed to acquire lock: %v", err)
	}
	defer lockFile.Close()

	writePID(tmpDir)
	if pid := readPID(tmpDir); pid != os.Getpid() {
		t.Fatalf("expected pid %d, got %d", os.Getpid(), pid)
	}

	removePID(tmpDir)
	if pid := readPID(tmpDir); pid != 0 {
		t.Fatalf("expected no pid after removal, got %d", pid)
	}
}

func TestIsSaintTorrentProcessRejectsOtherProcesses(t *testing.T) {
	// The test binary is sainttorrent.test, so a PID reused by any process
	// not named sainttorrent must not be accepted as the instance.
	if isSaintTorrentProcess(os.Getpid()) {
		t.Fatal("test binary accepted as a saintTorrent process")
	}
}

func TestLockHolderPID(t *testing.T) {
	stalePID := os.Getppid() // live, but not a saintTorrent process
	isSaintTorrent := func(pid int) bool { return pid != stalePID }
	none := func() []int { return nil }
	tests := []struct {
		name     string
		pidFile  int
		search   func() []int
		wantPID  int
		wantErrs []string
	}{
		{name: "pid file names instance", pidFile: 4242, search: none, wantPID: 4242},
		{name: "stale pid file, one search match", pidFile: stalePID, search: func() []int { return []int{os.Getpid(), 777} }, wantPID: 777},
		{name: "stale pid file, no search match", pidFile: stalePID, search: none, wantErrs: []string{"could not be determined"}},
		{name: "no pid file, several search matches", search: func() []int { return []int{777, 888} }, wantErrs: []string{"2 saintTorrent processes", "777", "888", "stop it manually"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ipcDir := t.TempDir()
			if tt.pidFile != 0 {
				if err := os.WriteFile(pidFilePath(ipcDir), []byte(fmt.Sprintf("%d\n", tt.pidFile)), 0600); err != nil {
					t.Fatal(err)
				}
			}
			pid, err := lockHolderPID(ipcDir, filepath.Join(ipcDir, "sainttorrent.lock"), isSaintTorrent, tt.search)
			if len(tt.wantErrs) > 0 {
				if err == nil {
					t.Fatalf("expected error, got pid %d", pid)
				}
				for _, want := range tt.wantErrs {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q missing %q", err, want)
					}
				}
				return
			}
			if err != nil || pid != tt.wantPID {
				t.Fatalf("lockHolderPID = %d, %v; want %d", pid, err, tt.wantPID)
			}
		})
	}
}

func TestKillRunningInstanceNoInstance(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "st-ipc-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)
	t.Setenv("SAINTTORRENT_IPC_DIR", tmpDir)

	err = killRunningInstance()
	if err != nil {
		t.Fatalf("expected no error when killing nonexistent instance, got: %v", err)
	}
}

func TestKillRunningInstanceGracefulIPC(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "st-ipc-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)
	t.Setenv("SAINTTORRENT_IPC_DIR", tmpDir)

	lockPath := filepath.Join(tmpDir, "sainttorrent.lock")
	socketPath := filepath.Join(tmpDir, "sainttorrent.sock")

	lockFile, err := acquireLock(lockPath)
	if err != nil {
		t.Fatalf("failed to acquire lock: %v", err)
	}
	t.Cleanup(func() {
		_ = lockFile.Close()
	})

	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("failed to listen on socket: %v", err)
	}
	t.Cleanup(func() {
		_ = listener.Close()
	})

	killReceived := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 1024)
		n, _ := conn.Read(buf)
		var msg socketMessage
		_ = json.Unmarshal(buf[:n], &msg)
		if msg.Action == "kill" {
			close(killReceived)
		}
		resp := socketResponse{Status: "ok", Message: "shutting down"}
		respBytes, _ := json.Marshal(resp)
		_ = writeFrame(conn, respBytes)
		// Simulate graceful shutdown
		_ = listener.Close()
		_ = os.Remove(socketPath)
		_ = lockFile.Close()
	}()

	err = killRunningInstance()
	if err != nil {
		t.Fatalf("killRunningInstance failed: %v", err)
	}

	select {
	case <-killReceived:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for kill message")
	}
}

func TestHandleSocketConnectionKillActions(t *testing.T) {
	for _, action := range []string{"kill", "quit", "stop"} {
		t.Run(action, func(t *testing.T) {
			resetShutdownStateForTest()

			serverConn, clientConn := net.Pipe()
			defer clientConn.Close()

			mgr := downloader.NewTorrentManager()
			defer mgr.Close()

			var handlersWG sync.WaitGroup
			handlersWG.Add(1)
			go handleSocketConnection(serverConn, make(chan struct{}), mgr, &handlersWG, terminalIdentity{}, true, downloadPathOptions{primary: "."})

			data, _ := json.Marshal(socketMessage{Action: action})
			_, _ = clientConn.Write(append(data, '\n'))

			buf := make([]byte, 1024)
			n, err := clientConn.Read(buf)
			if err != nil {
				t.Fatalf("read response: %v", err)
			}
			var resp socketResponse
			if err := json.Unmarshal(buf[:n], &resp); err != nil {
				t.Fatalf("unmarshal response: %v", err)
			}
			if resp.Status != "ok" {
				t.Fatalf("expected status=ok, got %s: %s", resp.Status, resp.Message)
			}

			select {
			case <-headlessShutdownChan:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s action did not close headlessShutdownChan", action)
			}

			shutdownReqMu.Lock()
			requested := shutdownRequested
			shutdownReqMu.Unlock()
			if !requested {
				t.Fatalf("%s action did not set shutdownRequested", action)
			}
			handlersWG.Wait()
		})
	}
}

// waitForQuitModel runs until the program is told to quit from outside.
type waitForQuitModel struct{}

func (waitForQuitModel) Init() tea.Cmd                       { return nil }
func (waitForQuitModel) Update(tea.Msg) (tea.Model, tea.Cmd) { return waitForQuitModel{}, nil }
func (waitForQuitModel) View() string                        { return "" }

func TestSetTeaProgramReplaysEarlyShutdown(t *testing.T) {
	resetShutdownStateForTest()
	t.Cleanup(resetShutdownStateForTest)

	// A kill that arrives while the TUI is still being built.
	triggerShutdown()
	select {
	case <-headlessShutdownChan:
	default:
		t.Fatal("expected headlessShutdownChan to be closed after triggerShutdown")
	}

	p := tea.NewProgram(waitForQuitModel{}, tea.WithInput(nil), tea.WithOutput(io.Discard))
	setTeaProgram(p)

	done := make(chan error, 1)
	go func() {
		_, err := p.Run()
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("program run: %v", err)
		}
	case <-time.After(2 * time.Second):
		p.Kill()
		t.Fatal("early shutdown request was not replayed once the TUI program existed")
	}
}

// resetShutdownStateForTest restores the package-level shutdown state that
// triggerShutdown consumes, so each test starts from a fresh instance.
func resetShutdownStateForTest() {
	shutdownReqMu.Lock()
	shutdownRequested = false
	headlessShutdownChan = make(chan struct{})
	shutdownOnce = sync.Once{}
	shutdownReqMu.Unlock()

	programMu.Lock()
	teaProgram = nil
	programMu.Unlock()
}

func TestLoadAndApplyUserDownloadConfig(t *testing.T) {
	configDir := t.TempDir()
	configPath := filepath.Join(configDir, "config.json")
	data := []byte(`{
  "terminalApp": "Terminal",
  "defaultDownloadDir": "/configured/primary",
  "fallbackDownloadDirs": ["/configured/fallback-one", "/configured/fallback-two"]
}`)
	if err := os.WriteFile(configPath, data, 0600); err != nil {
		t.Fatal(err)
	}

	cfg, gotPath, err := loadUserConfig(configDir)
	if err != nil {
		t.Fatalf("loadUserConfig: %v", err)
	}
	if gotPath != configPath {
		t.Fatalf("config path = %q, want %q", gotPath, configPath)
	}

	opts := parseCLIArgs(nil)
	applyUserDownloadConfig(&opts, cfg)
	if opts.downloadDir != "/configured/primary" {
		t.Fatalf("download directory = %q", opts.downloadDir)
	}
	if want := []string{"/configured/fallback-one", "/configured/fallback-two"}; !slices.Equal(opts.fallbackDownloadDirs, want) {
		t.Fatalf("fallback directories = %v, want %v", opts.fallbackDownloadDirs, want)
	}
}

func TestCLIPathFlagsOverrideUserConfig(t *testing.T) {
	cfg := appConfig{
		DefaultDownloadDir:   "/configured/primary",
		FallbackDownloadDirs: []string{"/configured/fallback"},
	}
	opts := parseCLIArgs([]string{
		"--dir", "/cli/primary",
		"--fallback-dir", "/cli/fallback-one",
		"--fallback-dir", "/cli/fallback-two",
	})
	applyUserDownloadConfig(&opts, cfg)

	if opts.downloadDir != "/cli/primary" {
		t.Fatalf("download directory = %q, want CLI value", opts.downloadDir)
	}
	if want := []string{"/cli/fallback-one", "/cli/fallback-two"}; !slices.Equal(opts.fallbackDownloadDirs, want) {
		t.Fatalf("fallback directories = %v, want CLI values %v", opts.fallbackDownloadDirs, want)
	}
}

func TestEmptyConfiguredFallbackListStaysExplicit(t *testing.T) {
	opts := parseCLIArgs(nil)
	applyUserDownloadConfig(&opts, appConfig{FallbackDownloadDirs: []string{}})
	if opts.fallbackDownloadDirs == nil {
		t.Fatal("explicit empty configured fallback list became nil")
	}
	paths := (downloadPathOptions{
		primary:   t.TempDir(),
		fallbacks: opts.fallbackDownloadDirs,
	}).normalized()
	payload, err := json.Marshal(socketMessage{
		DownloadDir:          paths.primary,
		FallbackDownloadDirs: paths.fallbacks,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(payload), `"fallback_download_dirs":[]`) {
		t.Fatalf("empty configured fallbacks were not sent explicitly: %s", payload)
	}
}

func TestPartialUserConfigRetainsDownloadsPrimary(t *testing.T) {
	configDir := t.TempDir()
	data := []byte(`{"terminalApp":"Terminal","fallbackDownloadDirs":["/configured/fallback"]}`)
	if err := os.WriteFile(filepath.Join(configDir, "config.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := loadUserConfig(configDir)
	if err != nil {
		t.Fatal(err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(home, "Downloads"); cfg.DefaultDownloadDir != want {
		t.Fatalf("partial config primary = %q, want %q", cfg.DefaultDownloadDir, want)
	}
}

func TestEmptyConfiguredPrimaryUsesDownloads(t *testing.T) {
	configDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(configDir, "config.json"), []byte(`{"defaultDownloadDir":""}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := loadUserConfig(configDir)
	if err != nil {
		t.Fatal(err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(home, "Downloads"); cfg.DefaultDownloadDir != want {
		t.Fatalf("empty configured primary = %q, want %q", cfg.DefaultDownloadDir, want)
	}
}

func TestLoadUserConfigMissingAndMalformed(t *testing.T) {
	configDir := t.TempDir()
	cfg, _, err := loadUserConfig(configDir)
	if err != nil {
		t.Fatalf("missing config should be ignored: %v", err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(home, "Downloads"); cfg.DefaultDownloadDir != want {
		t.Fatalf("missing config default = %q, want %q", cfg.DefaultDownloadDir, want)
	}

	if err := os.WriteFile(filepath.Join(configDir, "config.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadUserConfig(configDir); err == nil {
		t.Fatal("expected malformed config error")
	}
}

func TestLoadUserConfigRejectsNullFallbackElement(t *testing.T) {
	configDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(configDir, "config.json"), []byte(`{"fallbackDownloadDirs":[null]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadUserConfig(configDir); err == nil {
		t.Fatal("expected null fallback element to be rejected")
	}
}

func TestWriteHeadlessStartupMessagesSeparatesInfoAndWarnings(t *testing.T) {
	const endpoint = "HTTP stats endpoint: http://127.0.0.1:16666/stats"
	const warning = "DHT unavailable: boom"

	var out strings.Builder
	writeHeadlessStartupMessages(&out, []string{endpoint}, []string{warning})

	got := out.String()
	if strings.Count(got, endpoint) != 1 {
		t.Fatalf("endpoint message count = %d, want 1; output=%q", strings.Count(got, endpoint), got)
	}
	if strings.Contains(got, "Warning: "+endpoint) {
		t.Fatalf("endpoint message was printed as warning: %q", got)
	}
	if !strings.Contains(got, "Warning: "+warning+"\n") {
		t.Fatalf("warning message missing warning prefix: %q", got)
	}
}

// TestLeadStartupWarnings: the exposed-API warning, then the persistence one,
// come before the rest, and empty ones are dropped.
func TestLeadStartupWarnings(t *testing.T) {
	got := leadStartupWarnings("exposed", "crash", []string{"dht", "nat"})
	if want := []string{"exposed", "crash", "dht", "nat"}; !slices.Equal(got, want) {
		t.Fatalf("leadStartupWarnings = %q, want %q", got, want)
	}
	if got := leadStartupWarnings("", "", []string{"dht"}); !slices.Equal(got, []string{"dht"}) {
		t.Fatalf("leadStartupWarnings with no lead = %q", got)
	}
}

// TestUnloadedTorrentNoticeShowsRemedyInTUI: a torrent that crashed
// saintTorrent while being restored is not loaded, so the TUI's startup line is
// the only place it shows. That line is cut to the terminal width, and the
// notice used to lead with the crash-file path and end with --start-paused, so
// the remedy never showed at any width, nor did the torrent's name, and other
// warnings came first.
func TestUnloadedTorrentNoticeShowsRemedyInTUI(t *testing.T) {
	configDir := t.TempDir()
	hashHex := fmt.Sprintf("%x", [20]byte{0xab, 0xcd})
	state, err := json.Marshal(downloader.PersistedState{Version: 1, Torrents: []downloader.PersistedTorrent{
		{InfoHashHex: hashHex, DownloadDir: t.TempDir(), Name: "Poison Torrent"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "session.json"), state, 0600); err != nil {
		t.Fatal(err)
	}
	// What a run that crashed while restoring the torrent leaves behind: its
	// running sentinel and a restore crash file blaming the torrent.
	startedAt := time.Now().Add(-time.Hour)
	sentinel := fmt.Sprintf(`{"pid":1,"nonce":"another-process","started_at":%q,"stable":false}`, startedAt.Format(time.RFC3339Nano))
	if err := os.WriteFile(filepath.Join(configDir, "running"), []byte(sentinel), 0600); err != nil {
		t.Fatal(err)
	}
	crashDir := downloader.CrashDir(configDir)
	if err := os.MkdirAll(crashDir, 0700); err != nil {
		t.Fatal(err)
	}
	crashFile := filepath.Join(crashDir, fmt.Sprintf("%d-%s-restore.txt", startedAt.Add(time.Second).UnixNano(), hashHex))
	if err := os.WriteFile(crashFile, []byte("component: restore\n"), 0600); err != nil {
		t.Fatal(err)
	}

	mgr := downloader.NewTorrentManager()
	t.Cleanup(mgr.Close)
	warning, err := mgr.EnablePersistence(configDir)
	if err != nil {
		t.Fatal(err)
	}
	if mgr.GetSession(hashHex) != nil {
		t.Fatal("the torrent that crashed while restoring was loaded")
	}
	line := tuiStartupLine([]string{"HTTP stats endpoint: http://127.0.0.1:16666/stats"},
		leadStartupWarnings("", warning, []string{"DHT unavailable: " + strings.Repeat("x", 80)}))
	for _, th := range themes {
		for _, width := range []int{80, 120, 200} {
			m := initialModel(mgr, ".", line, nil)
			m.theme = th
			um, _ := m.Update(tea.WindowSizeMsg{Width: width, Height: 40})
			out := um.View()
			if !strings.Contains(out, "--start-paused") || !strings.Contains(out, `"Poison Torrent"`) {
				t.Fatalf("theme=%s width=%d: the startup line does not show --start-paused and the torrent's name:\n%s", th.name, width, out)
			}
		}
	}
	// The crash file the line leaves out is in restore-failures.log.
	logData, err := os.ReadFile(filepath.Join(configDir, "restore-failures.log"))
	if err != nil || !strings.Contains(string(logData), crashFile) || !strings.Contains(string(logData), hashHex) {
		t.Fatalf("restore-failures.log %q (%v), want the torrent and its crash file", logData, err)
	}
}

// In TUI mode the stats endpoint address (and the warning for a network-
// reachable bind) must reach the startup line, not only headless stderr.
func TestTUIStartupLineIncludesInfos(t *testing.T) {
	const endpoint = "HTTP stats endpoint: http://0.0.0.0:16666/stats"
	const warning = "HTTP stats API on 0.0.0.0:16666 is reachable from the network without authentication"
	got := tuiStartupLine([]string{endpoint}, []string{warning})
	if got != warning+"; "+endpoint {
		t.Fatalf("startup line = %q", got)
	}
	if got := tuiStartupLine(nil, nil); got != "" {
		t.Fatalf("empty startup line = %q", got)
	}
}

// A LAN host can put escape sequences into malformed SSDP replies, which
// goupnp logs through the standard logger; nothing may reach stderr.
func TestRedirectStdLogKeepsDependencyLogsOffTheTerminal(t *testing.T) {
	prevOut, prevFlags := log.Writer(), log.Flags()
	defer func() {
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	}()

	redirectStdLog()
	if log.Writer() != logging.StdLogWriter() {
		t.Fatalf("standard logger writes to %T; want the debug-log writer", log.Writer())
	}
	if log.Writer() == io.Writer(os.Stderr) {
		t.Fatal("standard logger still writes to stderr")
	}
}

func TestGetIndicator(t *testing.T) {
	tests := []struct {
		isPaused    bool
		isCompleted bool
		want        string
	}{
		{isPaused: false, isCompleted: false, want: "▶"},
		{isPaused: true, isCompleted: false, want: "⏸"},
		{isPaused: false, isCompleted: true, want: "▶"},
		{isPaused: true, isCompleted: true, want: "⏹"},
	}

	for _, tt := range tests {
		got := getIndicator(tt.isPaused, tt.isCompleted)
		if got != tt.want {
			t.Errorf("getIndicator(paused=%v, completed=%v) = %q; want %q",
				tt.isPaused, tt.isCompleted, got, tt.want)
		}
	}
}

func TestGetSpeedStr(t *testing.T) {
	tests := []struct {
		isPaused    bool
		isCompleted bool
		speed       float64
		want        string
	}{
		{isPaused: true, isCompleted: false, speed: 0, want: "paused"},
		{isPaused: true, isCompleted: true, speed: 0, want: "stopped"},
		{isPaused: false, isCompleted: false, speed: 0, want: "↓ 0 B/s"},
		{isPaused: false, isCompleted: false, speed: 1024, want: "↓ 1.0 KB/s"},
		{isPaused: false, isCompleted: true, speed: 50 * 1024, want: "↑ 50.0 KB/s"},
	}

	for _, tt := range tests {
		got := getSpeedStr(tt.isPaused, tt.isCompleted, tt.speed)
		// Strip extra spaces or check strings.Contains to deal with alignment formatting
		if tt.isPaused {
			if got != tt.want {
				t.Errorf("getSpeedStr(paused=%v, completed=%v, speed=%f) = %q; want %q",
					tt.isPaused, tt.isCompleted, tt.speed, got, tt.want)
			}
		} else {
			direction := "↓"
			if tt.isCompleted {
				direction = "↑"
			}
			wantSpeed := strings.TrimSpace(strings.TrimPrefix(tt.want, direction))
			if !strings.Contains(got, direction) || !strings.Contains(got, wantSpeed) {
				t.Errorf("getSpeedStr(paused=%v, completed=%v, speed=%f) = %q; want containing %q",
					tt.isPaused, tt.isCompleted, tt.speed, got, tt.want)
			}
		}
	}
}

func TestDeleteViewFlow(t *testing.T) {
	// Initialize a model with one real session selected, since the delete
	// shortcuts ignore an empty selection.
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	const infoHashHex = "542e85596f7a0dd05eefdb78b0ac1736496f8626"
	_, err := mgr.AddMagnet("magnet:?xt=urn:btih:"+infoHashHex+"&dn=DetailDelete", t.TempDir())
	if err != nil {
		t.Fatalf("failed to add session: %v", err)
	}

	m := initialModel(mgr, ".", "", nil)
	m.viewMode = viewDetail
	m.refreshSessions()
	if len(m.sessions) == 0 {
		t.Fatal("expected at least one session")
	}
	m.deleteWithFiles = false
	m.deleteErr = nil

	// 1. Pressing "x" in viewDetail transitions to viewDeleteConfirm (delete task only)
	mUpdated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	m = mUpdated.(model)
	if m.viewMode != viewDeleteConfirm {
		t.Errorf("expected viewMode to be viewDeleteConfirm, got %v", m.viewMode)
	}
	if m.deleteWithFiles {
		t.Error("expected deleteWithFiles to be false on 'x'")
	}
	if m.deleteErr != nil {
		t.Errorf("expected deleteErr to be nil, got %v", m.deleteErr)
	}

	// 2. Pressing "esc" in viewDeleteConfirm transitions back to viewDetail (no error)
	mUpdated, _ = m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m = mUpdated.(model)
	if m.viewMode != viewDetail {
		t.Errorf("expected viewMode to be viewDetail after cancel, got %v", m.viewMode)
	}

	// 3. Pressing "X" in viewDetail transitions to viewDeleteConfirm (delete task & files)
	mUpdated, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("X")})
	m = mUpdated.(model)
	if m.viewMode != viewDeleteConfirm {
		t.Errorf("expected viewMode to be viewDeleteConfirm, got %v", m.viewMode)
	}
	if !m.deleteWithFiles {
		t.Error("expected deleteWithFiles to be true on 'X'")
	}

	// 4. If deleteErr is present, pressing "esc" transitions to viewList
	m.deleteErr = fmt.Errorf("some deletion error")
	mUpdated, _ = m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m = mUpdated.(model)
	if m.viewMode != viewList {
		t.Errorf("expected viewMode to be viewList after error escape, got %v", m.viewMode)
	}
	if m.deleteErr != nil {
		t.Error("expected deleteErr to be cleared after transitioning back to list")
	}
}

func TestDeleteFromListViewFlow(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	const infoHashHex = "542e85596f7a0dd05eefdb78b0ac1736496f8626"
	_, err := mgr.AddMagnet("magnet:?xt=urn:btih:"+infoHashHex+"&dn=ListDelete", t.TempDir())
	if err != nil {
		t.Fatalf("failed to add session: %v", err)
	}

	m := initialModel(mgr, ".", "", nil)
	m.viewMode = viewList
	m.refreshSessions()
	if len(m.sessions) == 0 {
		t.Fatal("expected at least one session in the list")
	}

	mUpdated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	m = mUpdated.(model)
	if m.viewMode != viewDeleteConfirm {
		t.Errorf("expected viewMode to be viewDeleteConfirm, got %v", m.viewMode)
	}
	if m.deleteWithFiles {
		t.Error("expected deleteWithFiles to be false on 'x'")
	}
	if m.deleteOriginView != viewList {
		t.Errorf("expected deleteOriginView to be viewList, got %v", m.deleteOriginView)
	}
	if m.deleteTargetHash != infoHashHex {
		t.Errorf("expected deleteTargetHash to be %s, got %s", infoHashHex, m.deleteTargetHash)
	}
	if m.deleteTargetName == "" {
		t.Error("expected deleteTargetName to be populated")
	}

	mUpdated, _ = m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m = mUpdated.(model)
	if m.viewMode != viewList {
		t.Errorf("expected cancel to return to viewList, got %v", m.viewMode)
	}

	mUpdated, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("X")})
	m = mUpdated.(model)
	if m.viewMode != viewDeleteConfirm {
		t.Errorf("expected viewMode to be viewDeleteConfirm, got %v", m.viewMode)
	}
	if !m.deleteWithFiles {
		t.Error("expected deleteWithFiles to be true on 'X'")
	}
	if m.deleteOriginView != viewList {
		t.Errorf("expected deleteOriginView to be viewList, got %v", m.deleteOriginView)
	}

	m.deleteErr = fmt.Errorf("some deletion error")
	mUpdated, _ = m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m = mUpdated.(model)
	if m.viewMode != viewList {
		t.Errorf("expected viewList after error escape, got %v", m.viewMode)
	}
	if m.deleteErr != nil {
		t.Error("expected deleteErr to be cleared after transitioning back to list")
	}
}

func TestDeleteShortcutsIgnoreEmptyList(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	m := initialModel(mgr, ".", "", nil)
	m.viewMode = viewList
	if len(m.sessions) != 0 {
		t.Fatalf("expected an empty session list, got %d", len(m.sessions))
	}

	for _, key := range []string{"x", "X"} {
		mUpdated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
		m = mUpdated.(model)
		if m.viewMode != viewList {
			t.Errorf("expected %q on an empty list to stay in viewList, got %v", key, m.viewMode)
		}
	}
}

func TestDeleteConfirmationRunsInBackground(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	const infoHashHex = "542e85596f7a0dd05eefdb78b0ac1736496f8626"
	_, err := mgr.AddMagnet("magnet:?xt=urn:btih:"+infoHashHex+"&dn=BackgroundDelete", t.TempDir())
	if err != nil {
		t.Fatalf("failed to add session: %v", err)
	}

	m := initialModel(mgr, ".", "", nil)
	m.viewMode = viewDetail

	mUpdated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("x")})
	m = mUpdated.(model)
	mUpdated, cmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	m = mUpdated.(model)

	if cmd == nil {
		t.Fatal("expected deletion to return a background command")
	}
	if !m.deleteInProgress {
		t.Fatal("expected deletion progress state immediately after confirmation")
	}
	if mgr.GetSession(infoHashHex) == nil {
		t.Fatal("session was removed synchronously before the background command ran")
	}
	if view := m.View(); !strings.Contains(view, "Deletion is running in the background") {
		t.Fatalf("expected deletion progress view, got:\n%s", view)
	}
	mUpdated, duplicateCmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	m = mUpdated.(model)
	if duplicateCmd != nil {
		t.Fatal("expected repeated confirmation to be ignored while deletion is running")
	}

	msg := cmd()
	mUpdated, _ = m.Update(msg)
	m = mUpdated.(model)

	if m.deleteInProgress {
		t.Fatal("expected deletion progress state to clear after completion")
	}
	if m.viewMode != viewList {
		t.Fatalf("expected list view after deletion, got %v", m.viewMode)
	}
	if mgr.GetSession(infoHashHex) != nil {
		t.Fatal("expected session to be removed after background command completed")
	}
}

func TestConfirmViewFlow(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	_, err := mgr.AddMagnet("magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestMortalKombat", ".")
	if err != nil {
		t.Fatalf("failed to add existing magnet: %v", err)
	}

	item1 := "magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestMortalKombat"
	name1, hashHex1, err1 := parseItem(item1)
	if err1 != nil {
		t.Fatalf("failed to parse item 1: %v", err1)
	}

	item2 := "magnet:?xt=urn:btih:642e85596f7a0dd05eefdb78b0ac1736496f8626&dn=NewTorrent"
	name2, hashHex2, err2 := parseItem(item2)
	if err2 != nil {
		t.Fatalf("failed to parse item 2: %v", err2)
	}

	pending := []pendingItem{
		{
			rawURL:      item1,
			displayName: name1,
			infoHashHex: hashHex1,
			downloadDir: ".",
			isDuplicate: mgr.GetSession(hashHex1) != nil,
		},
		{
			rawURL:      item2,
			displayName: name2,
			infoHashHex: hashHex2,
			downloadDir: ".",
			isDuplicate: mgr.GetSession(hashHex2) != nil,
		},
	}

	m := initialModel(mgr, ".", "", pending)
	if m.viewMode != viewAddConfirm {
		t.Errorf("expected viewMode to be viewAddConfirm, got %v", m.viewMode)
	}
	if !m.pendingItems[0].isDuplicate {
		t.Error("expected first item to be marked as duplicate")
	}
	if m.pendingItems[1].isDuplicate {
		t.Error("expected second item to not be marked as duplicate")
	}

	mUpdated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("n")})
	m = mUpdated.(model)
	if m.viewMode != viewAddConfirm {
		t.Errorf("expected viewMode to still be viewAddConfirm after skipping first item, got %v", m.viewMode)
	}
	if m.pendingIdx != 1 {
		t.Errorf("expected pendingIdx to be 1, got %d", m.pendingIdx)
	}

	m = updateAndRun(t, m, tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	if m.viewMode != viewList {
		t.Errorf("expected viewMode to transition to viewList after second item, got %v", m.viewMode)
	}

	sess := mgr.GetSession(hashHex2)
	if sess == nil {
		t.Error("expected second torrent session to be created after confirmation")
	}
}

func TestModalQueueing(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	m := initialModel(mgr, ".", "", nil)

	msg := addTorrentMsg{
		msg: socketMessage{
			Items:   []string{"magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestMortalKombat"},
			Confirm: true,
		},
	}
	mUpdated, _ := m.Update(msg)
	m = mUpdated.(model)

	if m.viewMode != viewAddConfirm {
		t.Errorf("expected immediate transition to viewAddConfirm, got %v", m.viewMode)
	}
	if len(m.pendingItems) != 1 {
		t.Errorf("expected 1 pending item, got %d", len(m.pendingItems))
	}

	m.viewMode = viewInput

	mUpdated, _ = m.Update(msg)
	m = mUpdated.(model)

	if m.viewMode != viewInput {
		t.Errorf("expected viewMode to remain viewInput, got %v", m.viewMode)
	}
	if len(m.pendingItems) != 2 {
		t.Errorf("expected 2 pending items, got %d", len(m.pendingItems))
	}

	mUpdated, _ = m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m = mUpdated.(model)
	if m.viewMode != viewAddConfirm {
		t.Errorf("expected transition to viewAddConfirm after modal exit, got %v", m.viewMode)
	}
}

func TestSanitizeText(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{input: "Normal Name", want: "Normal Name"},
		{input: "Name\u0000With\rControl\nChars", want: "Name With Control Chars"},
		{input: "Name\u0080With\u009fC1Controls", want: "Name With C1Controls"},
		{input: "   Spaces Trimmed   ", want: "Spaces Trimmed"},
	}

	for _, tt := range tests {
		got := sanitizeText(tt.input)
		if got != tt.want {
			t.Errorf("sanitizeText(%q) = %q; want %q", tt.input, got, tt.want)
		}
	}
}

func TestLockHeldAndSocketNotReadyRetry(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "sainttorrent-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	lockPath := filepath.Join(tmpDir, "sainttorrent.lock")
	socketPath := filepath.Join(tmpDir, "sainttorrent.sock")

	lockFile, lockErr := acquireLock(lockPath)
	if lockErr != nil {
		t.Fatalf("failed to acquire lock: %v", lockErr)
	}
	defer lockFile.Close()

	// Simulate a primary instance that holds the lock but has not yet bound its
	// socket. The listener comes up only once the dialer has observed the
	// not-ready window, so the not-ready -> ready transition is deterministic
	// rather than a race between two independent sleep timers (the old design
	// gave the dialer only ~200ms to catch a listener that appeared at ~100ms,
	// which flaked under load).
	startListener := make(chan struct{})
	listenResult := make(chan error, 1)
	go func() {
		<-startListener
		ln, err := net.Listen("unix", socketPath)
		if err != nil {
			listenResult <- err
			return
		}
		defer ln.Close()
		listenResult <- nil
		if conn, err := ln.Accept(); err == nil {
			conn.Close()
		}
	}()

	// The first dial must fail: the lock is held but the socket is not ready.
	if c, err := net.Dial("unix", socketPath); err == nil {
		c.Close()
		t.Fatal("expected initial dial to fail while socket is not ready")
	}

	// Release the not-ready window and wait for the socket to bind.
	close(startListener)
	if err := <-listenResult; err != nil {
		t.Fatalf("failed to bind socket: %v", err)
	}

	// The secondary retries until the socket accepts the connection. A generous
	// budget keeps this robust under load; once the socket is bound the very
	// first attempt normally succeeds.
	var conn net.Conn
	var connErr error
	for retry := 0; retry < 100; retry++ {
		conn, connErr = net.Dial("unix", socketPath)
		if connErr == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if connErr != nil {
		t.Errorf("expected secondary to eventually connect to the socket, but failed: %v", connErr)
	} else {
		conn.Close()
	}
}

func TestForwardingWithConfirmFalse(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	m := initialModel(mgr, ".", "", nil)

	msg := addTorrentMsg{
		msg: socketMessage{
			Items:   []string{"magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestImmediate"},
			Confirm: false,
		},
	}
	m = updateAndRun(t, m, msg)

	if m.viewMode != viewList {
		t.Errorf("expected viewMode to remain viewList, got %v", m.viewMode)
	}

	sess := mgr.GetSession("542e85596f7a0dd05eefdb78b0ac1736496f8626")
	if sess == nil {
		t.Error("expected session to be added without confirmation")
	}
}

func TestWriteConfigSubprocess(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "sainttorrent-config-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	outputPath := filepath.Join(tmpDir, "config.json")

	if os.Getenv("BE_CRASH_TEST") == "1" {
		out := os.Getenv("BE_CRASH_TEST_OUTPUT")
		os.Args = []string{"sainttorrent", "--write-config", out}
		main()
		return
	}

	// Spawn subprocess
	cmd := exec.Command(os.Args[0], "-test.run=TestWriteConfigSubprocess")
	cmd.Env = append(os.Environ(), "BE_CRASH_TEST=1", "BE_CRASH_TEST_OUTPUT="+outputPath, "SAINTTORRENT_IPC_DIR="+tmpDir)
	err = cmd.Run()
	if err != nil {
		t.Fatalf("Subprocess failed: %v", err)
	}

	data, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("Failed to read output config: %v", err)
	}

	var cfg struct {
		BinaryPath           string   `json:"binaryPath"`
		SocketPath           string   `json:"socketPath"`
		DefaultDownloadDir   string   `json:"defaultDownloadDir"`
		FallbackDownloadDirs []string `json:"fallbackDownloadDirs"`
		TerminalApp          string   `json:"terminalApp"`
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("Failed to unmarshal output config: %v", err)
	}

	if cfg.SocketPath == "" || cfg.DefaultDownloadDir == "" {
		t.Errorf("Config values empty: %+v", cfg)
	}

	if cfg.TerminalApp != "Terminal" {
		t.Errorf("Expected default terminalApp %q, got %q", "Terminal", cfg.TerminalApp)
	}
	if cfg.FallbackDownloadDirs == nil || len(cfg.FallbackDownloadDirs) != 0 {
		t.Errorf("Expected empty fallbackDownloadDirs, got %v", cfg.FallbackDownloadDirs)
	}
}

func TestHandleSocketConnection(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	// Run tea.Program in background to process messages sent via p.Send
	var discard io.Writer = os.NewFile(0, os.DevNull)
	if f, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0); err == nil {
		discard = f
		defer f.Close()
	}
	p := tea.NewProgram(initialModel(mgr, ".", "", nil), tea.WithInput(nil), tea.WithOutput(discard))
	programMu.Lock()
	teaProgram = p
	programMu.Unlock()
	defer func() {
		programMu.Lock()
		teaProgram = nil
		programMu.Unlock()
	}()
	go func() {
		_, _ = p.Run()
	}()
	defer p.Quit()

	var handlersWG sync.WaitGroup
	handlersWG.Add(1)
	shutdownChan := make(chan struct{})

	go func() {
		handleSocketConnection(serverConn, shutdownChan, mgr, &handlersWG, terminalIdentity{
			TTY:     "/dev/ttys042",
			Program: "Apple_Terminal",
			Title:   terminalWindowTitle,
		}, false, downloadPathOptions{primary: "."})
	}()

	msg := socketMessage{
		Items:   []string{"magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestMortalKombat"},
		Confirm: true,
	}
	data, _ := json.Marshal(msg)
	_, _ = clientConn.Write(append(data, '\n'))

	buf := make([]byte, 1024)
	n, err := clientConn.Read(buf)
	if err != nil {
		t.Fatalf("failed to read response: %v", err)
	}

	var resp socketResponse
	if err := json.Unmarshal(buf[:n], &resp); err != nil {
		t.Fatalf("failed to unmarshal response: %v", err)
	}

	// TUI processes this successfully, so we expect status == "ok"
	if resp.Status != "ok" {
		t.Errorf("expected status=ok, got status=%s message=%s", resp.Status, resp.Message)
	}
	if resp.TerminalTTY != "/dev/ttys042" ||
		resp.TerminalProgram != "Apple_Terminal" ||
		resp.TerminalTitle != terminalWindowTitle {
		t.Errorf("unexpected terminal identity in response: %+v", resp)
	}
}

func TestHandleSocketConnectionHeadlessNoConfirm(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	programMu.Lock()
	teaProgram = nil
	programMu.Unlock()

	var handlersWG sync.WaitGroup
	handlersWG.Add(1)
	shutdownChan := make(chan struct{})

	go func() {
		handleSocketConnection(serverConn, shutdownChan, mgr, &handlersWG, terminalIdentity{}, true, downloadPathOptions{primary: "."})
	}()

	const infoHash = "542e85596f7a0dd05eefdb78b0ac1736496f8626"
	msg := socketMessage{
		Items:       []string{"magnet:?xt=urn:btih:" + infoHash + "&dn=HeadlessNoConfirm"},
		Confirm:     false,
		DownloadDir: t.TempDir(),
	}
	data, _ := json.Marshal(msg)
	_, _ = clientConn.Write(append(data, '\n'))

	buf := make([]byte, 1024)
	n, err := clientConn.Read(buf)
	if err != nil {
		t.Fatalf("failed to read response: %v", err)
	}

	var resp socketResponse
	if err := json.Unmarshal(buf[:n], &resp); err != nil {
		t.Fatalf("failed to unmarshal response: %v", err)
	}
	if resp.Status != "ok" {
		t.Fatalf("expected status=ok, got status=%s message=%s", resp.Status, resp.Message)
	}
	if mgr.GetSession(infoHash) == nil {
		t.Fatal("expected headless socket handler to add torrent immediately")
	}

	handlersWG.Wait()
}

func TestSocketLimitsAndMalformed(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	p := tea.NewProgram(initialModel(mgr, ".", "", nil), tea.WithInput(nil), tea.WithOutput(io.Discard))
	programMu.Lock()
	teaProgram = p
	programMu.Unlock()
	defer func() {
		programMu.Lock()
		teaProgram = nil
		programMu.Unlock()
	}()
	go func() { _, _ = p.Run() }()
	defer p.Quit()

	// 1. Frame too large
	serverConn1, clientConn1 := net.Pipe()
	var handlersWG sync.WaitGroup
	handlersWG.Add(1)
	shutdownChan := make(chan struct{})

	go func() {
		handleSocketConnection(serverConn1, shutdownChan, mgr, &handlersWG, terminalIdentity{}, false, downloadPathOptions{primary: "."})
	}()

	largeData := make([]byte, 70000)
	for i := range largeData {
		largeData[i] = 'a'
	}

	go func() {
		_, _ = clientConn1.Write(largeData)
	}()

	buf := make([]byte, 1024)
	n, err := clientConn1.Read(buf)
	if err != nil {
		t.Fatalf("failed to read response: %v", err)
	}
	var resp socketResponse
	if err := json.Unmarshal(buf[:n], &resp); err != nil {
		t.Fatalf("failed to unmarshal response: %v", err)
	}
	if resp.Status != "error" || !strings.Contains(resp.Message, "too large") {
		t.Errorf("expected frame too large error, got %s: %s", resp.Status, resp.Message)
	}
	clientConn1.Close()
	serverConn1.Close()
	handlersWG.Wait()

	// 2. EOF before \n
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create malformed-frame listener: %v", err)
	}
	defer listener.Close()

	handlersWG.Add(1)
	go func() {
		serverConn2, acceptErr := listener.Accept()
		if acceptErr != nil {
			handlersWG.Done()
			return
		}
		handleSocketConnection(serverConn2, shutdownChan, mgr, &handlersWG, terminalIdentity{}, false, downloadPathOptions{primary: "."})
	}()

	rawClientConn2, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial malformed-frame listener: %v", err)
	}
	clientConn2 := rawClientConn2.(*net.TCPConn)
	defer clientConn2.Close()

	if _, err := clientConn2.Write([]byte(`{"items":["test"]}`)); err != nil {
		t.Fatalf("failed to write malformed frame: %v", err)
	}
	if err := clientConn2.CloseWrite(); err != nil {
		t.Fatalf("failed to half-close malformed frame connection: %v", err)
	}
	if err := clientConn2.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("failed to set malformed-frame read deadline: %v", err)
	}
	n, err = clientConn2.Read(buf)
	if err != nil {
		t.Fatalf("failed to read malformed-frame response: %v", err)
	}
	var resp2 socketResponse
	if err := json.Unmarshal(buf[:n], &resp2); err != nil {
		t.Fatalf("failed to unmarshal malformed-frame response: %v", err)
	}
	if resp2.Status != "error" || !strings.Contains(resp2.Message, "EOF") {
		t.Errorf("expected EOF framing error, got %s: %s", resp2.Status, resp2.Message)
	}
	handlersWG.Wait()
}

func TestSocketPartialFailures(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	p := tea.NewProgram(initialModel(mgr, ".", "", nil), tea.WithInput(nil), tea.WithOutput(io.Discard))
	programMu.Lock()
	teaProgram = p
	programMu.Unlock()
	defer func() {
		programMu.Lock()
		teaProgram = nil
		programMu.Unlock()
	}()
	go func() { _, _ = p.Run() }()
	defer p.Quit()

	serverConn, clientConn := net.Pipe()
	var handlersWG sync.WaitGroup
	handlersWG.Add(1)
	shutdownChan := make(chan struct{})

	go func() {
		handleSocketConnection(serverConn, shutdownChan, mgr, &handlersWG, terminalIdentity{}, false, downloadPathOptions{primary: "."})
	}()

	msg := socketMessage{
		Items:   []string{"magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=ValidMagnet", ""},
		Confirm: false,
	}
	data, _ := json.Marshal(msg)
	go func() {
		_, _ = clientConn.Write(append(data, '\n'))
	}()

	buf := make([]byte, 1024)
	n, err := clientConn.Read(buf)
	if err != nil {
		t.Fatalf("failed to read response: %v", err)
	}

	var resp socketResponse
	if err := json.Unmarshal(buf[:n], &resp); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if resp.Status != "error" {
		t.Errorf("expected status=error due to partial failure, got status=%s message=%s", resp.Status, resp.Message)
	}

	// The socket is answered once the items validate; the add follows.
	deadline := time.Now().Add(5 * time.Second)
	for mgr.GetSession("542e85596f7a0dd05eefdb78b0ac1736496f8626") == nil {
		if time.Now().After(deadline) {
			t.Fatal("expected valid torrent session to be created despite partial failure in batch")
		}
		time.Sleep(10 * time.Millisecond)
	}

	serverConn.Close()
	clientConn.Close()
	handlersWG.Wait()
}

func TestSocketShutdownUnblocksRead(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	p := tea.NewProgram(initialModel(mgr, ".", "", nil), tea.WithInput(nil), tea.WithOutput(io.Discard))
	programMu.Lock()
	teaProgram = p
	programMu.Unlock()
	defer func() {
		programMu.Lock()
		teaProgram = nil
		programMu.Unlock()
	}()
	go func() { _, _ = p.Run() }()
	defer p.Quit()

	registerConn(serverConn)

	var handlersWG sync.WaitGroup
	handlersWG.Add(1)
	shutdownChan := make(chan struct{})

	handlerDone := make(chan struct{})
	go func() {
		handleSocketConnection(serverConn, shutdownChan, mgr, &handlersWG, terminalIdentity{}, false, downloadPathOptions{primary: "."})
		close(handlerDone)
	}()

	closeActiveConns()

	select {
	case <-handlerDone:
		// Success
	case <-time.After(1 * time.Second):
		t.Error("timed out waiting for socket handler to exit after closeActiveConns")
	}
	handlersWG.Wait()
}

func TestCustomConfigSingleInstance(t *testing.T) {
	if os.Getenv("BE_SINGLE_INSTANCE_PRIMARY") == "1" {
		configDir := os.Getenv("PRIMARY_CONFIG_DIR")
		opts := parseCLIArgs([]string{"-c", configDir})
		if opts.configDir != configDir {
			os.Exit(6)
		}

		ipcDir, err := resolveIPCDir()
		if err != nil {
			os.Exit(1)
		}
		lockPath := filepath.Join(ipcDir, "sainttorrent.lock")
		socketPath := filepath.Join(ipcDir, "sainttorrent.sock")

		lockFile, err := acquireLock(lockPath)
		if err != nil {
			os.Exit(2)
		}
		defer lockFile.Close()

		_ = os.Remove(socketPath)
		listener, err := net.Listen("unix", socketPath)
		if err != nil {
			os.Exit(3)
		}
		defer listener.Close()

		if readyPath := os.Getenv("PRIMARY_READY_FILE"); readyPath != "" {
			if err := os.WriteFile(readyPath, []byte("ready"), 0644); err != nil {
				os.Exit(5)
			}
		}

		// Accept one connection, read the payload, write it to the output file, and respond "ok"
		conn, err := listener.Accept()
		if err != nil {
			os.Exit(4)
		}
		defer conn.Close()

		var payload []byte
		buf := make([]byte, 1)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				break
			}
			if n > 0 {
				if buf[0] == '\n' {
					break
				}
				payload = append(payload, buf[0])
			}
		}

		outPath := os.Getenv("PRIMARY_OUT_FILE")
		_ = os.WriteFile(outPath, payload, 0644)

		resp := socketResponse{Status: "ok", Message: "handled"}
		respBytes, _ := json.Marshal(resp)
		_ = writeFrame(conn, respBytes)
		_ = conn.Close()
		_ = listener.Close()
		_ = lockFile.Close()
		os.Exit(0)
	}

	if os.Getenv("BE_SINGLE_INSTANCE_SECONDARY") == "1" {
		configDir := os.Getenv("SECONDARY_CONFIG_DIR")
		magnetURL := os.Getenv("SECONDARY_MAGNET")
		os.Args = []string{"sainttorrent", "-c", configDir, magnetURL}
		main()
		return
	}

	tmpDir, err := os.MkdirTemp("", "ipc-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ipcDir := filepath.Join(tmpDir, "ipc")
	dir1 := filepath.Join(tmpDir, "config1")
	dir2 := filepath.Join(tmpDir, "config2")
	_ = os.MkdirAll(ipcDir, 0700)
	_ = os.MkdirAll(dir1, 0700)
	_ = os.MkdirAll(dir2, 0700)

	readyFile := filepath.Join(tmpDir, "primary.ready")
	outFile := filepath.Join(tmpDir, "received.json")

	// 1. Start primary process and wait deterministically until it holds the
	// lock and has bound the IPC socket. A fixed sleep races with cold -race
	// binary startup on Windows, letting the secondary win the lock and launch
	// the full app until the test timeout fires.
	var primaryOut bytes.Buffer
	cmdPrimary := exec.Command(os.Args[0], "-test.run=^TestCustomConfigSingleInstance$")
	cmdPrimary.Env = append(os.Environ(),
		"BE_SINGLE_INSTANCE_PRIMARY=1",
		"SAINTTORRENT_IPC_DIR="+ipcDir,
		"PRIMARY_CONFIG_DIR="+dir1,
		"PRIMARY_READY_FILE="+readyFile,
		"PRIMARY_OUT_FILE="+outFile,
	)
	cmdPrimary.Stdout = &primaryOut
	cmdPrimary.Stderr = &primaryOut
	if err := cmdPrimary.Start(); err != nil {
		t.Fatalf("failed to start primary: %v", err)
	}
	var primaryErr error
	primaryFinished := make(chan struct{})
	go func() {
		primaryErr = cmdPrimary.Wait()
		close(primaryFinished)
	}()
	defer func() {
		select {
		case <-primaryFinished:
		default:
			_ = cmdPrimary.Process.Kill()
			<-primaryFinished
		}
	}()

	readyDeadline := time.NewTimer(30 * time.Second)
	defer readyDeadline.Stop()
	readyTicker := time.NewTicker(10 * time.Millisecond)
	defer readyTicker.Stop()
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		select {
		case <-primaryFinished:
			t.Fatalf("primary process exited before becoming ready: %v. Output:\n%s", primaryErr, primaryOut.String())
		case <-readyDeadline.C:
			t.Fatalf("timed out waiting for primary process to acquire lock and bind IPC socket")
		case <-readyTicker.C:
		}
	}

	// 2. Start secondary process running the actual main()!
	// It should fail to lock, connect to the socket, forward the item, get "ok", and exit 0.
	secCtx, secCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer secCancel()
	cmdSecondary := exec.CommandContext(secCtx, os.Args[0], "-test.run=^TestCustomConfigSingleInstance$")
	cmdSecondary.Env = append(os.Environ(),
		"BE_SINGLE_INSTANCE_SECONDARY=1",
		"SAINTTORRENT_IPC_DIR="+ipcDir,
		"SECONDARY_CONFIG_DIR="+dir2,
		"SECONDARY_MAGNET=magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=ForwardedTest",
	)

	out, err := cmdSecondary.CombinedOutput()
	if err != nil {
		t.Fatalf("secondary process failed: %v. Output:\n%s", err, string(out))
	}

	select {
	case <-primaryFinished:
		if primaryErr != nil {
			t.Fatalf("primary process failed: %v. Output:\n%s", primaryErr, primaryOut.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for primary process to exit after handling request")
	}

	var data []byte
	for i := 0; i < 20; i++ {
		data, err = os.ReadFile(outFile)
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("failed to read forwarded data file: %v", err)
	}

	var msg socketMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		t.Fatalf("failed to unmarshal forwarded data: %v", err)
	}

	if len(msg.Items) != 1 || msg.Items[0] != "magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=ForwardedTest" {
		t.Errorf("unexpected forwarded items: %+v", msg.Items)
	}
}

func TestForwardedDownloadDir(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	defaultDir := t.TempDir()
	customDir := t.TempDir()
	m := initialModel(mgr, defaultDir, "", nil)
	msg := addTorrentMsg{
		msg: socketMessage{
			Items:       []string{"magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestMortalKombat"},
			Confirm:     true,
			DownloadDir: customDir,
		},
	}
	mUpdated, _ := m.Update(msg)
	m = mUpdated.(model)

	if len(m.pendingItems) != 1 {
		t.Fatalf("expected 1 pending item, got %d", len(m.pendingItems))
	}
	if m.pendingItems[0].downloadDir != customDir {
		t.Errorf("expected downloadDir to be %s, got %s", customDir, m.pendingItems[0].downloadDir)
	}

	// Test case where Confirm is false (added immediately)
	immediateDir := t.TempDir()
	msgNoConfirm := addTorrentMsg{
		msg: socketMessage{
			Items:       []string{"magnet:?xt=urn:btih:642e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestNoConfirm"},
			Confirm:     false,
			DownloadDir: immediateDir,
		},
	}
	m = updateAndRun(t, m, msgNoConfirm)

	sess := mgr.GetSession("642e85596f7a0dd05eefdb78b0ac1736496f8626")
	if sess == nil {
		t.Fatalf("expected session to be added")
	}
	gotDir := sess.DownloadDir()
	expectedImmediateDir, err := filepath.Abs(immediateDir)
	if err != nil {
		expectedImmediateDir = "/custom/dir/immediate"
	}
	if gotDir != expectedImmediateDir {
		t.Errorf("expected session download dir to be %s, got %s", expectedImmediateDir, gotDir)
	}
}

func TestConfirmedForwardDoesNotProbePathsOnTUIEventLoop(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	root := t.TempDir()
	blockingFile := filepath.Join(root, "not-a-directory")
	if err := os.WriteFile(blockingFile, []byte("blocked"), 0644); err != nil {
		t.Fatal(err)
	}
	primary := filepath.Join(blockingFile, "primary")
	fallback := filepath.Join(root, "fallback")
	m := initialModel(mgr, t.TempDir(), "", nil)

	updated, _ := m.Update(addTorrentMsg{msg: socketMessage{
		Items:                []string{"magnet:?xt=urn:btih:742e85596f7a0dd05eefdb78b0ac1736496f8626&dn=NoUIProbe"},
		Confirm:              true,
		DownloadDir:          primary,
		FallbackDownloadDirs: []string{fallback},
	}})
	m = updated.(model)

	if len(m.pendingItems) != 1 {
		t.Fatalf("pending items = %d, want 1", len(m.pendingItems))
	}
	if got := m.pendingItems[0].downloadDir; got != primary {
		t.Fatalf("displayed directory = %q, want preferred %q", got, primary)
	}
	if _, err := os.Stat(fallback); !os.IsNotExist(err) {
		t.Fatalf("confirmation handling touched fallback path: %v", err)
	}
}

func TestRelativeTorrentPathNormalization(t *testing.T) {
	files := []string{"magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626", "some/relative/path.torrent"}

	normalized, err := normalizeForwardedItems(files)
	if err != nil {
		t.Fatalf("normalizeForwardedItems: %v", err)
	}

	if normalized[0] != files[0] {
		t.Errorf("magnet link should not be changed, got %s", normalized[0])
	}
	if !filepath.IsAbs(normalized[1]) {
		t.Errorf("relative path should be normalized to absolute, got %s", normalized[1])
	}
	expectedAbs, _ := filepath.Abs("some/relative/path.torrent")
	if normalized[1] != expectedAbs {
		t.Errorf("expected %s, got %s", expectedAbs, normalized[1])
	}
}

// The magnet launcher forwards whatever a page links to. An opaque
// "magnet:x/../.." URL must never be cleaned into an absolute path such as
// /dev/zero (which the primary would then read on its event loop).
func TestNormalizeForwardedItemsNeverTurnsURLsIntoPaths(t *testing.T) {
	for _, item := range []string{
		"magnet:x/../../../../../../../../../../../../dev/zero",
		"MAGNET:x/../../../../dev/zero",
		"magnet:/../../dev/zero",
		"magnet:",
		"http://evil.example/x.torrent",
		"file:///dev/zero",
		"x-evil:../../../../dev/zero",
	} {
		got, err := normalizeForwardedItems([]string{item})
		if err == nil || got != nil {
			t.Fatalf("normalizeForwardedItems(%q) = %q, %v; want rejection", item, got, err)
		}
	}

	const hash = "542e85596f7a0dd05eefdb78b0ac1736496f8626"
	got, err := normalizeForwardedItems([]string{"MAGNET:?xt=urn:btih:" + hash, `C:\x.torrent`, "./has:colon.torrent"})
	if err != nil {
		t.Fatalf("normalizeForwardedItems: %v", err)
	}
	if got[0] != "magnet:?xt=urn:btih:"+hash {
		t.Fatalf("magnet scheme not canonicalized: %q", got[0])
	}
	for _, p := range got[1:] {
		if !filepath.IsAbs(p) {
			t.Fatalf("path %q was not made absolute", p)
		}
	}
}

func TestCanonicalItem(t *testing.T) {
	cases := []struct {
		item      string
		canonical string
		magnet    bool
		ok        bool
	}{
		{"magnet:?xt=urn:btih:x", "magnet:?xt=urn:btih:x", true, true},
		{"Magnet:?xt=urn:btih:x", "magnet:?xt=urn:btih:x", true, true},
		{"magnet:x/../dev/zero", "", false, false},
		{"magnet:", "", false, false},
		{"https://example.com/a.torrent", "", false, false},
		{"/abs/path:with-colon.torrent", "/abs/path:with-colon.torrent", false, true},
		{"relative/a.torrent", "relative/a.torrent", false, true},
		{`C:\Users\me\a.torrent`, `C:\Users\me\a.torrent`, false, true},
		{"c:/a.torrent", "c:/a.torrent", false, true},
		{"1ab:c.torrent", "1ab:c.torrent", false, true},
	}
	for _, tc := range cases {
		canonical, magnet, err := canonicalItem(tc.item)
		if (err == nil) != tc.ok || canonical != tc.canonical || magnet != tc.magnet {
			t.Errorf("canonicalItem(%q) = %q, %v, %v; want %q, %v, ok=%v", tc.item, canonical, magnet, err, tc.canonical, tc.magnet, tc.ok)
		}
	}
}

// A forwarded or typed path is read on the TUI event loop, so parseItem must
// refuse devices and oversized files instead of reading them whole.
func TestParseItemBoundsTorrentFileReads(t *testing.T) {
	if _, _, err := parseItem("magnet:x/../../../../../../dev/zero"); err == nil || !strings.Contains(err.Error(), "invalid magnet link") {
		t.Fatalf("opaque magnet: err = %v; want invalid magnet link", err)
	}

	big := filepath.Join(t.TempDir(), "big.torrent")
	f, err := os.Create(big)
	if err != nil {
		t.Fatal(err)
	}
	// The same bound as the manager's (torrent.MaxFileSize).
	if err := f.Truncate(torrent.MaxFileSize + 1); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()
	if _, _, err := parseItem(big); err == nil || !strings.Contains(err.Error(), "larger than the maximum") {
		t.Fatalf("oversized file: err = %v; want larger than the maximum", err)
	}

	if _, _, err := parseItem(t.TempDir()); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("directory: err = %v; want not a regular file", err)
	}
}

// Canonicalizing inside addTorrentWithDownloadPaths lets an upper-case magnet
// scheme through to the manager, whose parser requires "magnet:?".
func TestAddTorrentAcceptsUpperCaseMagnetScheme(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()
	sess, err := addTorrentWithDownloadPaths(mgr, "MAGNET:?xt=urn:btih:642e85596f7a0dd05eefdb78b0ac1736496f8626&dn=Upper", downloadPathOptions{primary: t.TempDir()})
	if err != nil {
		t.Fatalf("addTorrentWithDownloadPaths: %v", err)
	}
	if sess == nil || mgr.GetSession("642e85596f7a0dd05eefdb78b0ac1736496f8626") == nil {
		t.Fatal("magnet session was not added")
	}
}

func TestCompletedQueueReset(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	pending := []pendingItem{
		{
			rawURL:      "magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestMortalKombat",
			displayName: "Test",
			infoHashHex: "542e85596f7a0dd05eefdb78b0ac1736496f8626",
			downloadDir: ".",
		},
	}

	m := initialModel(mgr, ".", "", pending)
	if m.viewMode != viewAddConfirm {
		t.Fatalf("expected viewMode to be viewAddConfirm, got %v", m.viewMode)
	}

	m = updateAndRun(t, m, tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})

	if m.viewMode != viewList {
		t.Errorf("expected viewMode to transition to viewList, got %v", m.viewMode)
	}
	if m.pendingItems != nil {
		t.Errorf("expected pendingItems to be reset to nil, got %v", m.pendingItems)
	}
	if m.pendingIdx != 0 {
		t.Errorf("expected pendingIdx to be reset to 0, got %d", m.pendingIdx)
	}
}

func TestConfirmationAddErrors(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	pending := []pendingItem{
		{
			rawURL:      "invalid_file_path.torrent",
			displayName: "Invalid Torrent",
			infoHashHex: "1234567890abcdef1234567890abcdef12345678",
			downloadDir: ".",
		},
	}

	m := initialModel(mgr, ".", "", pending)

	m = updateAndRun(t, m, tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})

	if m.addConfirmErr == nil {
		t.Fatal("expected addConfirmErr to be set, but got nil")
	}
	if m.viewMode != viewAddConfirm {
		t.Errorf("expected viewMode to remain viewAddConfirm on error, got %v", m.viewMode)
	}
	if m.pendingIdx != 0 {
		t.Errorf("expected pendingIdx to remain 0 on error, got %d", m.pendingIdx)
	}

	renderedView := m.View()
	if !strings.Contains(renderedView, "Error adding torrent") {
		t.Errorf("expected view to contain error message, got:\n%s", renderedView)
	}

	mUpdated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	m = mUpdated.(model)

	if m.addConfirmErr != nil {
		t.Errorf("expected addConfirmErr to be cleared, got %v", m.addConfirmErr)
	}
	if m.viewMode != viewList {
		t.Errorf("expected viewMode to transition to viewList, got %v", m.viewMode)
	}
}

func TestPausedDuplicateResumption(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()

	sess, err := mgr.AddMagnet("magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestDuplicate", ".")
	if err != nil {
		t.Fatalf("failed to add session: %v", err)
	}
	sess.Pause()

	if !sess.IsPaused() {
		t.Fatal("expected session to be paused")
	}

	pending := []pendingItem{
		{
			rawURL:      "magnet:?xt=urn:btih:542e85596f7a0dd05eefdb78b0ac1736496f8626&dn=TestDuplicate",
			displayName: "TestDuplicate",
			infoHashHex: "542e85596f7a0dd05eefdb78b0ac1736496f8626",
			downloadDir: ".",
			isDuplicate: true,
		},
	}

	m := initialModel(mgr, ".", "", pending)

	mUpdated, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("y")})
	_ = mUpdated.(model)

	if sess.IsPaused() {
		t.Error("expected duplicate session to be resumed, but it is still paused")
	}
}

func TestLockErrors(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lock-err-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	lockPath := filepath.Join(tmpDir, "sainttorrent.lock")
	lockFile1, err := acquireLock(lockPath)
	if err != nil {
		t.Fatalf("failed to acquire lock 1: %v", err)
	}
	defer lockFile1.Close()

	_, err2 := acquireLock(lockPath)
	if err2 == nil {
		t.Fatal("expected lock contention error, got nil")
	}
	if !errors.Is(err2, errLockContention) {
		t.Errorf("expected errors.Is(err, errLockContention) to be true, got %v", err2)
	}

	badLockPath := filepath.Join(tmpDir, "non_existent_dir", "sainttorrent.lock")
	_, err3 := acquireLock(badLockPath)
	if err3 == nil {
		t.Fatal("expected lock error on invalid path, got nil")
	}
	if errors.Is(err3, errLockContention) {
		t.Error("expected fatal error to not be errLockContention")
	}
}

// TestParseCLIArgsStartPaused: --start-paused restores every torrent paused
// after a crash loop; it is off by default and listed in --help.
func TestParseCLIArgsStartPaused(t *testing.T) {
	if parseCLIArgs(nil).startPaused {
		t.Fatal("startPaused set by default")
	}
	opts := parseCLIArgs([]string{"--start-paused", "-d", "/tmp/x"})
	if !opts.startPaused || opts.err != nil || opts.downloadDir != "/tmp/x" {
		t.Fatalf("parseCLIArgs(--start-paused) = %+v, want startPaused and the other flags intact", opts)
	}
	if !strings.Contains(usageText(), "--start-paused") {
		t.Fatal("usage text does not list --start-paused")
	}
}

// TestParseCLIArgsHTTPAllowHost: --http-allow-host is repeatable, and a value
// that is not a bare host name is refused at startup rather than never
// matching a request.
func TestParseCLIArgsHTTPAllowHost(t *testing.T) {
	opts := parseCLIArgs([]string{"--http-addr", "0.0.0.0:16666", "--http-allow-remote",
		"--http-allow-host", "nas.lan", "--http-allow-host", "sainttorrent"})
	if opts.err != nil || !slices.Equal(opts.httpAllowHosts, []string{"nas.lan", "sainttorrent"}) || !opts.httpAllowRemote {
		t.Fatalf("parseCLIArgs = %+v (err %v), want both allowed hosts", opts.httpAllowHosts, opts.err)
	}
	for _, args := range [][]string{
		{"--http-allow-host"},
		{"--http-allow-host", "http://nas.lan:16666"},
		{"--http-allow-host", "*.lan"},
	} {
		if opts := parseCLIArgs(args); opts.err == nil {
			t.Fatalf("parseCLIArgs(%q) accepted it", args)
		}
	}
	if !strings.Contains(usageText(), "--http-allow-host") {
		t.Fatal("usage text does not list --http-allow-host")
	}
}

// TestDeleteKeepingCrossSeedFilesIsNotAnError: a removal that kept files a
// cross-seed still uses went through, so the TUI shows it as a note and
// returns to the list instead of showing a deletion error.
func TestDeleteKeepingCrossSeedFilesIsNotAnError(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	defer mgr.Close()
	m := initialModel(mgr, ".", "", nil)
	const infoHashHex = "642e85596f7a0dd05eefdb78b0ac1736496f8626"
	m.viewMode = viewDeleteConfirm
	m.deleteTargetHash = infoHashHex
	m.deleteInProgress = true

	updated, _ := m.Update(deleteFinishedMsg{
		infoHashHex: infoHashHex,
		err:         &downloader.FilesKeptError{Kept: 1, Example: "shared.bin"},
	})
	m = updated.(model)
	if m.deleteErr != nil || m.viewMode != viewList || m.deleteInProgress {
		t.Fatalf("after a removal that kept files: deleteErr=%v view=%v inProgress=%v, want the list and no error", m.deleteErr, m.viewMode, m.deleteInProgress)
	}
	if !strings.Contains(m.flash, "kept 1 file(s)") {
		t.Fatalf("flash %q does not mention the kept file", m.flash)
	}

	// A real failure still stops on the error.
	m.viewMode = viewDeleteConfirm
	m.deleteInProgress = true
	updated, _ = m.Update(deleteFinishedMsg{infoHashHex: infoHashHex, err: errors.New("disk on fire")})
	m = updated.(model)
	if m.deleteErr == nil || m.viewMode != viewDeleteConfirm {
		t.Fatalf("after a failed removal: deleteErr=%v view=%v, want the error shown", m.deleteErr, m.viewMode)
	}
}
