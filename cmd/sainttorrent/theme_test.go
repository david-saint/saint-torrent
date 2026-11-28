package main

import (
	"os"
	"runtime"
	"testing"

	"sainttorrent/pkg/downloader"
)

func TestNextThemeCycles(t *testing.T) {
	if got := nextTheme(draculaTheme); got != monoTheme {
		t.Errorf("nextTheme(dracula)=%s want mono", got.name)
	}
	if got := nextTheme(monoTheme); got != blueprintTheme {
		t.Errorf("nextTheme(mono)=%s want blueprint", got.name)
	}
	if got := nextTheme(blueprintTheme); got != sumiTheme {
		t.Errorf("nextTheme(blueprint)=%s want sumi", got.name)
	}
	if got := nextTheme(sumiTheme); got != draculaTheme {
		t.Errorf("nextTheme(sumi)=%s want dracula", got.name)
	}
}

func TestResolveInitialTheme(t *testing.T) {
	dir := t.TempDir()
	if err := saveUIPrefs(dir, "mono"); err != nil {
		t.Fatalf("saveUIPrefs: %v", err)
	}

	// Invalid flag falls back to default + warns, and does NOT fall through to
	// the persisted preference.
	var warns []string
	if got := resolveInitialTheme("bogus", true, dir, &warns); got != draculaTheme {
		t.Errorf("invalid flag -> %s want dracula", got.name)
	}
	if len(warns) == 0 {
		t.Error("invalid flag should warn")
	}

	// Valid flags win (including new themes).
	for _, tc := range []struct {
		flag string
		want *theme
	}{
		{"mono", monoTheme},
		{"blueprint", blueprintTheme},
		{"sumi", sumiTheme},
		{"  Blueprint ", blueprintTheme},
		{"SUMI", sumiTheme},
	} {
		warns = nil
		if got := resolveInitialTheme(tc.flag, true, dir, &warns); got != tc.want {
			t.Errorf("flag %q -> %s want %s", tc.flag, got.name, tc.want.name)
		}
		if len(warns) != 0 {
			t.Errorf("flag %q unexpected warns: %v", tc.flag, warns)
		}
	}

	// No flag -> valid persisted preference wins, silently.
	for _, want := range []*theme{monoTheme, blueprintTheme, sumiTheme} {
		pdir := t.TempDir()
		if err := saveUIPrefs(pdir, want.name); err != nil {
			t.Fatalf("saveUIPrefs(%s): %v", want.name, err)
		}
		warns = nil
		if got := resolveInitialTheme("", true, pdir, &warns); got != want {
			t.Errorf("persisted %s -> %s", want.name, got.name)
		}
		if len(warns) != 0 {
			t.Errorf("persisted %s unexpected warns: %v", want.name, warns)
		}
	}

	// Persistence disabled -> ignore persisted file, use default.
	warns = nil
	if got := resolveInitialTheme("", false, dir, &warns); got != draculaTheme {
		t.Errorf("no-persist -> %s want dracula", got.name)
	}

	// Missing prefs (first run) -> default, no warning.
	empty := t.TempDir()
	warns = nil
	if got := resolveInitialTheme("", true, empty, &warns); got != draculaTheme {
		t.Errorf("missing -> %s want dracula", got.name)
	}
	if len(warns) != 0 {
		t.Errorf("missing file must not warn: %v", warns)
	}

	// Malformed prefs -> default + warning.
	bad := t.TempDir()
	if err := os.WriteFile(uiPrefsPath(bad), []byte("{not json"), 0600); err != nil {
		t.Fatal(err)
	}
	warns = nil
	if got := resolveInitialTheme("", true, bad, &warns); got != draculaTheme {
		t.Errorf("malformed -> %s want dracula", got.name)
	}
	if len(warns) == 0 {
		t.Error("malformed prefs should warn")
	}
}

func TestLoadUIPrefsMissing(t *testing.T) {
	p, err := loadUIPrefs(t.TempDir())
	if err != nil {
		t.Fatalf("missing file should not error: %v", err)
	}
	if p.Theme != "" {
		t.Errorf("theme=%q want empty", p.Theme)
	}
}

func TestSaveLoadUIPrefsRoundTrip(t *testing.T) {
	dir := t.TempDir()
	if err := saveUIPrefs(dir, "mono"); err != nil {
		t.Fatalf("save: %v", err)
	}
	info, err := os.Stat(uiPrefsPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Errorf("perms=%v want 0600", info.Mode().Perm())
	}
	p, err := loadUIPrefs(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p.Theme != "mono" {
		t.Errorf("theme=%q want mono", p.Theme)
	}
}

func TestCycleThemePersists(t *testing.T) {
	dir := t.TempDir()
	mgr := downloader.NewTorrentManager()
	m := initialModel(mgr, ".", "", nil)
	m.configDir = dir
	m.persistEnabled = true

	wantOrder := []*theme{monoTheme, blueprintTheme, sumiTheme, draculaTheme}
	for _, want := range wantOrder {
		m.cycleTheme()
		if m.theme != want {
			t.Fatalf("theme=%s want %s", m.theme.name, want.name)
		}
		p, err := loadUIPrefs(dir)
		if err != nil {
			t.Fatal(err)
		}
		if p.Theme != want.name {
			t.Errorf("persisted=%q want %q", p.Theme, want.name)
		}
	}
}

func TestCycleThemeNoPersist(t *testing.T) {
	dir := t.TempDir()
	mgr := downloader.NewTorrentManager()
	m := initialModel(mgr, ".", "", nil)
	m.configDir = dir
	m.persistEnabled = false

	m.cycleTheme()
	if _, err := os.Stat(uiPrefsPath(dir)); !os.IsNotExist(err) {
		t.Errorf("ui.json must not be written with persistence off (err=%v)", err)
	}
}
