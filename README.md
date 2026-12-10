# saintTorrent

A beautiful, high-performance BitTorrent client for the terminal, written in Go. saintTorrent utilizes [Bubble Tea](https://github.com/charmbracelet/bubbletea) and [Lip Gloss](https://github.com/charmbracelet/lipgloss) to deliver a gorgeous and feature-rich Terminal User Interface (TUI).

---

## Features

- 🖥️ **Stunning Terminal UI:** Clean layouts, vibrant Dracula-inspired color schemes, and responsive UI elements.
- ⚙️ **Torrent Management:** Add torrents via local `.torrent` file paths or magnet URIs.
- 📊 **Real-time Statistics:** Track download/upload speeds, percent completion, connected peers, and session statistics.
- 🗺️ **Visual Piece Map:** A live, retro piece-map visualizer showing which pieces are completed, downloading, or pending.
- 📂 **Interactive File Explorer:** Browse files inside multi-file torrents and set custom file-level priorities.
- 📺 **Episode Batches:** Download a season in order, a few episodes at a time, pausing after each batch until you start the next (see [Episode batches](#episode-batches)).
- 📶 **DHT Support:** Bootstraps peer discovery via Distributed Hash Tables (DHT) if trackers are unavailable.
- 🛑 **Rate Limiting:** Set global download and upload speed limits directly in the TUI.
- 🔎 **Optional HTTP Stats:** Opt-in JSON stats endpoint for monitoring and headless scripting.

---

## Keyboard Controls

### Dashboard (Torrent List View)
- `q` or `Ctrl+C` - Quit the application and cleanly close all active sessions
- `up`/`down` or `k`/`j` - Navigate the torrent list
- `space` - Pause or resume the selected torrent
- `enter` - Open the detailed view for the selected torrent
- `o` - Open the selected torrent's file/folder location in your file manager (Finder on macOS)
- `a` - Add a new torrent (prompt accepts local filepath or Magnet URI)
- `d` - Set a global download speed limit (in KB/s)
- `u` - Set a global upload speed limit (in KB/s)
- `n` - Start the next batch of the selected torrent's episode plan
- `x` - Delete the selected torrent task (keeps downloaded files)
- `X` - Delete the selected torrent task and its downloaded files

### Torrent Details View
- `esc` - Go back to the Torrent List view
- `space` - Pause or resume the torrent
- `f` - Open the File Explorer for this torrent
- `o` - Open this torrent's file/folder location in your file manager (Finder on macOS)
- `e` - Plan episodes, or edit the torrent's episode plan
- `n` - Start the next batch of the episode plan now
- `w` - Play the next ready episode in your default player
- `c` - Switch the plan between pausing after each batch and keeping going
- `x` - Delete the torrent task (keeps downloaded files)
- `X` - Delete the torrent task and its downloaded files
- `q` or `Ctrl+C` - Quit

### Add Confirmation View
- `y` - Add the torrent and download everything
- `s` - When the torrent looks like a season: open the episode planner (for a magnet link, add it with its episodes planned once its file list arrives)
- `n` - Skip this torrent
- `q` or `Ctrl+C` - Quit

### Episode Planner View
- `enter` - Start the plan (or save it, when editing a torrent's plan)
- `left`/`right` - Smaller or bigger batches
- `p` - Pause after each batch, or keep going
- `space` - Include or leave out the selected episode
- `up`/`down` or `k`/`j` - Select an episode
- `J`/`K` - Move the selected episode down/up
- `esc` - Go back without changing anything

### File Explorer View
- `esc` - Go back to the Torrent Details view
- `up`/`down` or `k`/`j` - Scroll through the file list
- `pgup`/`pgdn` - Page through the file list
- `home`/`end` - Jump to the first/last file
- `space` or `p` - Cycle priority for the selected file (`NORMAL` ➔ `HIGH` ➔ `SKIP`)
- `q` or `Ctrl+C` - Quit

---

## Episode batches

When a `.torrent` holds a season, the add-confirmation screen says so and offers `s`, "In episodes, 3 at a time". The planner lists the episodes in order: files are sorted by their episode tag (`S01E02`, `1x02`, `Episode 2`, `E02`), falling back to natural name order; subtitles that name an episode download with it; samples and release clutter (`.nfo`, `.txt`, …) are left out. Reorder or untick episodes, pick the batch size, and choose whether to pause after each batch or keep going.

While a batch runs, the current episode gets the swarm first and the next one only takes peers the current one cannot use, so the episode you are about to watch finishes first and no bandwidth sits idle. Episodes past the batch are not downloaded. When the batch is done the torrent seeds what it has and waits: press `n` (list or details) for the next batch, `c` to drop the pauses, `w` to play the next ready episode. The plan is saved with the torrent, so it survives a restart.

A magnet link has no file list until its peers send it, so for a magnet whose name looks like a season (`S01`, `Season 2`, `Complete Series`) the confirmation screen offers `s` anyway: the torrent is added and its episodes are planned (3 at a time, pausing after each batch) the moment the file list arrives, before any episode is requested. Change the plan with `e` in its details. A plan drives its episodes' file priorities, so changing one of them in the File Explorer lasts only until the plan next moves on.

---

## Installation

### Prerequisites
- Go 1.26.11 or later (older Go installs with `GOTOOLCHAIN=auto`, the default, fetch it automatically; the floor keeps known standard-library security fixes in every build).

### Build from Source
Clone the repository and build the binary:

```bash
git clone https://github.com/david-saint/saint-torrent.git
cd saint-torrent
go build -o sainttorrent ./cmd/sainttorrent
```

To stamp a version into the binary (reported by `--version`):

```bash
go build -ldflags "-X main.version=v1.0.0" -o sainttorrent ./cmd/sainttorrent
```

---

## Usage

List all available flags or print the version:

```bash
./sainttorrent --help
./sainttorrent --version
./sainttorrent kill             # stop a running instance (or --kill)
```

Start the client with the configured download directory (`~/Downloads` when no
override is configured):

```bash
./sainttorrent
```

Specify a custom download directory:

```bash
./sainttorrent -d /path/to/downloads
```

Add one or more fallback directories in priority order. saintTorrent checks the
preferred directory and then each fallback whenever a torrent is added:

```bash
./sainttorrent -d "/Volumes/SAINT SSD/saintTorrent" \
  --fallback-dir ~/Downloads
```

The selected directory must be creatable and pass a durable write test. On
macOS, an unavailable `/Volumes/<name>` path is never recreated on the internal
disk. If a removable drive is reconnected while saintTorrent is running, new
torrents prefer it again. Existing torrents stay bound to the directory where
they were added; saintTorrent does not split or migrate an active torrent after
a drive disconnects.

The CLI also reads `defaultDownloadDir` and `fallbackDownloadDirs` from
`~/.config/sainttorrent/config.json`. When `--config <path>` is supplied, it
reads `<path>/config.json` instead. Explicit `--dir` and `--fallback-dir` flags
override their corresponding configured values.

If an existing config file is unreadable or malformed, saintTorrent exits
without adding torrents rather than silently reverting to another directory.

Start the client and automatically queue a torrent or magnet link:

```bash
./sainttorrent -d /path/to/downloads "magnet:?xt=urn:btih:..."
# or using a local file:
./sainttorrent -d /path/to/downloads my_awesome_file.torrent
```

saintTorrent listens for inbound peers on TCP/UDP port `51413` by default.
The port is stable across runs so it can be forwarded manually, and the client
also attempts automatic UPnP IGD or NAT-PMP mapping:

```bash
./sainttorrent --port 51413
./sainttorrent --no-nat          # keep the stable port, disable automatic mapping
./sainttorrent --port 0          # explicitly request an ephemeral port
```

Inbound peers connect over TCP. The UDP port carries the DHT, but while the TCP
listener is up saintTorrent refuses inbound uTP connections: peers that try
uTP first (libtorrent, uTorrent, Transmission) reconnect over TCP at once,
which is much faster with saintTorrent's current uTP. When forwarding the port
by hand, forward it for both TCP and UDP.

Without a forwarded or mapped port (shared or campus Wi-Fi, carrier-grade NAT),
saintTorrent can still reach peers that are behind NAT too, through BEP 55
holepunching: when a direct dial to a peer fails, a peer connected to both of
you introduces you, and both sides dial each other over uTP at the same moment.
The inbound uTP that this needs is accepted only from the peer being introduced.
This works through most home and campus NATs, but not through symmetric NATs.
Private torrents do not use it, as with DHT and PEX.

Peer protocol encryption defaults to `prefer`: saintTorrent tries BitTorrent
MSE/PE first and falls back to plaintext when a peer does not support it. Use
`require` to reject plaintext peer connections, or `disable` for plaintext-only
compatibility:

```bash
./sainttorrent --encryption prefer
./sainttorrent --encryption require
./sainttorrent --encryption disable
```

Storage defaults to regular file-backed downloads. For testing or platform
experiments, select another backend:

```bash
./sainttorrent --storage file   # default persistent files
./sainttorrent --storage mmap   # memory-mapped files, unavailable on Windows
./sainttorrent --storage mem    # in-memory content, not persistent
```

Debug logging is off by default. For field troubleshooting, enable structured
JSON-lines logging to a rotating file with either `SAINTTORRENT_LOG` or
`--log`:

```bash
SAINTTORRENT_LOG="$HOME/Library/Logs/sainttorrent/debug.log" ./sainttorrent   # macOS
./sainttorrent --log ~/.cache/sainttorrent/debug.log --log-level debug        # Linux
```

Log levels are `debug`, `info`, `warn`, and `error`. Logs can include local
paths, torrent names, and peer addresses, so keep them in a private per-user
directory rather than a shared one such as `/tmp`. Missing parent directories
are created owner-only (`0700`). On Unix-like systems the log file is
owner-readable only, and saintTorrent refuses to open a log path that is a
symlink, a hard link, or a file owned by another user. Rotation defaults to
10 MiB with 3 backups and can be tuned with `SAINTTORRENT_LOG_MAX_SIZE` (for
example `25mb`) and a positive `SAINTTORRENT_LOG_MAX_BACKUPS`.

To hand the log to a container runtime or the systemd journal instead, log to
a stream with `--log /dev/stderr` or `--log /dev/stdout` (headless mode; in the
TUI it would draw over the screen). A stream is written as is: it is never
rotated, and those two paths are the only symlinks accepted.

The HTTP stats endpoint is off by default. Enable the read-only JSON API with
`--http-addr`:

```bash
./sainttorrent --http-addr 127.0.0.1:16666
./sainttorrent --headless --http-addr 127.0.0.1:16666
curl http://127.0.0.1:16666/stats
curl http://127.0.0.1:16666/healthz
```

`GET /stats` returns a snapshot of manager limits, listener/NAT ports, aggregate
transfer counters, and per-torrent status, peer, piece, and file stats. The
endpoint does not expose mutating controls, but it has no authentication and
reveals torrent names, local paths, and peer addresses, so it only binds to a
loopback address by default. Binding a LAN or wildcard address such as
`0.0.0.0:16666` requires `--http-allow-remote`; the startup line then shows a
warning. The bound address is shown on the startup line in both the TUI and
headless mode.

To resist DNS rebinding, the API answers only requests whose `Host` is an IP
literal, `localhost`, or the host given to `--http-addr` (others get `421`),
and it rejects browser requests from other sites (`Sec-Fetch-Site` of
`cross-site`/`same-site`, or a foreign `Origin`) with `403`. `curl`, scripts,
and a URL typed into the browser are unaffected. At most 64 connections are
served at once.

To reach the API by another name, such as `http://nas.lan:16666` on a wildcard
bind or a container's service name, allow that name with `--http-allow-host`
(repeatable). List only names you control: a page served under an allowed name
can read the API.

```bash
./sainttorrent --headless --http-addr 0.0.0.0:16666 --http-allow-remote \
  --http-allow-host nas.lan --http-allow-host sainttorrent
```

A reverse proxy in front of the API must forward a `Host` of `127.0.0.1` or
`localhost`, or a name allowed with `--http-allow-host`. nginx's default does
(`proxy_pass http://127.0.0.1:16666` sends `Host: 127.0.0.1:16666`). Caddy
and Traefik forward the client's `Host` by default: set
`header_up Host {upstream_hostport}` in Caddy's `reverse_proxy`, or
`passHostHeader: false` on the Traefik service.

In headless mode, forwarded torrent requests that require confirmation are
rejected; use `--no-confirm` when scripting additions into a headless instance.

### macOS Magnet Handler

On macOS you can register saintTorrent as the default handler for `magnet:`
links:

```bash
./register_magnet.sh
```

This builds the CLI, installs a small launcher app to
`~/Applications/saintTorrent.app`, and sets it as the `magnet:` handler. When a
magnet link is opened, the launcher hands it to a running saintTorrent instance
over its IPC socket and focuses the terminal tab waiting for confirmation. If
none is running, it opens a terminal and starts one.

#### Choosing your terminal

The terminal used for that fallback is configurable. Edit
`~/.config/sainttorrent/config.json` (created on first registration) and set
`terminalApp`:

```json
{
  "terminalApp": "iTerm"
}
```

- **`Terminal`** (default), **`iTerm`**, and **`Ghostty`** get first-class focus
  support for a running saintTorrent session. Terminal and iTerm match the
  session by TTY; Ghostty matches saintTorrent's terminal title.
- If no instance is running, Terminal and iTerm are driven directly via
  AppleScript. Other terminals are launched by opening a temporary `.command`
  script with that app. This requires the terminal to support opening `.command`
  documents.

This file is **not** overwritten when you re-run `register_magnet.sh`, so your
choice persists across upgrades.

The CLI and magnet launcher share download-directory defaults from this file.
For example:

```json
{
  "terminalApp": "Terminal",
  "defaultDownloadDir": "/Volumes/SAINT SSD/saintTorrent",
  "fallbackDownloadDirs": ["/Users/your-name/Downloads"]
}
```

`fallbackDownloadDirs` is ordered and may contain more than one path.

### Startup, verification & performance

Resumed torrents appear **instantly** on startup: fast-resume state is loaded
without hashing, and each torrent's downloaded pieces are re-verified in the
background (shown as a **Checking** status that settles to Seeding/Downloading
once confirmed). Unverified pieces are never served to peers or counted toward
seeding until they pass the hash check, so corrupt resume data is still caught
and re-downloaded. DHT bootstrapping and the tracker "stopped" announces on quit
are off the critical path, so start and close stay responsive on a slow network.

To measure startup/close time:

```bash
# Per-phase breakdown, printed after the UI exits (also appended to
# $SAINTTORRENT_TIMING_LOG when that variable is set):
SAINTTORRENT_TIMING=1 ./sainttorrent -d /path/to/downloads

# Headless: run the real startup + shutdown without the TUI and print
# startup_ms / shutdown_ms (scriptable with `time`):
SAINTTORRENT_BENCH=1 ./sainttorrent -d /path/to/downloads

# Deterministic micro-benchmarks (cold restore + shutdown):
go test -bench='BenchmarkColdStartup|BenchmarkShutdown' -benchmem ./pkg/downloader
```

### State, crashes and recovery

saintTorrent keeps its state in `os.UserConfigDir()/sainttorrent`
(`~/.config/sainttorrent` on Linux, `~/Library/Application Support/sainttorrent`
on macOS), or in the directory given to `--config`. saintTorrent creates what it
keeps there private to your user (directories `0700`, files `0600`):

| Path | What it holds |
| --- | --- |
| `session.json` | Every torrent: name, download directory, paused state, file priorities, and any crash quarantine |
| `torrents/` | A cached copy of each `.torrent` (these can carry private-tracker passkeys) |
| `restore-failures.log` | Why a torrent failed to restore, or was not loaded after a crash, at startup: one line per torrent and start |
| `crash/` | One `<time>-<info-hash>-<component>.txt` file per recorded crash (the newest 32 are kept), and `fatal.txt`, where the Go runtime writes fatal errors (rotated to `fatal.txt.1` past 1 MiB) |
| `running` | Present while saintTorrent runs; removed on a clean exit |
| `crash-state.json` | How many runs in a row ended in a crash no torrent was blamed for |

Pass `--no-persist` to keep no state at all: nothing is restored on the next
launch, and no crash handling applies.

When a goroutine working for a torrent panics (a peer connection, a tracker
announce, piece writing or checking, a web seed, restoring it at startup),
saintTorrent records the crash in `crash/` under that torrent's info-hash and
exits with the full trace, rather than carrying on in a state it cannot trust.
On the next launch a leftover `running` file shows that the previous run did
not exit cleanly, and:

- A torrent a crash was recorded for is restored **Paused after crash**
  (quarantined). It is not checked or started, since its data or its peers may
  be what crashed; its error line points at the crash file. Resuming it lifts
  the quarantine. Until then it stays quarantined across restarts.
- A torrent that crashed saintTorrent *while being restored* is not loaded at
  all, since loading it would crash again. It stays in `session.json`, and the
  startup line leads with `Start with --start-paused to load "<name>"`:
  `--start-paused` loads it paused and quarantined. `restore-failures.log`
  names its crash file.
- A crash no torrent is blamed for (the terminal UI, the DHT, a fatal runtime
  error, or the process being killed outright by `SIGKILL`, the OOM killer or
  a power cut) in the first 10 minutes of a run is counted. After two such
  crashes in a row, every torrent is restored paused for that run, and the
  startup line says `saintTorrent stopped unexpectedly twice in a row; all
  torrents were restored paused for this run`. A clean exit, or a run that
  lasted 10 minutes, resets the count. Quitting with `q`, `Ctrl+C` or
  `SIGTERM`, or closing the terminal window (`SIGHUP`), is a clean exit.

Start with `--start-paused` to restore every torrent paused regardless, for
example to get past a crash loop and resume torrents one at a time.

Neither pause is saved: `session.json` keeps each torrent paused or running as
you left it, so the next start restores them as they were (headless too). A
torrent you resume, or pause again yourself, in that run is saved that way. A
crash quarantine is saved until you resume the torrent.

### Trackers and web seeds on your network

Tracker and web seed URLs come from the torrent, so saintTorrent limits which
local services they can reach, as libtorrent does:

- A tracker named by a hostname (`http://tracker.lan:6969/announce`, a
  company tracker, a Tailscale MagicDNS name) may resolve to a LAN,
  carrier-grade NAT or unique-local address, and to loopback when its path
  starts with `/announce` (or `/scrape`). A UDP tracker on loopback must be
  written as `127.0.0.1`, `[::1]` or `localhost`.
- A tracker or web seed written as a literal LAN or loopback address is
  reached as written (a loopback tracker's path must start with `/announce`,
  and a local web seed URL may not carry a query string).
- A web seed named by a hostname must resolve to a public address, and a
  redirect reaches a LAN or loopback address only when both the original URL
  and the redirect name local addresses literally. Link-local addresses
  (including cloud metadata at `169.254.169.254`) are never reached.

---

## Known limitations

- **SHA-1 only (BitTorrent v1).** Pieces and info-hashes are SHA-1. Its
  collision attacks (SHAttered, and BitErrant against BitTorrent) let the author
  of a torrent build two payloads that share piece hashes, so only the person
  who made the torrent can exploit them, not other peers. v2 torrents (BEP 52,
  SHA-256) are not supported.
- **DHT lookups are not private.** A DHT lookup sends the torrent's real
  info-hash to the nodes it queries, so they learn what you are downloading.
- **Peer IDs are linkable within a torrent.** The peer ID starts with
  `-ST0001-`, which identifies the client, and stays the same for every
  connection of a torrent, so peers can link those connections to each other.
  Each torrent gets its own random peer ID.

---

## Project Structure

```text
├── cmd/
│   └── sainttorrent/         # Main entry point and Bubble Tea TUI
│       └── main.go
├── pkg/
│   └── downloader/           # BitTorrent core implementation
│       ├── manager.go        # Torrent session coordinator
│       ├── session.go        # Peer wire, piece picker, file writer
│       ├── ratelimiter.go    # Bandwidth allocation
│       └── *_test.go         # Comprehensive unit/integration tests
├── go.mod                    # Go dependencies
├── LICENSE                   # Apache License 2.0
└── CONTRIBUTING.md           # Guidelines for contributing
```

---

## License

saintTorrent is released under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.

### Startup checking and fast resume

The file and mmap backends restore completed downloads from a durable resume
checkpoint after validating each file's size, modification time, and identity.
On Unix (macOS, Linux, the BSDs) identity is the device and inode; on Windows it
is the volume, file index and change timestamp (FAT and exFAT, which lack one,
are described below). The mmap backend releases its mappings before taking a
checkpoint so the file's timestamps are settled before they are recorded.
Unchanged files need no content reads. Files that changed are rechecked
along with any torrent pieces crossing their boundaries; unaffected files retain
their verified state, and pieces the checkpoint never claimed stay immediately
downloadable instead of queueing behind a hash.

Older state files contain completion hints, so the first launch after upgrading
performs one verification pass before saving the new checkpoint. Interrupted
checks never promote unverified hints, and the cheap hints written while a check
is running replay the previous checkpoint rather than replacing it. Completed,
paused and closing sessions flush the files they wrote and atomically replace
resume state from background persistence work, outside peer and piece locks; a
file nothing has written to since the last checkpoint is never re-flushed.

Two trade-offs are deliberate. On Unix the change timestamp is not part of the
identity, because macOS moves it whenever a file is merely opened (it records
the "last opened" date as an extended attribute), which made every watched video
rehash on the next launch. As in libtorrent and Transmission, a metadata-only
change — opening the file, a `chmod`, a new extended attribute — therefore costs
nothing, but an in-place edit whose author restores the modification time is not
detected until the next full check. On Windows, where opening a file leaves its
change timestamp alone, such a metadata change still hashes the file once on the
next launch. And a file the client is itself writing cannot be compared against its own
previous metadata, so an external in-place edit of an already-completed region of
a file that is still downloading is not detected until the next full check.

FAT and exFAT volumes keep no change timestamp. On Windows, files on them are
identified by volume, file index, size and exact modification time instead,
which is what libtorrent relies on everywhere: they resume without hashing, but
an in-place edit that restores the modification time is not detected there
until the next full check. Any other Windows volume that reports no change timestamp is
not trusted, so its files are rechecked on every launch.

Use `sainttorrent --recheck` to force full hashing of the torrents restored on a
launch, including their unchanged files. Metadata validation is a fast-resume
policy, not a replacement for a full integrity check when silent corruption is
suspected. Checking progress, disk read speed, and ETA appear separately from
network transfer statistics; paused torrents still display their checking status.

Run `go test -run '^$' -bench BenchmarkResumeVerification -benchmem ./pkg/downloader`
to compare completed-torrent startup with a full verification pass. This benchmark
includes verification and completion persistence, unlike `BenchmarkColdStartup`.
Its small fixture is normally cached; use real cold files on the target disk when
measuring physical checking throughput.
