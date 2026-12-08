package downloader

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const fakeYTDLP = `#!/bin/sh
out=""
prev=""
for a in "$@"; do
  [ "$prev" = "-o" ] && out="$a"
  [ "$a" = "--dump-single-json" ] && probe=1
  prev="$a"
done
case "$FAKE_MODE" in
  private) echo "ERROR: [youtube] abc: Private video. Sign in if you've been granted access" >&2; exit 1 ;;
  bot) echo "ERROR: [youtube] abc: Sign in to confirm you're not a bot" >&2; exit 1 ;;
  slow) sleep 5 ;;
esac
if [ -n "$probe" ]; then
  echo '{"title":"Test Song","duration":212.6,"is_live":false,"live_status":"not_live"}'
  exit 0
fi
for p in "  5.0%" " 42.5%" "100.0%"; do echo "YTMP3PROG $p"; done
echo "[ExtractAudio] Destination: x"
f=$(echo "$out" | sed 's/%(ext)s/mp3/')
printf 'mp3' > "$f"
`

func fakeBin(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not available")
	}
	p := filepath.Join(t.TempDir(), "yt-dlp")
	if err := os.WriteFile(p, []byte(fakeYTDLP), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestYTDLPProbeAndConvert(t *testing.T) {
	y := &YTDLP{Bin: fakeBin(t)}
	m, err := y.Probe(context.Background(), "https://www.youtube.com/watch?v=x")
	if err != nil {
		t.Fatal(err)
	}
	if m.Title != "Test Song" || m.DurationSec != 213 || m.IsLive {
		t.Fatalf("unexpected meta %+v", m)
	}

	var got []int
	dir := t.TempDir()
	path, err := y.Convert(context.Background(), "https://www.youtube.com/watch?v=x", 320, dir, func(p int) { got = append(got, p) })
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(dir, "audio.mp3") {
		t.Fatalf("unexpected path %s", path)
	}
	if len(got) != 3 || got[0] != 4 || got[1] != 37 || got[2] != 90 {
		t.Fatalf("progress must be scaled to 0..90, got %v", got)
	}
}

func TestYTDLPErrors(t *testing.T) {
	y := &YTDLP{Bin: fakeBin(t)}
	for mode, want := range map[string]string{
		"private": "video is private",
		"bot":     "YouTube is rate limiting the server, try again later",
	} {
		t.Setenv("FAKE_MODE", mode)
		_, err := y.Probe(context.Background(), "u")
		if ue, ok := errors.AsType[*UserError](err); !ok || ue.Msg != want {
			t.Errorf("mode %s: want %q, got %v", mode, want, err)
		}
	}

	t.Setenv("FAKE_MODE", "slow")
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := y.Convert(ctx, "u", 128, t.TempDir(), nil)
	var ue *UserError
	if !errors.As(err, &ue) || ue.Msg != "processing took too long" {
		t.Fatalf("timeout must be a user error, got %v", err)
	}

	missing := &YTDLP{Bin: filepath.Join(t.TempDir(), "nope")}
	if _, err := missing.Probe(context.Background(), "u"); errors.As(err, &ue) {
		t.Fatalf("missing binary is an environment error, got user error %v", err)
	}
}

func TestCookiesAreCopied(t *testing.T) {
	src := filepath.Join(t.TempDir(), "cookies.txt")
	_ = os.WriteFile(src, []byte("# Netscape HTTP Cookie File"), 0o400)
	y := &YTDLP{CookiesFile: src}
	dir := t.TempDir()
	args, err := y.baseArgs(dir)
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "--cookies "+filepath.Join(dir, "cookies.txt")) {
		t.Fatalf("cookies copy not used: %s", joined)
	}
}

func TestParseProgress(t *testing.T) {
	cases := map[string]int{
		"YTMP3PROG  42.3%":          42,
		"YTMP3PROG 100.0%":          100,
		"YTMP3PROG   0.0%":          0,
		"[download] YTMP3PROG 7.9%": 7,
	}
	for in, want := range cases {
		if got, ok := parseProgress(in); !ok || got != want {
			t.Errorf("parseProgress(%q)=%d,%v want %d", in, got, ok, want)
		}
	}
	for _, in := range []string{"", "[download] 42%", "YTMP3PROG N/A", "YTMP3PROG -1%"} {
		if _, ok := parseProgress(in); ok {
			t.Errorf("parseProgress(%q) must fail", in)
		}
	}
}

func TestClassify(t *testing.T) {
	ctx := context.Background()
	runErr := exec.Command("sh", "-c", "exit 1").Run() // настоящий *exec.ExitError
	cases := map[string]string{
		"ERROR: Video unavailable":                                       "video is unavailable",
		"ERROR: This video has been removed by the user":                 "video is unavailable",
		"Sign in to confirm your age":                                    "video is age-restricted",
		"HTTP Error 429: Too Many Requests":                              "YouTube is rate limiting the server, try again later",
		"The uploader has not made this video available in your country": "video is not available in the server's region",
		"Join this channel to get access to members-only content":        "video is for channel members only",
		"ERROR: [youtube] aaaaaaaaaaa: This video is unavailable":        "video is unavailable",
		"something strange":                                              "failed to download video",
	}
	for in, want := range cases {
		var ue *UserError
		if err := classify(ctx, runErr, in); !errors.As(err, &ue) || ue.Msg != want {
			t.Errorf("classify(%q)=%v want %q", in, err, want)
		}
	}
}

func TestTailBuffer(t *testing.T) {
	tb := &tailBuffer{max: 5, buf: new(bytes.Buffer)}
	_, _ = tb.Write([]byte("hello "))
	_, _ = tb.Write([]byte("world"))
	if got := tb.buf.String(); got != "world" {
		t.Fatalf("tail = %q, want %q", got, "world")
	}
}
