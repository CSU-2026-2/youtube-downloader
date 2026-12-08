package youtube

import "testing"

func TestExtractVideoID(t *testing.T) {
	const id = "dQw4w9WgXcQ"
	ok := []string{
		id,
		"https://www.youtube.com/watch?v=" + id,
		"https://youtube.com/watch?v=" + id + "&t=42s&list=PL123",
		"http://m.youtube.com/watch?v=" + id,
		"https://music.youtube.com/watch?v=" + id,
		"https://youtu.be/" + id,
		"https://youtu.be/" + id + "?si=abc",
		"youtu.be/" + id,
		"https://www.youtube.com/shorts/" + id,
		"https://www.youtube.com/embed/" + id,
		"https://www.youtube.com/live/" + id,
		"  https://www.youtube.com/watch?v=" + id + "  ",
	}
	for _, in := range ok {
		got, err := ExtractVideoID(in)
		if err != nil || got != id {
			t.Errorf("ExtractVideoID(%q) = %q, %v; want %q", in, got, err, id)
		}
	}

	bad := []string{
		"",
		"hello",
		"https://evil.com/watch?v=" + id,
		"https://youtube.com.evil.com/watch?v=" + id,
		"ftp://youtube.com/watch?v=" + id,
		"https://www.youtube.com/watch?v=short",
		"https://www.youtube.com/watch",
		"https://www.youtube.com/channel/UC123",
		"file:///etc/passwd",
		"http://169.254.169.254/latest/meta-data",
	}
	for _, in := range bad {
		if got, err := ExtractVideoID(in); err == nil {
			t.Errorf("ExtractVideoID(%q) = %q; want error", in, got)
		}
	}
}

func TestNormalizeBitrate(t *testing.T) {
	cases := map[int]int{0: 320, 128: 128, 192: 192, 256: 256, 320: 320}
	for in, want := range cases {
		if got, err := NormalizeBitrate(in); err != nil || got != want {
			t.Errorf("NormalizeBitrate(%d) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []int{-1, 64, 999} {
		if _, err := NormalizeBitrate(in); err == nil {
			t.Errorf("NormalizeBitrate(%d): want error", in)
		}
	}
}
