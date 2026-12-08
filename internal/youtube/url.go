// Package youtube валидирует ссылки на YouTube и извлекает ID ролика.
// Используется и в gateway (быстрая проверка ввода), и в jobs (нормализация, кэш).
package youtube

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
)

var (
	ErrInvalidURL = errors.New("invalid YouTube URL")

	videoIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{11}$`)

	allowedHosts = map[string]bool{
		"youtube.com":       true,
		"www.youtube.com":   true,
		"m.youtube.com":     true,
		"music.youtube.com": true,
		"youtu.be":          true,
	}
)

// Bitrates — поддерживаемые битрейты mp3, кбит/с.
var Bitrates = []int{128, 192, 256, 320}

const DefaultBitrate = 320

// NormalizeBitrate возвращает поддерживаемый битрейт или ошибку.
func NormalizeBitrate(b int) (int, error) {
	if b == 0 {
		return DefaultBitrate, nil
	}
	for _, v := range Bitrates {
		if v == b {
			return b, nil
		}
	}
	return 0, errors.New("unsupported bitrate")
}

// ExtractVideoID принимает ссылку (или голый ID) и возвращает 11-символьный ID ролика.
// Разрешены только хосты YouTube — это защищает воркер от SSRF через yt-dlp.
func ExtractVideoID(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if videoIDRe.MatchString(raw) {
		return raw, nil
	}
	if len(raw) > 2048 {
		return "", ErrInvalidURL
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") {
		return "", ErrInvalidURL
	}
	host := strings.ToLower(u.Hostname())
	if !allowedHosts[host] {
		return "", ErrInvalidURL
	}

	var id string
	path := strings.Trim(u.Path, "/")
	switch {
	case host == "youtu.be":
		id = strings.SplitN(path, "/", 2)[0]
	case path == "watch":
		id = u.Query().Get("v")
	default:
		// /shorts/ID, /embed/ID, /live/ID, /v/ID
		parts := strings.Split(path, "/")
		if len(parts) >= 2 {
			switch parts[0] {
			case "shorts", "embed", "live", "v":
				id = parts[1]
			}
		}
	}
	if !videoIDRe.MatchString(id) {
		return "", ErrInvalidURL
	}
	return id, nil
}

// CanonicalURL — единая ссылка, которую получает yt-dlp (никогда не пользовательская строка).
func CanonicalURL(videoID string) string {
	return "https://www.youtube.com/watch?v=" + videoID
}
