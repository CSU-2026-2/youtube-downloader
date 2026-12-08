package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

type Policy struct {
	Attempts int           // 0 — без ограничения (до отмены ctx)
	Base     time.Duration // первая задержка
	Max      time.Duration // потолок задержки
}

var Default = Policy{Attempts: 5, Base: 200 * time.Millisecond, Max: 5 * time.Second}

type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

func (p Policy) Backoff(n int) time.Duration {
	d := p.Base << min(n, 30)
	if d <= 0 || d > p.Max {
		d = p.Max
	}
	return d/2 + rand.N(d/2+1)
}

func Do(ctx context.Context, p Policy, fn func(ctx context.Context) error) error {
	var err error
	for n := 0; p.Attempts == 0 || n < p.Attempts; n++ {
		if err = fn(ctx); err == nil || IsPermanent(err) {
			return err
		}
		if p.Attempts != 0 && n == p.Attempts-1 {
			break
		}
		t := time.NewTimer(p.Backoff(n))
		select {
		case <-ctx.Done():
			t.Stop()
			return errors.Join(err, ctx.Err())
		case <-t.C:
		}
	}
	return err
}
