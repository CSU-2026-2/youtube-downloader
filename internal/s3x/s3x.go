package s3x

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"ytmp3/internal/config"
)

var ErrNotFound = errors.New("object not found")

type Config struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	Region    string
	UseSSL    bool
	Prefix    string
}

func ConfigFromEnv() (Config, error) {
	c := Config{
		Endpoint: config.String("S3_ENDPOINT", "s3.regru.cloud"),
		Bucket:   config.String("S3_BUCKET", ""),
		Region:   config.String("S3_REGION", ""),
		UseSSL:   config.Bool("S3_USE_SSL", true),
		Prefix:   config.String("S3_PREFIX", "ytmp3/"),
	}
	var err1, err2, err3 error
	c.AccessKey, err1 = config.Required("S3_ACCESS_KEY")
	c.SecretKey, err2 = config.Required("S3_SECRET_KEY")
	if c.Bucket == "" {
		err3 = errors.New("environment variable S3_BUCKET is required")
	}
	return c, errors.Join(err1, err2, err3)
}

type Client struct {
	mc     *minio.Client
	bucket string
	prefix string
}

func New(cfg Config) (*Client, error) {
	ep := strings.TrimPrefix(strings.TrimPrefix(cfg.Endpoint, "https://"), "http://")
	mc, err := minio.New(ep, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
		Region: cfg.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("s3 client: %w", err)
	}
	p := strings.TrimPrefix(cfg.Prefix, "/")
	if p != "" && !strings.HasSuffix(p, "/") {
		p += "/"
	}
	return &Client{mc: mc, bucket: cfg.Bucket, prefix: p}, nil
}

func (c *Client) key(k string) string { return c.prefix + strings.TrimPrefix(k, "/") }

func isNotFound(err error) bool {
	code := minio.ToErrorResponse(err).Code
	return code == "NoSuchKey" || code == "NotFound"
}

func (c *Client) Ping(ctx context.Context) error {
	ok, err := c.mc.BucketExists(ctx, c.bucket)
	if err != nil {
		return fmt.Errorf("s3 ping: %w", err)
	}
	if !ok {
		return fmt.Errorf("s3 ping: bucket %q does not exist", c.bucket)
	}
	return nil
}

func (c *Client) PutJSON(ctx context.Context, key string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.PutBytes(ctx, key, data, "application/json")
}

func (c *Client) PutBytes(ctx context.Context, key string, data []byte, contentType string) error {
	_, err := c.mc.PutObject(ctx, c.bucket, c.key(key), bytes.NewReader(data), int64(len(data)),
		minio.PutObjectOptions{ContentType: contentType})
	if err != nil {
		return fmt.Errorf("s3 put %s: %w", key, err)
	}
	return nil
}

func (c *Client) GetJSON(ctx context.Context, key string, v any) error {
	obj, err := c.mc.GetObject(ctx, c.bucket, c.key(key), minio.GetObjectOptions{})
	if err != nil {
		if isNotFound(err) {
			return ErrNotFound
		}
		return fmt.Errorf("s3 get %s: %w", key, err)
	}
	defer obj.Close()
	data, err := io.ReadAll(io.LimitReader(obj, 1<<20))
	if err != nil {
		if isNotFound(err) {
			return ErrNotFound
		}
		return fmt.Errorf("s3 get %s: %w", key, err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("s3 decode %s: %w", key, err)
	}
	return nil
}

func (c *Client) PutFile(ctx context.Context, key, path, contentType string, meta map[string]string) (int64, error) {
	um := make(map[string]string, len(meta))
	for k, v := range meta {
		um[k] = url.QueryEscape(v)
	}
	info, err := c.mc.FPutObject(ctx, c.bucket, c.key(key), path, minio.PutObjectOptions{ContentType: contentType, UserMetadata: um})
	if err != nil {
		return 0, fmt.Errorf("s3 upload %s: %w", key, err)
	}
	return info.Size, nil
}

type ObjectInfo struct {
	Size int64
	Meta map[string]string
}

func (c *Client) Stat(ctx context.Context, key string) (*ObjectInfo, error) {
	info, err := c.mc.StatObject(ctx, c.bucket, c.key(key), minio.StatObjectOptions{})
	if err != nil {
		if isNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("s3 stat %s: %w", key, err)
	}
	meta := make(map[string]string, len(info.UserMetadata))
	for k, v := range info.UserMetadata {
		if dv, err := url.QueryUnescape(v); err == nil {
			v = dv
		}
		meta[strings.ToLower(k)] = v
	}
	return &ObjectInfo{Size: info.Size, Meta: meta}, nil
}

func (c *Client) ListKeys(ctx context.Context, prefix string, limit int) ([]string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var out []string
	for obj := range c.mc.ListObjects(ctx, c.bucket, minio.ListObjectsOptions{Prefix: c.key(prefix), Recursive: true}) {
		if obj.Err != nil {
			return nil, fmt.Errorf("s3 list %s: %w", prefix, obj.Err)
		}
		out = append(out, strings.TrimPrefix(obj.Key, c.prefix))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (c *Client) PresignGet(ctx context.Context, key, filename string, ttl time.Duration) (string, error) {
	params := url.Values{}
	if filename != "" {
		params.Set("response-content-disposition", ContentDisposition(filename))
	}
	u, err := c.mc.PresignedGetObject(ctx, c.bucket, c.key(key), ttl, params)
	if err != nil {
		return "", fmt.Errorf("s3 presign %s: %w", key, err)
	}
	return u.String(), nil
}

func ContentDisposition(filename string) string {
	ascii := strings.Map(func(r rune) rune {
		if r < 0x20 || r > 0x7e || r == '"' || r == '\\' {
			return '_'
		}
		return r
	}, filename)
	return fmt.Sprintf(`attachment; filename="%s"; filename*=UTF-8''%s`, ascii, url.PathEscape(filename))
}
