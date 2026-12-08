package events

import (
	"testing"
	"time"
)

func TestRoundTrip(t *testing.T) {
	in := DownloadStatus{JobID: "j1", Type: StatusCompleted, ObjectKey: "mp3/dQw4w9WgXcQ_320.mp3", SizeBytes: 10, At: time.Now().UTC()}
	data, err := Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := Decode[DownloadStatus](data)
	if err != nil {
		t.Fatal(err)
	}
	if out.JobID != in.JobID || out.ObjectKey != in.ObjectKey || !out.At.Equal(in.At) {
		t.Fatalf("round trip mismatch: %+v != %+v", out, in)
	}
}

func TestValidate(t *testing.T) {
	if _, err := Decode[DownloadStatus]([]byte(`{"job_id":"j1","type":"completed"}`)); err == nil {
		t.Error("completed without object_key must fail")
	}
	if _, err := Decode[DownloadStatus]([]byte(`{"job_id":"j1","type":"weird"}`)); err == nil {
		t.Error("unknown type must fail")
	}
	if _, err := Decode[DownloadRequested]([]byte(`{"job_id":"j1"}`)); err == nil {
		t.Error("missing video_id must fail")
	}
	if _, err := Decode[DownloadRequested]([]byte(`not json`)); err == nil {
		t.Error("bad json must fail")
	}
}
