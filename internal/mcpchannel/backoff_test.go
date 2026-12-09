package mcpchannel

import (
	"testing"
	"time"
)

func TestNextBackoff(t *testing.T) {
	d := BackoffBase
	var got []time.Duration
	for i := 0; i < 7; i++ {
		got = append(got, d)
		d = nextBackoff(d, BackoffMax)
	}
	want := []time.Duration{1, 2, 4, 8, 16, 30, 30}
	for i := range want {
		if got[i] != want[i]*time.Second {
			t.Fatalf("backoff = %v", got)
		}
	}
}

func TestCleanDropsBadKeys(t *testing.T) {
	content, meta := clean("a\nb", map[string]string{"ok_1": "<x>", "bad-key": "v", "sp ace": "v"})
	if content != "a b" {
		t.Errorf("content = %q", content)
	}
	if len(meta) != 1 || meta["ok_1"] != "_x_" {
		t.Errorf("meta = %v", meta)
	}
}
