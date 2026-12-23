package GoThink

import (
	"testing"

	"github.com/hashicorp/go-version"
)

func TestSupported(t *testing.T) {
	for backup, want := range map[string]bool{"1.0.3": false, "1.0.4": true, Version: true, "99.0.0": false} {
		if got := Supported.Check(version.Must(version.NewVersion(backup))); got != want {
			t.Errorf("backup from %s: supported %t, want %t", backup, got, want)
		}
	}
}
