package check

import (
	"bytes"
	"strings"
	"testing"
)

func TestSummary(t *testing.T) {
	for name, test := range map[string]struct {
		summary summary
		ok      bool
	}{
		"same":                {summary{totalDocuments: 10}, true},
		"missing table":       {summary{totalDocuments: 10, missingTables: 1, missingDocuments: 4}, false},
		"empty missing table": {summary{totalDocuments: 10, missingTables: 1}, false},
		"missing database":    {summary{missingDatabases: 1}, false},
		"different document":  {summary{totalDocuments: 10, mismatchedDocuments: 1}, false},
		"read error":          {summary{totalDocuments: 10, errors: 1}, false},
	} {
		if got := test.summary.allOK(); got != test.ok {
			t.Errorf("%s: all OK %t, want %t", name, got, test.ok)
		}
	}
	var out bytes.Buffer
	summary{totalDocuments: 10, missingTables: 1, missingDocuments: 4}.print(&out)
	if !strings.Contains(out.String(), "OK documents: 6 (ALL: false)") {
		t.Errorf("summary:\n%s", out.String())
	}
}
