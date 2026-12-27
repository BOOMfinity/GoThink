package _import

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BOOMfinity/GoThink"
	r "gopkg.in/rethinkdb/rethinkdb-go.v6"
)

func TestParseTarFilePath(t *testing.T) {
	for _, path := range []string{"bot/levels/chunk-12.json", `bot\levels\chunk-12.json`} {
		info := parseTarFilePath(path)
		if info == nil || info.database != "bot" || info.table != "levels" || info.typ != FileChunk || info.chunkID != "12" {
			t.Errorf("%s: %+v", path, info)
		}
	}
}

func TestCheckBackupVersion(t *testing.T) {
	if err := checkBackupVersion(GoThink.Version); err != nil {
		t.Errorf("own backup: %v", err)
	}
	for backup, advice := range map[string]string{"99.0.0": "v99.0.0 or newer", "1.0.3": "older version", "garbage": "damaged"} {
		if err := checkBackupVersion(backup); err == nil || !strings.Contains(err.Error(), advice) {
			t.Errorf("backup from %s: %v", backup, err)
		}
	}
}

func TestInsertDocumentsReportsRejectedDocuments(t *testing.T) {
	documents := insertDataSlice{{size: 9, val: r.JSON(`{"id":1}`)}, {size: 9, val: r.JSON(`{"id":2}`)}}
	mock := r.NewMock()
	mock.On(r.DB("bot").Table("levels").Insert(documents.GetTerms(), insertOpts)).Return(map[string]interface{}{
		"inserted":    1,
		"errors":      1,
		"first_error": "Duplicate primary key `id`",
	}, nil)
	err := insertDocuments(mock, "bot", "levels", documents)
	if err == nil || !strings.Contains(err.Error(), "1 of 2 documents") || !strings.Contains(err.Error(), "Duplicate primary key") {
		t.Fatalf("error: %v", err)
	}
}

func TestImportFileRejectsOtherFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backup.tar.gz")
	if err := os.WriteFile(path, []byte("not a backup"), 0600); err != nil {
		t.Fatal(err)
	}
	err := ImportFile(path, nil, newWorkerPool(), ParseImportPath(""), 1, 1, false)
	if err == nil || !strings.Contains(err.Error(), "is not a GoThink backup") {
		t.Fatalf("error: %v", err)
	}
}
