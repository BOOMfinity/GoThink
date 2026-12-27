package export

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/cheggaaa/pb"
	"github.com/klauspost/compress/gzip"
	"gopkg.in/rethinkdb/rethinkdb-go.v6"
)

func TestForEachTablesReportsErrors(t *testing.T) {
	refused := errors.New("connection lost")
	mock := rethinkdb.NewMock()
	mock.On(rethinkdb.DB("bot").Table("levels", rethinkdb.TableOpts{ReadMode: "outdated"})).Return(nil, refused)
	err := ForEachTables(mock, "bot", "levels", func([]byte) error { return nil })
	if !errors.Is(err, refused) {
		t.Fatalf("error: %v", err)
	}
}

type fullDisk struct{}

func (fullDisk) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestPackDir(t *testing.T) {
	directory := t.TempDir()
	if err := os.MkdirAll(filepath.Join(directory, "bot", "levels"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "bot", "levels", "chunk-0.json"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := packDir(context.Background(), directory, fullDisk{}, pb.New(0), pb.New(0)); err == nil {
		t.Fatal("a full disk was not reported")
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := packDir(cancelled, directory, io.Discard, pb.New(0), pb.New(0)); !errors.Is(err, context.Canceled) {
		t.Fatalf("an interrupted export was not reported: %v", err)
	}
	var backup bytes.Buffer
	if err := packDir(context.Background(), directory, &backup, pb.New(0), pb.New(0)); err != nil {
		t.Fatal(err)
	}
	unpacked, err := gzip.NewReader(&backup)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	reader := tar.NewReader(unpacked)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, header.Name)
	}
	if want := []string{"bot", "bot/levels", "bot/levels/chunk-0.json"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("names: %q", names)
	}
}

func TestSaveFileKeepsThePreviousBackup(t *testing.T) {
	directory := t.TempDir()
	output := filepath.Join(directory, "backup.tar.gz")
	if err := os.WriteFile(output, []byte("yesterday"), 0600); err != nil {
		t.Fatal(err)
	}
	err := saveFile(output, func(file io.Writer) error {
		if _, err := file.Write([]byte("half of today")); err != nil {
			return err
		}
		return errors.New("disk full")
	})
	if err == nil {
		t.Fatal("the error was lost")
	}
	if data, err := os.ReadFile(output); err != nil || string(data) != "yesterday" {
		t.Fatalf("previous backup: %q, %v", data, err)
	}
	if files, _ := os.ReadDir(directory); len(files) != 1 {
		t.Fatalf("files left: %v", files)
	}
	if err := saveFile(output, func(file io.Writer) error {
		_, err := file.Write([]byte("today"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(output); err != nil || string(data) != "today" {
		t.Fatalf("new backup: %q, %v", data, err)
	}
	if files, _ := os.ReadDir(directory); len(files) != 1 {
		t.Fatalf("files left: %v", files)
	}
}
