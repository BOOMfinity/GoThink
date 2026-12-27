package _import

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/BOOMfinity/GoThink"
	"github.com/BOOMfinity/GoThink/pkg"
	"github.com/BOOMfinity/GoThink/pkg/database"
	"github.com/cheggaaa/pb"
	"github.com/hashicorp/go-version"
	"github.com/klauspost/compress/gzip"
	"github.com/urfave/cli/v3"
	"gopkg.in/rethinkdb/rethinkdb-go.v6"
)

var (
	bar1 = pb.New(0).SetMaxWidth(100)
)

func RunFromCLI(ctx context.Context, cmd *cli.Command) error {
	return Run(database.Source(ctx), cmd.String("file"), cmd.String("import-path"), cmd.Uint64("shards"), cmd.Uint64("replicas"), cmd.Bool("disable-write-hooks"))
}

func Run(DB *rethinkdb.Session, filePath, importPath string, shards, replicas uint64, disableHooks bool) error {
	var (
		workers = newWorkerPool()
		start   = time.Now()
		data    = ParseImportPath(importPath)
	)
	bar1.SetUnits(pb.U_BYTES)
	bar1.ShowTimeLeft = false
	bar1.Prefix("Waiting ")
	bar1.Start()
	defer bar1.Finish()

	workers.Spawn(0)
	if err := ImportFile(filePath, DB, workers, data, shards, replicas, disableHooks); err != nil {
		return err
	}

	println()
	log.Printf("Imported in %v", time.Since(start).String())
	println()

	return nil
}

// ImportFile streams data from backup file and processes it without fully unpacking to temp directories
func ImportFile(filePath string, conn *rethinkdb.Session, workers *workerPool, toImport pkg.ToExport, shards, replicas uint64, disableHooks bool) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	decoder, err := gzip.NewReader(file)
	if err != nil {
		return fmt.Errorf("%v is not a GoThink backup: %w", filePath, err)
	}
	reader := tar.NewReader(decoder)
	var currentImport *databaseImport
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}

		switch {
		case err != nil:
			return fmt.Errorf("the backup file is damaged: %w", err)
		case header == nil:
			continue
		}
		if header.Name == ".version" {
			data, err := io.ReadAll(reader)
			if err != nil {
				return fmt.Errorf("the backup file is damaged: %w", err)
			}
			if err := checkBackupVersion(string(data)); err != nil {
				return err
			}
			continue
		}

		if header.Typeflag != tar.TypeReg {
			continue
		}

		data := parseTarFilePath(header.Name)
		if data == nil {
			continue
		}
		if currentImport == nil || currentImport.name != data.database { // if current import struct cannot be used for this database
			if toImport.Database != "" && toImport.Database != data.database { // if user specified one database to export
				continue
			}
			currentImport, err = newDatabaseImport(data.database, conn, workers)
			if err != nil {
				return fmt.Errorf("database %v: %w", data.database, err)
			}
			currentImport.hooksDisabled = disableHooks
		}

		switch data.typ {
		case FileInfo:
			if toImport.Table != "" && toImport.Table != data.table {
				break
			}
			err := currentImport.importTableInfo(data.table, reader, shards, replicas)
			if err != nil {
				return fmt.Errorf("table %v.%v: %w", data.database, data.table, err)
			}
		case FileChunk:
			if toImport.Table != "" && toImport.Table != data.table {
				break
			}
			err := currentImport.importTableChunk(data.table, reader)
			if err != nil {
				return fmt.Errorf("table %v.%v: %w", data.database, data.table, err)
			}
		}
	}
	return nil
}

// checkBackupVersion tells which GoThink can import the backup, if this one cannot.
func checkBackupVersion(backup string) error {
	ver, err := version.NewVersion(strings.TrimSpace(backup))
	if err != nil {
		return fmt.Errorf("the backup file is damaged: unknown GoThink version %q", backup)
	}
	if GoThink.Supported.Check(ver) {
		return nil
	}
	if ver.GreaterThan(version.Must(version.NewVersion(GoThink.Version))) {
		return fmt.Errorf("this version of GoThink (%v) does NOT support backups from GoThink v%v. To continue, please download GoThink v%v or newer", GoThink.Version, ver, ver)
	}
	return fmt.Errorf("this version of GoThink (%v) does NOT support backups from GoThink v%v. To continue, please download the older version that supports this backup", GoThink.Version, ver)
}

// ParseImportPath parses selection of importable data from -i flag
func ParseImportPath(path string) (res pkg.ToExport) {
	if path == "" {
		log.Println("Import path not specified. Importing all data.")
		res.All = true
		return
	}
	str := strings.Split(path, ".")
	if len(str) == 2 {
		res.Table = str[1]
	}
	res.Database = str[0]
	return
}

// TarFileInfo represents information about data in current file in tar archive
type TarFileInfo struct {
	database string
	table    string
	typ      TarFileType
	chunkID  string // if typ == FileChunk
}

type TarFileType uint8

const (
	FileChunk = 0
	FileInfo  = 1
)

// parseTarFilePath extracts TarFileInfo from path of file in tar archive
func parseTarFilePath(path string) *TarFileInfo {
	// Backups made on Windows by GoThink 1.0.5 and older contain backslashes.
	parts := strings.Split(strings.ReplaceAll(path, `\`, "/"), "/")
	if len(parts) < 3 {
		return nil
	}
	fi := &TarFileInfo{database: parts[0], table: parts[1]}
	switch {
	case strings.HasPrefix(parts[2], ".info"):
		fi.typ = FileInfo
	case strings.HasPrefix(parts[2], "chunk"):
		fi.typ = FileChunk
		fi.chunkID = parts[2][6 : len(parts[2])-5]
	default:
		return nil
	}
	return fi
}
