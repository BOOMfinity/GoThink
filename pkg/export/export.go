package export

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/BOOMfinity/GoThink"
	"github.com/BOOMfinity/GoThink/pkg"
	"github.com/BOOMfinity/GoThink/pkg/database"
	"github.com/cheggaaa/pb"
	"github.com/klauspost/pgzip"
	"github.com/urfave/cli/v3"
	"gopkg.in/rethinkdb/rethinkdb-go.v6"
)

func RunFromCLI(ctx context.Context, cmd *cli.Command) error {
	// The progress bars only restore the terminal after the first Ctrl+C, so the export has to stop by itself.
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		stop() // The next Ctrl+C ends GoThink at once.
	}()
	return RunContext(ctx, database.Source(ctx), cmd.String("export-path"), cmd.String("output"))
}

func Run(DB *rethinkdb.Session, exportPath, outputPath string) error {
	return RunContext(context.Background(), DB, exportPath, outputPath)
}

// RunContext works like Run, but stops when ctx is cancelled. The previous backup stays untouched then.
func RunContext(ctx context.Context, DB *rethinkdb.Session, exportPath, outputPath string) error {
	data, err := ParseExportPath(DB, exportPath)
	if err != nil {
		return err
	}
	if data.Database != "" || data.Table != "" {
		if data.Database != "" {
			log.Printf("DB to export: %v", data.Database)
		} else {
			log.Printf("DB to export: (not set)")
		}
		if data.Table != "" {
			log.Printf("Table to export: %v", data.Table)
		} else {
			log.Printf("Table to export: (not set)")
		}
	}
	println()
	var (
		dbs      GoThink.PowerfulStringSlice
		tableMap = make(pkg.TableList)
		bar1     = pb.New(0).SetMaxWidth(100)
		bar2     = pb.New(0).SetMaxWidth(100)
	)
	if data.All {
		if err := rethinkdb.DBList().ReadAll(&dbs, DB); err != nil {
			return fmt.Errorf("list of databases: %w", err)
		}
		dbs = dbs.Filter(func(a string) bool {
			return a != "rethinkdb"
		})
	} else {
		dbs = GoThink.PowerfulStringSlice{data.Database}
	}
	if data.Table == "" {
		for _, db := range dbs {
			var tables []string
			if err := rethinkdb.DB(db).TableList().ReadAll(&tables, DB); err != nil {
				return fmt.Errorf("tables of database %v: %w", db, err)
			}
			tableMap[db] = tables
		}
	} else {
		tableMap[data.Database] = GoThink.PowerfulStringSlice{data.Table}
	}
	log.Printf("Exporting %v databases (%v tables)...", len(dbs), tableMap.TotalCount())
	println()
	bar1.SetTotal(len(dbs))

	tempDir, err := os.MkdirTemp(os.TempDir(), "gothink.export.*")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.RemoveAll(tempDir); err != nil {
			log.Printf("Temp dir has not been removed due to error: %v\nPlease do it yourself. (%v)", err.Error(), tempDir)
		}
	}()

	var (
		buff     = new(bytes.Buffer)
		rows     = 0
		barPool  = InitBars(bar1, bar2)
		stopBars = func() {}
		now      = time.Now()
		l        = make([]byte, 4)
	)
	buff.Grow(31457280)
	// Stop waits forever for a pool that has not started, which happens on Windows without a terminal.
	if err := barPool.Start(); err == nil {
		stopBars = func() { _ = barPool.Stop() }
	}
	defer func() { stopBars() }()
	for _, db := range dbs {
		bar1.Increment()
		bar1.Prefix(fmt.Sprintf("Exporting '%v'", db))
		tables := tableMap[db]
		bar2.SetTotal(len(tables))
		bar2.Set(0)
		for _, table := range tables {
			// Documents
			var (
				totalSize      = uint64(0)
				totalDocuments = uint64(0)
			)

			err := os.MkdirAll(filepath.Join(tempDir, fmt.Sprintf("%v/%v", db, table)), 0700)
			if err != nil {
				return err
			}
			var tableInfo map[string]interface{}
			if err := rethinkdb.DB(db).Table(table).Info().ReadOne(&tableInfo, DB); err != nil {
				return fmt.Errorf("table %v.%v: %w", db, table, err)
			}
			bar2.Prefix(fmt.Sprintf("Table '%v'", table))
			bar2.Increment()
			buff.Reset()
			chunkID := 0
			err = ForEachTables(DB, db, table, func(data []byte) error {
				if ctx.Err() != nil {
					return interrupted(ctx)
				}
				rows++
				binary.BigEndian.PutUint32(l[0:4], uint32(len(data)))
				buff.Write(l)
				buff.Write(data)
				totalSize += uint64(len(data))
				totalDocuments++
				if buff.Len() >= /*5242880*/ 26214400 { // 25MiB
					if err := writeFile(tempDir, db, table, chunkID, buff); err != nil {
						return err
					}
					chunkID++
					buff.Reset()
					return nil
				}
				return nil
			})
			if err != nil {
				return fmt.Errorf("table %v.%v: %w", db, table, err)
			}
			if err := writeFile(tempDir, db, table, chunkID, buff); err != nil {
				return err
			}

			// Secondary indexes
			var (
				allIndexes []pkg.TableIndex
				whook      *rethinkdb.WriteHookInfo
			)
			if err := rethinkdb.DB(db).Table(table).IndexStatus().ReadAll(&allIndexes, DB, rethinkdb.RunOpts{BinaryFormat: "raw"}); err != nil {
				return fmt.Errorf("indexes of table %v.%v: %w", db, table, err)
			}
			err = rethinkdb.DB(db).Table(table).GetWriteHook().ReadOne(&whook, DB)
			switch err.(type) {
			case nil, rethinkdb.RQLClientError, rethinkdb.RQLCompileError: // RethinkDB older than 2.4 does not know write hooks.
			default:
				if err != rethinkdb.ErrEmptyResult {
					return fmt.Errorf("write hook of table %v.%v: %w", db, table, err)
				}
			}
			info := pkg.TableInfo{
				PrimaryKey:     tableInfo["primary_key"].(string),
				Indexes:        allIndexes,
				WriteHook:      whook,
				TotalDocuments: totalDocuments,
				TotalSize:      totalSize,
			}
			err = os.WriteFile(filepath.Join(tempDir, fmt.Sprintf("%v/%v/.info.json", db, table)), info.ToJSON(), 0600)
			if err != nil {
				return err
			}
		}
	}

	bar1.Prefix("Waiting...")
	bar2.Prefix("Waiting...")
	if err = os.WriteFile(filepath.Join(tempDir, ".version"), []byte(GoThink.Version), 0600); err != nil {
		return err
	}

	// Zipping
	bar1.Set(0)
	bar2.Set(0)
	err = saveFile(outputPath, func(file io.Writer) error {
		return packDir(ctx, tempDir, file, bar1, bar2)
	})
	if err != nil {
		return fmt.Errorf("could not save the backup: %w", err)
	}
	bar1.Prefix("Finished!")
	bar2.Prefix("Finished!")
	stopBars()
	end := time.Now()
	println()
	log.Printf("%v documents exported in %v", rows, end.Sub(now).String())
	println()
	return nil
}

// saveFile writes the file next to outputPath first and replaces outputPath only when everything has been written,
// so a failed or interrupted export does not destroy the previous backup.
func saveFile(outputPath string, write func(io.Writer) error) error {
	if err := os.MkdirAll(filepath.Dir(outputPath), 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(outputPath), "."+filepath.Base(outputPath)+".*.tmp")
	if err != nil {
		return err
	}
	err = write(file)
	if syncErr := file.Sync(); err == nil {
		err = syncErr
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(file.Name(), outputPath)
	}
	if err != nil {
		_ = os.Remove(file.Name())
	}
	return err
}

func interrupted(ctx context.Context) error {
	return fmt.Errorf("export interrupted (%w), the previous backup has not been changed", context.Cause(ctx))
}

func packDir(ctx context.Context, tempDir string, output io.Writer, bar1, bar2 *pb.ProgressBar) error {
	zWriter, err := pgzip.NewWriterLevel(output, pgzip.BestCompression)
	if err != nil {
		return err
	}
	tWriter := tar.NewWriter(zWriter)
	dirs, err := os.ReadDir(tempDir)
	if err != nil {
		return err
	}
	bar1.SetTotal(len(dirs))
	bar2.SetTotal(0)
	bar2.Set(0)
	bar2.Prefix("Waiting...")
	for _, dir := range dirs {
		bar1.Prefix(fmt.Sprintf("Packing '%v'", dir.Name()))
		bar1.Increment()
		if err := addToArchive(ctx, filepath.Join(tempDir, dir.Name()), tWriter, dir.Name()); err != nil {
			return err
		}
	}
	if err := tWriter.Close(); err != nil {
		return err
	}
	return zWriter.Close()
}

func addToArchive(ctx context.Context, filePath string, tW *tar.Writer, fixedPath string) error {
	if ctx.Err() != nil {
		return interrupted(ctx)
	}
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	header, err := tar.FileInfoHeader(info, info.Name())
	if err != nil {
		return err
	}
	header.Name = fixedPath
	if err := tW.WriteHeader(header); err != nil {
		return err
	}
	if info.IsDir() {
		files, err := os.ReadDir(filePath)
		if err != nil {
			return err
		}
		for _, dirFile := range files {
			// Archives use slashes on every system.
			if err := addToArchive(ctx, filepath.Join(filePath, dirFile.Name()), tW, path.Join(fixedPath, dirFile.Name())); err != nil {
				return err
			}
		}
		return nil
	}
	_, err = io.Copy(tW, file)
	return err
}

func writeFile(temp, db, table string, chunk int, buff *bytes.Buffer) error {
	err := os.WriteFile(filepath.Join(temp, fmt.Sprintf("%v/%v/chunk-%v.json", db, table, chunk)), buff.Bytes(), 0600)
	return err
}

func ForEachTables(DB rethinkdb.QueryExecutor, db, table string, run func(data []byte) error) error {
	cursor, err := rethinkdb.DB(db).Table(table, rethinkdb.TableOpts{ReadMode: "outdated"}).Run(DB)
	if err != nil {
		return err
	}
	defer func() { _ = cursor.Close() }()
	for {
		data, ok := cursor.NextResponse()
		if !ok {
			// NextResponse ends the same way after the last document and after a lost connection.
			return cursor.Err()
		}
		if err := run(data); err != nil {
			return err
		}
	}
}

func ParseExportPath(db *rethinkdb.Session, exportPath string) (ex pkg.ToExport, err error) {
	if exportPath == "" {
		log.Println("Export path not specified - exporting all data!")
		ex.All = true
		return
	}
	str := strings.Split(exportPath, ".")
	if len(str) == 2 {
		ex.Table = str[1]
	}
	ex.Database = str[0]
	var (
		dbs    GoThink.PowerfulStringSlice
		tables GoThink.PowerfulStringSlice
	)
	if err = rethinkdb.DBList().ReadAll(&dbs, db); err != nil {
		return
	}
	if !(func() bool {
		for _, db := range dbs {
			if db == ex.Database {
				return true
			}
		}
		return false
	})() {
		err = errors.New("database not found")
		return
	}
	if err = rethinkdb.DB(ex.Database).TableList().ReadAll(&tables, db); err != nil {
		return
	}
	if ex.Table != "" && !(func() bool {
		for _, t := range tables {
			if t == ex.Table {
				return true
			}
		}
		return false
	})() {
		err = errors.New("table not found")
		return
	}
	return
}

func InitBars(bars ...*pb.ProgressBar) *pb.Pool {
	for _, bar := range bars {
		bar.ShowElapsedTime = false
		bar.ShowFinalTime = false
		bar.ShowSpeed = false
		bar.ShowTimeLeft = false
		bar.Prefix("Waiting...")
	}
	return pb.NewPool(bars...)
}
