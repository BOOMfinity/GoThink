package check

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/BOOMfinity/GoThink"
	"github.com/BOOMfinity/GoThink/pkg/database"
	"github.com/segmentio/encoding/json"
	"github.com/urfave/cli/v3"
	"gopkg.in/rethinkdb/rethinkdb-go.v6"
)

func RunFromCLI(ctx context.Context, cmd *cli.Command) error {
	return Run(database.Source(ctx), database.Target(ctx), cmd.String("database"))
}

func Run(srcDB, targetDB *rethinkdb.Session, toCheck string) error {
	checkAll := toCheck == ""
	var (
		dbs       GoThink.PowerfulStringSlice
		targetDBs GoThink.PowerfulStringSlice
		result    summary
	)
	if checkAll {
		if err := rethinkdb.DBList().ReadAll(&dbs, srcDB); err != nil {
			return err
		}
		dbs = dbs.Filter(func(a string) bool {
			return a != "rethinkdb"
		})
	} else {
		dbs = GoThink.PowerfulStringSlice{toCheck}
	}
	if err := rethinkdb.DBList().ReadAll(&targetDBs, targetDB); err != nil {
		return err
	}
	println("Working...")
	now := time.Now()
	for _, db := range dbs {
		var (
			tables []string
		)
		if err := rethinkdb.DB(db).TableList().ReadAll(&tables, srcDB); err != nil {
			return err
		}
		dbMissing := !containsString(targetDBs, db)
		if dbMissing {
			result.missingDatabases++
		}
		for _, table := range tables {
			var info map[string]interface{}
			if err := rethinkdb.DB(db).Table(table).Info().ReadOne(&info, srcDB); err != nil {
				return err
			}
			tableMissing := dbMissing
			if !dbMissing {
				if err := rethinkdb.DB(db).Table(table).Info().Exec(targetDB); err != nil {
					if !strings.Contains(err.Error(), "does not exist") {
						return err
					}
					result.missingTables++
					tableMissing = true
				}
			}
			if tableMissing {
				// The documents of a missing table are missing too.
				var count uint64
				if err := rethinkdb.DB(db).Table(table).Count().ReadOne(&count, srcDB); err != nil {
					return err
				}
				result.totalDocuments += count
				result.missingDocuments += count
				continue
			}
			cursor, err := rethinkdb.DB(db).Table(table).Run(srcDB)
			if err != nil {
				return err
			}
			for {
				data, more := cursor.NextResponse()
				if !more {
					break
				}
				result.totalDocuments++
				var document map[string]json.RawMessage
				if err := json.Unmarshal(data, &document); err != nil {
					return err
				}
				data2, err := readDocument(targetDB, db, table, document[info["primary_key"].(string)])
				switch {
				case err != nil:
					result.errors++
				case string(data2) == "null":
					result.missingDocuments++
				case !bytes.Equal(data, data2):
					result.mismatchedDocuments++
				}
			}
			if err := cursor.Err(); err != nil {
				return err
			}
		}
	}
	end := time.Since(now)
	println()
	result.print(os.Stdout)
	println()
	fmt.Printf("Time: %v", end.String())
	println()
	if !result.allOK() {
		return errors.New("the databases are not the same")
	}
	return nil
}

type summary struct {
	missingDatabases    uint64
	missingTables       uint64
	missingDocuments    uint64
	mismatchedDocuments uint64
	errors              uint64
	totalDocuments      uint64
}

// okDocuments counts documents found on both servers. Every checked document is counted once in totalDocuments
// and at most once as an error, missing or mismatched, so the result cannot go below zero.
func (s summary) okDocuments() uint64 {
	return s.totalDocuments - s.errors - s.missingDocuments - s.mismatchedDocuments
}

func (s summary) allOK() bool {
	return s.missingDatabases == 0 && s.missingTables == 0 && s.okDocuments() == s.totalDocuments
}

func (s summary) print(w io.Writer) {
	_, _ = fmt.Fprintf(w, "All checked documents (from source server): %v\n", s.totalDocuments)
	_, _ = fmt.Fprintf(w, "Errors: %v\n", s.errors)
	_, _ = fmt.Fprintf(w, "Missing tables: %v\n", s.missingTables)
	_, _ = fmt.Fprintf(w, "Missing databases: %v\n", s.missingDatabases)
	_, _ = fmt.Fprintf(w, "Missing documents: %v\n", s.missingDocuments)
	_, _ = fmt.Fprintf(w, "Documents that are not the same: %v\n", s.mismatchedDocuments)
	_, _ = fmt.Fprintf(w, "OK documents: %v (ALL: %v)\n", s.okDocuments(), s.allOK())
}

func containsString(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// readDocument returns the document as the server sent it, or null if there is none.
func readDocument(conn *rethinkdb.Session, db, table string, key json.RawMessage) ([]byte, error) {
	cursor, err := rethinkdb.DB(db).Table(table).Get(rethinkdb.JSON(string(key))).Run(conn)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cursor.Close() }()
	data, ok := cursor.NextResponse()
	if !ok {
		return nil, cursor.Err()
	}
	return data, nil
}
