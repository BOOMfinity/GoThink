package check

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/BOOMfinity/GoThink"
	"github.com/segmentio/encoding/json"
	"github.com/urfave/cli/v3"
	"gopkg.in/rethinkdb/rethinkdb-go.v6"
)

func RunFromCLI(ctx context.Context, cmd *cli.Command) error {
	return Run(ctx.Value("database").(*rethinkdb.Session), ctx.Value("database-b").(*rethinkdb.Session), cmd.String("database"))
}

func Run(srcDB, targetDB *rethinkdb.Session, toCheck string) error {
	checkAll := toCheck == ""
	var (
		dbs     GoThink.PowerfulStringSlice
		summary struct {
			missingDatabases    uint64
			missingTables       uint64
			missingDocuments    uint64
			mismatchedDocuments uint64
			errors              uint64
			totalDocuments      uint64
		}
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
	println("Working...")
	now := time.Now()
	for _, db := range dbs {
		var (
			tables []string
		)
		if err := rethinkdb.DB(db).TableList().ReadAll(&tables, srcDB); err != nil {
			return err
		}
		for _, table := range tables {
			var info map[string]interface{}
			if err := rethinkdb.DB(db).Table(table).Info().ReadOne(&info, srcDB); err != nil {
				return err
			}
			if err := rethinkdb.DB(db).Table(table).Info().Exec(targetDB); err != nil {
				if strings.Contains(err.Error(), "Table") {
					summary.missingTables++
				} else if strings.Contains(err.Error(), "Database") {
					summary.missingDatabases++
				} else {
					summary.errors++
				}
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
				summary.totalDocuments++
				var document map[string]json.RawMessage
				if err := json.Unmarshal(data, &document); err != nil {
					return err
				}
				data2, err := readDocument(targetDB, db, table, document[info["primary_key"].(string)])
				switch {
				case err != nil:
					summary.errors++
				case string(data2) == "null":
					summary.missingDocuments++
				case !bytes.Equal(data, data2):
					summary.mismatchedDocuments++
				}
			}
			if err := cursor.Err(); err != nil {
				return err
			}
		}
	}
	end := time.Since(now)
	ok := summary.totalDocuments - summary.errors - summary.missingDocuments - summary.mismatchedDocuments
	println()
	fmt.Printf("All checked documents (from source server): %v\n", summary.totalDocuments)
	fmt.Printf("Errors: %v\n", summary.errors)
	fmt.Printf("Missing tables: %v\n", summary.missingTables)
	fmt.Printf("Missing databases: %v\n", summary.missingDatabases)
	fmt.Printf("Missing documents: %v\n", summary.missingDocuments)
	fmt.Printf("Documents that are not the same: %v\n", summary.mismatchedDocuments)
	fmt.Printf("OK documents: %v (ALL: %v)\n", ok, summary.totalDocuments == ok)
	println()
	fmt.Printf("Time: %v", end.String())
	println()
	return nil
}

// readDocument returns the document as the server sent it, or null if there is none.
func readDocument(conn *rethinkdb.Session, db, table string, key json.RawMessage) ([]byte, error) {
	cursor, err := rethinkdb.DB(db).Table(table).Get(rethinkdb.JSON(string(key))).Run(conn)
	if err != nil {
		return nil, err
	}
	defer cursor.Close()
	data, ok := cursor.NextResponse()
	if !ok {
		return nil, cursor.Err()
	}
	return data, nil
}
