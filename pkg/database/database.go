package database

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/urfave/cli/v3"
	"gopkg.in/rethinkdb/rethinkdb-go.v6"
)

// sessionKey is the type of the context keys of the sessions, so no other package can use the same key by accident.
type sessionKey int

const (
	sourceKey sessionKey = iota
	targetKey
)

func CLIMiddleware(ctx context.Context, cmd *cli.Command, run cli.ActionFunc) error {
	sess, err := CreateConnection(cmd.String("host"), cmd.String("password"), cmd.String("password-file"), cmd.Uint("port"))
	if err != nil {
		return err
	}
	return run(context.WithValue(ctx, sourceKey, sess), cmd)
}

// WithTarget adds the session of the second server, the one that check compares with.
func WithTarget(ctx context.Context, sess *rethinkdb.Session) context.Context {
	return context.WithValue(ctx, targetKey, sess)
}

// Source returns the session that CLIMiddleware opened.
func Source(ctx context.Context) *rethinkdb.Session {
	return ctx.Value(sourceKey).(*rethinkdb.Session)
}

// Target returns the session added with WithTarget.
func Target(ctx context.Context) *rethinkdb.Session {
	return ctx.Value(targetKey).(*rethinkdb.Session)
}

func CreateConnection(host, password, passwordFile string, port uint) (*rethinkdb.Session, error) {
	log.Println("Checking config...")
	if host == "" {
		return nil, errors.New("host address cannot be empty")
	}
	if port == 0 {
		return nil, errors.New("client port cannot be empty")
	}
	if passwordFile != "" {
		var err error
		if password, err = readPasswordFile(passwordFile); err != nil {
			return nil, err
		}
	}
	println()
	log.Printf("Host: %v", host)
	log.Printf("Port: %v", port)
	if strings.Count(password, "")-1 > 0 {
		log.Printf("Password: %v", strings.Repeat("*", strings.Count(password, "")-1))
	} else {
		log.Printf("Password: (not set)")
	}
	println()
	log.Println("Connecting...")
	session, err := rethinkdb.Connect(rethinkdb.ConnectOpts{
		Password:      password,
		Address:       fmt.Sprintf("%v:%v", host, port),
		UseJSONNumber: true,
		Username:      "admin",
	})
	if err != nil {
		return nil, err
	}
	log.Println("Successfully connected to RethinkDB")
	return session, nil
}

// readPasswordFile reads the password without the new line that editors and echo add at the end of the file.
func readPasswordFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", errors.New("password file not found")
	}
	if err != nil {
		return "", err
	}
	return strings.TrimRight(string(data), "\r\n"), nil
}
