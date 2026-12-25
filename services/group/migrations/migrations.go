// Package migrations holds the SQL files of group_db inside the program.
package migrations

import "embed"

//go:embed *.sql
var Files embed.FS
