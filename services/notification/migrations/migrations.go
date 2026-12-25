// Package migrations holds the SQL files of notification_db inside the program.
package migrations

import "embed"

//go:embed *.sql
var Files embed.FS
