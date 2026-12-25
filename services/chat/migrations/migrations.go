// Package migrations holds the tables of the Chat service.
package migrations

import "embed"

// Files are the scripts, in the order of their names. Each statement ends with
// a semicolon at the end of a line and can be run again.
//
//go:embed *.cql
var Files embed.FS
