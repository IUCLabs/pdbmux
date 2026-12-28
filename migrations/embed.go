// Package migrations embeds the token store schema so pdbmux applies it at
// startup.
package migrations

import "embed"

// FS holds every numbered migration; lexical filename order is version order.
//
//go:embed *.sql
var FS embed.FS
