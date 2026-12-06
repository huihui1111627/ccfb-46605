package web

import "embed"

//go:embed static
var staticFiles embed.FS

// StaticFS returns the embedded dashboard assets.
func StaticFS() embed.FS { return staticFiles }
