// Package earlygc makes the garbage collector run often while the rest of the
// program is being initialised.
//
// Enter Space's File Provider lives within about 20 MB, and at the default
// setting initialising rclone leaves a couple of them behind as free space the
// process still holds. Nothing outside the program can set this early enough in
// an iOS extension, so it is done by a package initialised before the ones
// which allocate: Go initialises, of the packages whose imports are ready, the
// first by import path, which is why this one is a module of its own with a
// path that sorts ahead of theirs.
//
// A program which can afford the memory sets the percentage back once it runs.
//
// It also turns off Go's sampling of allocations, which rclone's debug server
// would switch on and which keeps a table the extension has no use for. That
// leaves the server's heap profile empty.
package earlygc

import (
	"runtime"
	"runtime/debug"
)

// Percent is the collector setting in force during initialisation.
const Percent = 10

func init() {
	runtime.MemProfileRate = 0
	debug.SetGCPercent(Percent)
}
