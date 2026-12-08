//go:build !unix

package tracker

import "os"

func flock(*os.File) error { return nil }
