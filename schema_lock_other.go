//go:build !unix && !windows

package miracledb

// lockSchemaFile is unavailable on this platform: Publish with a Lock path
// returns an error instead of running unlocked.
func lockSchemaFile(path string) (func(), error) {
	return nil, &Error{Message: "miracledb: schema lock files are not supported on this platform"}
}
