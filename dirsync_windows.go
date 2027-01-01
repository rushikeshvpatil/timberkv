//go:build windows

package timberkv

// defaultSyncDir is a no-op on Windows because Windows does not support fsyncing
// directory handles via os.File.Sync. Directory entry updates (file creation,
// renames, and unlinks) are therefore not power-loss durable on Windows.
func defaultSyncDir(dir string) error {
	return nil
}
