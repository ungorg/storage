package fs

import (
	"os"
	"path/filepath"
)

// writeAtomic writes data to path using a temp-file + rename pattern.
func writeAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)

	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}

	// this may fall in windows if the destination
	// is open. i don't give a fuck.
	return os.Rename(tmpName, path)
}
