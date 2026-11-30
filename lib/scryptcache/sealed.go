package scryptcache

// Sealed blobs: other secrets which, like derived scrypt keys, one process can
// produce and a process without the memory to produce them has to be handed.

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
)

// sealedPath returns where the blob of kind named id is kept, or "" if no
// cache directory is set.
func sealedPath(kind, id string) string {
	cacheDirMu.RLock()
	defer cacheDirMu.RUnlock()
	if cacheDir == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(cacheDir, kind, hex.EncodeToString(sum[:16])+".sealed")
}

// SaveSealed stores data, encrypted, as the blob of kind named id.
//
// It returns an error if no cache directory or encryption password is set.
func SaveSealed(kind, id string, data []byte) error {
	path, password := sealedPath(kind, id), GetEncryptionPassword()
	if path == "" || password == "" {
		return errors.New("the key cache is not set up")
	}
	sealed, err := encryptData(data, password)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	// Written aside and renamed, so a reader never sees part of a blob.
	temp, err := os.CreateTemp(filepath.Dir(path), "sealing-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(temp.Name()) }()
	_, err = temp.Write(sealed)
	if closeErr := temp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(temp.Name(), path)
}

// LoadSealed returns the blob of kind named id, and whether it could be read.
//
// A blob that cannot be opened is left in place: another process may hold the
// password that opens it.
func LoadSealed(kind, id string) ([]byte, bool) {
	path, password := sealedPath(kind, id), GetEncryptionPassword()
	if path == "" || password == "" {
		return nil, false
	}
	sealed, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	data, err := decryptData(sealed, password)
	if err != nil {
		return nil, false
	}
	return data, true
}
