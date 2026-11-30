//go:build unix

package filen

import (
	"os"
	"syscall"
)

// newChunkBuffer returns a buffer of size bytes and the function which frees
// it, after which the buffer must not be touched.
//
// The buffer is a mapping of a temporary file which has no name left. Memory
// backed by a file isn't counted against the limit an iOS extension is killed
// for passing, while a buffer from the heap is. If there can be no mapping, it
// is a buffer from the heap after all.
func newChunkBuffer(size int) (buffer []byte, free func()) {
	mapped, err := mapTempFile(size)
	if err != nil {
		return make([]byte, size), func() {}
	}
	return mapped, func() { _ = syscall.Munmap(mapped) } // only fails for what wasn't mapped
}

func mapTempFile(size int) (mapped []byte, err error) {
	file, err := os.CreateTemp("", "rclone-filen-chunk-*")
	if err != nil {
		return nil, err
	}
	// the mapping keeps what it needs of the file
	defer func() { _ = file.Close() }()
	if err := os.Remove(file.Name()); err != nil {
		return nil, err
	}
	if err := file.Truncate(int64(size)); err != nil {
		return nil, err
	}
	return syscall.Mmap(int(file.Fd()), 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
}
