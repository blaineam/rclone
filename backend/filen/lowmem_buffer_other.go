//go:build !unix

package filen

// newChunkBuffer returns a buffer of size bytes and the function which frees
// it. Only Unix has a low memory process to treat differently.
func newChunkBuffer(size int) (buffer []byte, free func()) {
	return make([]byte, size), func() {}
}
