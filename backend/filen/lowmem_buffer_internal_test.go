//go:build unix

package filen

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewChunkBuffer(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)

	buffer, free := newChunkBuffer(encryptedChunkSize + 1)
	require.Len(t, buffer, encryptedChunkSize+1)
	buffer[0], buffer[len(buffer)-1] = 1, 2
	assert.Equal(t, byte(1), buffer[0])
	assert.Equal(t, byte(2), buffer[len(buffer)-1])
	left, err := filepath.Glob(filepath.Join(dir, "*"))
	require.NoError(t, err)
	assert.Empty(t, left, "the file behind the buffer has no name")
	free()
}

func TestNewChunkBufferWithoutATempFile(t *testing.T) {
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))

	_, err := mapTempFile(10)
	require.Error(t, err)
	buffer, free := newChunkBuffer(10)
	require.Len(t, buffer, 10)
	buffer[9] = 1
	free()
}
