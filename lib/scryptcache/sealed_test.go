package scryptcache

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSealedNeedsADirectoryAndAPassword(t *testing.T) {
	t.Cleanup(func() { SetCacheDir(""); SetEncryptionPassword("") })
	for _, setup := range []struct{ dir, password string }{{"", "p"}, {t.TempDir(), ""}, {"", ""}} {
		SetCacheDir(setup.dir)
		SetEncryptionPassword(setup.password)
		assert.Error(t, SaveSealed("kind", "id", []byte("x")))
		_, ok := LoadSealed("kind", "id")
		assert.False(t, ok)
	}
}

func TestSealedRoundTripReplacementAndDamage(t *testing.T) {
	t.Cleanup(func() { SetCacheDir(""); SetEncryptionPassword("") })
	dir := t.TempDir()
	SetCacheDir(dir)
	SetEncryptionPassword("p")
	_, ok := LoadSealed("kind", "id")
	assert.False(t, ok)
	require.NoError(t, SaveSealed("kind", "id", []byte("first")))
	require.NoError(t, SaveSealed("kind", "id", []byte("second")))
	got, ok := LoadSealed("kind", "id")
	require.True(t, ok)
	assert.Equal(t, "second", string(got))
	_, ok = LoadSealed("other kind", "id")
	assert.False(t, ok)

	files, err := filepath.Glob(filepath.Join(dir, "kind", "*"))
	require.NoError(t, err)
	require.Len(t, files, 1, "no temporary file is left behind")
	data, err := os.ReadFile(files[0])
	require.NoError(t, err)
	for _, damaged := range [][]byte{data[:len(data)-1], append(data[:len(data)-1:len(data)-1], data[len(data)-1]^1), nil} {
		require.NoError(t, os.WriteFile(files[0], damaged, 0o600))
		_, ok = LoadSealed("kind", "id")
		assert.False(t, ok)
	}
}

func TestSealedReportsWhatItCannotWrite(t *testing.T) {
	t.Cleanup(func() { SetCacheDir(""); SetEncryptionPassword("") })
	blocker := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	SetCacheDir(blocker)
	SetEncryptionPassword("p")
	assert.Error(t, SaveSealed("kind", "id", []byte("x")))

	dir := t.TempDir()
	SetCacheDir(dir)
	require.NoError(t, SaveSealed("kind", "id", []byte("x")))
	files, err := filepath.Glob(filepath.Join(dir, "kind", "*"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.NoError(t, os.Remove(files[0]))
	require.NoError(t, os.MkdirAll(filepath.Join(files[0], "in the way"), 0o700))
	assert.Error(t, SaveSealed("kind", "id", []byte("x")))
}
