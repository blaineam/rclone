package filen

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	sdk "github.com/FilenCloudDienste/filen-sdk-go/filen"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/crypto"
	"github.com/rclone/rclone/lib/scryptcache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testAccount is a signed-in client made without a server.
func testAccount(t *testing.T, authVersion int) *sdk.Filen {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	private, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	masterKey := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	f, err := sdk.NewFromTSConfig(sdk.TSConfig{
		Email:          "user@example.com",
		MasterKeys:     []string{masterKey},
		APIKey:         "api-key",
		PublicKey:      base64.StdEncoding.EncodeToString(x509.MarshalPKCS1PublicKey(&key.PublicKey)),
		PrivateKey:     base64.StdEncoding.EncodeToString(private),
		AuthVersion:    authVersion,
		BaseFolderUUID: "11111111-2222-3333-4444-555555555555",
	})
	require.NoError(t, err)
	if authVersion == 3 {
		// What signing in to a version 3 account sets.
		f.FileEncryptionVersion = crypto.FileEncryptionVersion(3)
		f.MetadataEncryptionVersion = crypto.MetadataEncryptionVersion(3)
	}
	return f
}

func useTempCache(t *testing.T, secret string) string {
	t.Helper()
	dir := t.TempDir()
	scryptcache.SetCacheDir(dir)
	scryptcache.SetEncryptionPassword(secret)
	t.Cleanup(func() {
		scryptcache.SetCacheDir("")
		scryptcache.SetEncryptionPassword("")
	})
	return dir
}

func TestSavedSessionRestoresWhatSigningInSet(t *testing.T) {
	for _, authVersion := range []int{2, 3} {
		useTempCache(t, "device secret")
		signedIn := testAccount(t, authVersion)
		id := sessionID("user@example.com", "password", "api-key")
		require.NoError(t, saveSession(id, signedIn))

		restored, ok := loadSession(id)
		require.True(t, ok)
		// The SDK's own restore leaves both versions at zero.
		assert.Equal(t, signedIn.FileEncryptionVersion, restored.FileEncryptionVersion)
		assert.Equal(t, signedIn.MetadataEncryptionVersion, restored.MetadataEncryptionVersion)
		assert.Equal(t, signedIn.AuthVersion, restored.AuthVersion)
		assert.Equal(t, signedIn.HMACKey, restored.HMACKey)
		assert.Equal(t, signedIn.DEK.Bytes, restored.DEK.Bytes)
		assert.Equal(t, signedIn.Client.APIKey, restored.Client.APIKey)
		assert.Equal(t, signedIn.BaseFolder.GetUUID(), restored.BaseFolder.GetUUID())
		assert.True(t, signedIn.PrivateKey.Equal(&restored.PrivateKey))
		require.Equal(t, len(signedIn.MasterKeys), len(restored.MasterKeys))
		for i := range signedIn.MasterKeys {
			assert.Equal(t, signedIn.MasterKeys[i].Bytes, restored.MasterKeys[i].Bytes)
		}
	}
}

func TestSavedSessionIsSealedAndTiedToTheCredentials(t *testing.T) {
	dir := useTempCache(t, "device secret")
	id := sessionID("user@example.com", "password", "api-key")
	require.NoError(t, saveSession(id, testAccount(t, 2)))

	var files [][]byte
	require.NoError(t, filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			data, readErr := os.ReadFile(path)
			files = append(files, data)
			return readErr
		}
		return err
	}))
	require.Len(t, files, 1)
	assert.NotContains(t, string(files[0]), "api-key")
	assert.NotContains(t, string(files[0]), "user@example.com")

	for _, other := range []string{
		sessionID("user@example.com", "new password", "api-key"),
		sessionID("user@example.com", "password", "new-api-key"),
		sessionID("other@example.com", "password", "api-key"),
		// The parts are separated, so they cannot run together.
		sessionID("user@example.compassword", "", "api-key"),
	} {
		_, ok := loadSession(other)
		assert.False(t, ok)
	}

	scryptcache.SetEncryptionPassword("another secret")
	_, ok := loadSession(id)
	assert.False(t, ok)
	// A reader that cannot open the file leaves it for one that can.
	scryptcache.SetEncryptionPassword("device secret")
	_, ok = loadSession(id)
	assert.True(t, ok)
}

func TestSavedSessionsOnlyNeverSignsIn(t *testing.T) {
	useTempCache(t, "device secret")
	t.Setenv(savedSessionsOnlyEnv, "true")
	_, err := connect(context.Background(), "user@example.com", "password", "api-key")
	require.ErrorIs(t, err, errNoSavedSession)
	// The File Provider recognises the error by these words.
	assert.Contains(t, err.Error(), "decryption keys not cached")

	require.NoError(t, saveSession(sessionID("user@example.com", "password", "api-key"), testAccount(t, 3)))
	f, err := connect(context.Background(), "user@example.com", "password", "api-key")
	require.NoError(t, err)
	assert.Equal(t, crypto.FileEncryptionVersion(3), f.FileEncryptionVersion)
}

func TestASessionThatCannotBeRestoredInFullIsNotUsed(t *testing.T) {
	useTempCache(t, "device secret")
	for name, blob := range map[string][]byte{
		"empty":               {},
		"versions only":       {2},
		"no file version":     {0, 2, 1, 2, 3},
		"no metadata version": {2, 0, 1, 2, 3},
		"not a session":       {2, 2, 1, 2, 3},
	} {
		require.NoError(t, scryptcache.SaveSealed(sessionKind, name, blob))
		_, ok := loadSession(name)
		assert.False(t, ok, name)
	}
}

func TestSavingNeedsTheCache(t *testing.T) {
	assert.Error(t, saveSession("id", testAccount(t, 2)))
}
