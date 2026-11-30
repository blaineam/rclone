package filen

// Saved sessions, for processes too small to sign in.
//
// Signing in derives the account keys from the password, which for a version 3
// account takes 64 MiB. A process that has done it saves the signed in client,
// sealed as derived crypt keys are, and one with little memory (an iOS File
// Provider) restores that instead.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"

	sdk "github.com/FilenCloudDienste/filen-sdk-go/filen"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/crypto"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/scryptcache"
)

const (
	// savedSessionsOnlyEnv, set to "true", stops this process signing in with
	// a password.
	savedSessionsOnlyEnv = "RCLONE_FILEN_SAVED_SESSIONS_ONLY"

	sessionKind = "filen_sessions"
)

// errNoSavedSession is returned when this process may not sign in and nothing
// was saved for these credentials. The File Provider matches on "decryption
// keys not cached" to ask for the app to be opened.
var errNoSavedSession = errors.New("filen: decryption keys not cached: open this storage in the app first")

// sessionID names the saved session of one set of credentials, so a change to
// any of them leaves the old session unused.
func sessionID(email, password, apiKey string) string {
	h := sha256.New()
	for _, part := range []string{email, password, apiKey} {
		_ = binary.Write(h, binary.BigEndian, uint64(len(part)))
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// saveSession seals f for loadSession.
//
// The SDK's serialized form does not carry the two encryption versions back,
// and uploading with them unset writes files in the wrong format, so they are
// stored ahead of it.
func saveSession(id string, f *sdk.Filen) error {
	var blob bytes.Buffer
	blob.WriteByte(byte(f.FileEncryptionVersion))
	blob.WriteByte(byte(f.MetadataEncryptionVersion))
	if err := f.SerializeTo(&blob); err != nil {
		return err
	}
	return scryptcache.SaveSealed(sessionKind, id, blob.Bytes())
}

// loadSession returns the client saved as id, and whether there was one that
// could be restored in full.
func loadSession(id string) (*sdk.Filen, bool) {
	blob, ok := scryptcache.LoadSealed(sessionKind, id)
	if !ok || len(blob) < 2 || blob[0] == 0 || blob[1] == 0 {
		return nil, false
	}
	f, err := sdk.DeserializeFrom(bytes.NewReader(blob[2:]))
	if err != nil {
		return nil, false
	}
	f.FileEncryptionVersion = crypto.FileEncryptionVersion(blob[0])
	f.MetadataEncryptionVersion = crypto.MetadataEncryptionVersion(blob[1])
	return f, true
}

// connect returns a client for the account: signed in afresh, or restored from
// the saved session where this process may not sign in.
//
// Processes that may sign in always do, so what they save follows the account
// as its keys change.
func connect(ctx context.Context, email, password, apiKey string) (*sdk.Filen, error) {
	id := sessionID(email, password, apiKey)
	if os.Getenv(savedSessionsOnlyEnv) == "true" {
		if f, ok := loadSession(id); ok {
			return f, nil
		}
		return nil, errNoSavedSession
	}
	f, err := sdk.NewWithAPIKey(ctx, email, password, apiKey)
	if err != nil {
		return nil, err
	}
	if err := saveSession(id, f); err != nil {
		// Only the process that cannot sign in needs it.
		fs.Debugf(nil, "filen: session not saved: %v", err)
	}
	return f, nil
}
