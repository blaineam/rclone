package filen

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	sdk "github.com/FilenCloudDienste/filen-sdk-go/filen"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/crypto"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/types"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/blake3"
)

// fakeFilen answers the two requests the low memory paths make.
type fakeFilen struct {
	t        *testing.T
	signedIn *sdk.Filen
	version  int
	folders  map[string]*fakeFolder // by UUID
	chunks   map[string][]byte      // by "uuid/index"
	listed   []string               // UUIDs of the folders asked for
	reply    func(body []byte) (int, []byte)
}

type fakeFolder struct {
	uploads []map[string]any
	folders []map[string]any
}

func newFakeFilen(t *testing.T, version int) (*fakeFilen, *Fs) {
	signedIn := testAccount(t, version)
	fake := &fakeFilen{t: t, signedIn: signedIn, version: version, folders: map[string]*fakeFolder{}, chunks: map[string][]byte{}}
	fake.folder(signedIn.BaseFolder.GetUUID())
	return fake, &Fs{filen: &account{Filen: signedIn, lowMem: true, lowMemClient: &http.Client{Transport: fake}}}
}

func (s *fakeFilen) folder(uuid string) *fakeFolder {
	if s.folders[uuid] == nil {
		s.folders[uuid] = &fakeFolder{}
	}
	return s.folders[uuid]
}

func (s *fakeFilen) addFolder(parent, uuid, name string) {
	metadata, err := json.Marshal(types.DirectoryMetaData{Name: name, Creation: 1700000000000})
	require.NoError(s.t, err)
	s.folder(uuid)
	s.folder(parent).folders = append(s.folder(parent).folders, map[string]any{
		"uuid": uuid, "name": s.signedIn.EncryptMeta(string(metadata)), "parent": parent, "timestamp": 1700000000,
		"color": nil, "favorited": 0,
	})
}

// addFile stores content as Filen would, in encrypted chunks.
func (s *fakeFilen) addFile(parent, uuid, name string, content []byte) {
	key, err := crypto.MakeNewFileKey(crypto.FileEncryptionVersion(s.version))
	require.NoError(s.t, err)
	sum := blake3.Sum256(content)
	chunks := 0
	for start := 0; start < len(content); start += sdk.ChunkSize {
		part := content[start:min(start+sdk.ChunkSize, len(content))]
		buffer := make([]byte, crypto.NonceSize+len(part), crypto.NonceSize+len(part)+key.Cipher.Overhead())
		copy(buffer[crypto.NonceSize:], part)
		s.chunks[uuid+"/"+strconv.Itoa(chunks)] = key.EncryptDataInPlace(buffer)
		chunks++
	}
	metadata, err := json.Marshal(types.FileMetadata{
		Name: name, Size: int64(len(content)), MimeType: "application/octet-stream",
		Key: key.ToStringWithVersion(crypto.FileEncryptionVersion(s.version)), Hash: hex.EncodeToString(sum[:]),
		LastModified: 1700000000000,
	})
	require.NoError(s.t, err)
	s.folder(parent).uploads = append(s.folder(parent).uploads, map[string]any{
		"uuid": uuid, "metadata": s.signedIn.EncryptMeta(string(metadata)), "parent": parent, "chunks": chunks,
		"region": "de-1", "bucket": "bucket", "version": s.version, "favorited": 0, "rm": "ignored", "size": len(content),
	})
}

func (s *fakeFilen) RoundTrip(request *http.Request) (*http.Response, error) {
	assert.Equal(s.t, "Bearer api-key", request.Header.Get("Authorization"))
	status, body := http.StatusOK, []byte(nil)
	if request.Method == http.MethodPost {
		var wanted struct{ UUID string }
		require.NoError(s.t, json.NewDecoder(request.Body).Decode(&wanted))
		s.listed = append(s.listed, wanted.UUID)
		folder := s.folder(wanted.UUID)
		var err error
		body, err = json.Marshal(map[string]any{
			"status": true, "message": "ok", "code": "ok", "extra": []int{1},
			"data": map[string]any{
				"uploads": append([]map[string]any{}, folder.uploads...),
				"folders": append([]map[string]any{}, folder.folders...),
				"unknown": map[string]int{"a": 1},
			},
		})
		require.NoError(s.t, err)
	} else {
		parts := strings.Split(request.URL.Path, "/")
		chunk, ok := s.chunks[parts[len(parts)-2]+"/"+parts[len(parts)-1]]
		if !ok {
			status = http.StatusNotFound
		}
		body = bytes.Clone(chunk)
	}
	if s.reply != nil {
		status, body = s.reply(body)
	}
	return &http.Response{StatusCode: status, Status: http.StatusText(status), Body: io.NopCloser(bytes.NewReader(body)), Request: request}, nil
}

func pattern(n int) []byte {
	content := make([]byte, n)
	for i := range content {
		content[i] = byte(i*7 + i>>11)
	}
	return content
}

func TestLowMemListsAndFinds(t *testing.T) {
	ctx := context.Background()
	for _, version := range []int{2, 3} {
		t.Run(fmt.Sprint("v", version), func(t *testing.T) {
			fake, f := newFakeFilen(t, version)
			root := f.filen.BaseFolder.GetUUID()
			fake.addFolder(root, "docs-uuid", "Docs")
			fake.addFolder("docs-uuid", "deep-uuid", "deep")
			fake.addFile("docs-uuid", "upper-uuid", "Report.txt", []byte("upper"))
			fake.addFile("docs-uuid", "lower-uuid", "report.txt", []byte("lower!"))
			fake.addFile("deep-uuid", "leaf-uuid", "leaf.bin", pattern(10))

			docs, err := f.filen.FindDirectory(ctx, "/docs")
			require.NoError(t, err)
			require.NotNil(t, docs)
			assert.Equal(t, "docs-uuid", docs.GetUUID(), "names which differ only in case are the same")

			files, directories, err := f.filen.ReadDirectory(ctx, docs)
			require.NoError(t, err)
			require.Len(t, files, 2)
			require.Len(t, directories, 1)
			assert.Equal(t, "Report.txt", files[0].Name)
			assert.EqualValues(t, 5, files[0].Size)
			assert.Equal(t, "docs-uuid", files[0].ParentUUID)
			assert.Equal(t, "deep", directories[0].Name)

			for path, uuid := range map[string]string{
				"Docs/report.txt":    "lower-uuid", // the exact name wins over an earlier one
				"Docs/Report.txt":    "upper-uuid",
				"Docs/REPORT.TXT":    "upper-uuid",
				"docs/deep/leaf.bin": "leaf-uuid",
			} {
				file, err := f.filen.FindFile(ctx, path)
				require.NoError(t, err, path)
				require.NotNil(t, file, path)
				assert.Equal(t, uuid, file.UUID, path)
			}

			for _, path := range []string{"missing", "Docs/missing.txt", "Docs/report.txt/inside"} {
				item, err := f.filen.findItem(ctx, path)
				require.NoError(t, err, path)
				assert.Nil(t, item, path)
			}
			_, err = f.filen.FindFile(ctx, "Docs/deep")
			assert.ErrorIs(t, err, fs.ErrorIsDir)
			_, err = f.filen.FindDirectory(ctx, "Docs/report.txt")
			assert.ErrorIs(t, err, fs.ErrorIsFile)
			top, err := f.filen.FindDirectory(ctx, "")
			require.NoError(t, err)
			assert.Equal(t, root, top.GetUUID())

			fake.listed = nil
			there, err := f.filen.FindDirectoryOrCreate(ctx, "./DOCS//deep/")
			require.NoError(t, err)
			assert.Equal(t, "deep-uuid", there.GetUUID())
			assert.Equal(t, []string{root, "docs-uuid"}, fake.listed)
		})
	}
}

// A listing is only used if all of it arrived and the server called it good.
func TestLowMemRejectsBadListings(t *testing.T) {
	fake, f := newFakeFilen(t, 2)
	fake.addFile(f.filen.BaseFolder.GetUUID(), "one-uuid", "one", []byte("1"))
	for name, reply := range map[string]func([]byte) (int, []byte){
		"refused": func([]byte) (int, []byte) {
			return 200, []byte(`{"status":false,"message":"no","code":"api_key_not_found"}`)
		},
		"cut short": func(body []byte) (int, []byte) { return 200, body[:len(body)-3] },
		"no data":   func([]byte) (int, []byte) { return 200, []byte(`{"status":true}`) },
		"not json":  func([]byte) (int, []byte) { return 502, []byte("<html>bad gateway</html>") },
	} {
		fake.reply = reply
		files, directories, err := f.filen.ReadDirectory(context.Background(), &f.filen.BaseFolder)
		assert.Error(t, err, name)
		assert.Empty(t, files, name)
		assert.Empty(t, directories, name)
		_, err = f.filen.FindFile(context.Background(), "one")
		assert.Error(t, err, name)
	}
}

func TestLowMemDownloads(t *testing.T) {
	ctx := context.Background()
	const chunk = int64(sdk.ChunkSize)
	for _, version := range []int{2, 3} {
		for _, size := range []int64{0, 1, chunk, chunk + 1, 3*chunk + 17} {
			t.Run(fmt.Sprintf("v%d/%d", version, size), func(t *testing.T) {
				fake, f := newFakeFilen(t, version)
				content := pattern(int(size))
				fake.addFile(f.filen.BaseFolder.GetUUID(), "file-uuid", "file.bin", content)
				file, err := f.filen.FindFile(ctx, "file.bin")
				require.NoError(t, err)

				reader := f.filen.GetDownloadReaderWithOffset(ctx, file, 0, -1)
				got, err := io.ReadAll(reader)
				require.NoError(t, err)
				assert.True(t, bytes.Equal(content, got), "whole file")
				require.NoError(t, reader.Close())
				require.NoError(t, reader.Close())
				assert.Empty(t, requestSlot)

				for _, span := range [][2]int64{{0, 1}, {size / 2, -1}, {chunk - 1, chunk + 1}, {size - 1, size + 100}} {
					from, to := span[0], span[1]
					if from < 0 || from >= size {
						continue
					}
					end := size
					if to >= 0 {
						end = min(to, size)
					}
					part := f.filen.GetDownloadReaderWithOffset(ctx, file, from, to)
					// small reads which straddle chunks
					var out bytes.Buffer
					_, err := io.CopyBuffer(&out, struct{ io.Reader }{part}, make([]byte, 70001))
					require.NoError(t, err, "%v", span)
					assert.True(t, bytes.Equal(content[from:end], out.Bytes()), "%v", span)
					require.NoError(t, part.Close())
					assert.Empty(t, requestSlot)
				}
			})
		}
	}
}

func TestLowMemDownloadFailures(t *testing.T) {
	ctx := context.Background()
	fake, f := newFakeFilen(t, 2)
	fake.addFile(f.filen.BaseFolder.GetUUID(), "file-uuid", "file.bin", pattern(2*sdk.ChunkSize+5))
	file, err := f.filen.FindFile(ctx, "file.bin")
	require.NoError(t, err)

	for name, reply := range map[string]func([]byte) (int, []byte){
		"http error": func(body []byte) (int, []byte) { return 500, body },
		"too long":   func([]byte) (int, []byte) { return 200, make([]byte, encryptedChunkSize+1) },
		"too short":  func([]byte) (int, []byte) { return 200, []byte("short") },
		"tampered": func(body []byte) (int, []byte) {
			body[len(body)-1] ^= 1
			return 200, body
		},
	} {
		fake.reply = reply
		reader := f.filen.GetDownloadReaderWithOffset(ctx, file, 0, -1)
		_, err := io.ReadAll(reader)
		assert.Error(t, err, name)
		assert.Empty(t, requestSlot, "a failed read holds nothing: %s", name)
		require.NoError(t, reader.Close(), name)
	}
	fake.reply = nil

	wrong := *file
	wrong.Hash = strings.Repeat("0", 64)
	reader := f.filen.GetDownloadReaderWithOffset(ctx, &wrong, 0, -1)
	_, err = io.ReadAll(reader)
	require.NoError(t, err)
	assert.ErrorContains(t, reader.Close(), "hash mismatch")

	cancelled, cancel := context.WithCancel(ctx)
	requestSlot <- struct{}{}
	cancel()
	_, err = f.filen.GetDownloadReaderWithOffset(cancelled, file, 0, -1).Read(make([]byte, 10))
	assert.ErrorIs(t, err, context.Canceled)
	<-requestSlot
}

// Only one reader holds a chunk, and one which stalls does not stop the rest.
func TestLowMemReadersTakeTurns(t *testing.T) {
	ctx := context.Background()
	fake, f := newFakeFilen(t, 2)
	content := pattern(sdk.ChunkSize + 100)
	fake.addFile(f.filen.BaseFolder.GetUUID(), "file-uuid", "file.bin", content)
	file, err := f.filen.FindFile(ctx, "file.bin")
	require.NoError(t, err)

	stalled := f.filen.GetDownloadReaderWithOffset(ctx, file, 0, -1)
	_, err = stalled.Read(make([]byte, 10))
	require.NoError(t, err)
	assert.Len(t, requestSlot, 1)

	other := f.filen.GetDownloadReaderWithOffset(ctx, file, 0, -1)
	done := make(chan []byte)
	go func() {
		got, err := io.ReadAll(other)
		assert.NoError(t, err)
		done <- got
	}()
	select {
	case <-done:
		t.Fatal("a second reader did not wait for the first")
	case <-time.After(100 * time.Millisecond):
	}
	require.NoError(t, stalled.Close())
	select {
	case got := <-done:
		assert.True(t, bytes.Equal(content, got))
	case <-time.After(10 * time.Second):
		t.Fatal("closing the first reader did not let the second go on")
	}
	require.NoError(t, other.Close())

	patience := slotPatience
	slotPatience = 20 * time.Millisecond
	defer func() { slotPatience = patience }()
	stalled = f.filen.GetDownloadReaderWithOffset(ctx, file, 0, -1)
	_, err = stalled.Read(make([]byte, 10))
	require.NoError(t, err)
	other = f.filen.GetDownloadReaderWithOffset(ctx, file, 0, -1)
	got, err := io.ReadAll(other)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(content, got))
	require.NoError(t, other.Close())
	assert.Len(t, requestSlot, 1, "going ahead without the slot leaves it with its holder")
	require.NoError(t, stalled.Close())
	assert.Empty(t, requestSlot)
}

// A process which may not sign in opens a storage from the saved session, with
// the low memory paths, and no request is needed to open its top folder.
func TestNewFsFromASavedSession(t *testing.T) {
	useTempCache(t, "device secret")
	t.Setenv(savedSessionsOnlyEnv, "true")
	config := configmap.Simple{
		"email":    "user@example.com",
		"password": obscure.MustObscure("password"),
		"api_key":  obscure.MustObscure("api-key"),
	}
	_, err := NewFs(context.Background(), "remote", "", config)
	require.ErrorIs(t, err, errNoSavedSession)

	require.NoError(t, saveSession(sessionID("user@example.com", "password", "api-key"), testAccount(t, 2)))
	opened, err := NewFs(context.Background(), "remote", "", config)
	require.NoError(t, err)
	session := opened.(*Fs).filen
	assert.True(t, session.lowMem)
	assert.Equal(t, crypto.FileEncryptionVersion(2), session.FileEncryptionVersion)

	t.Setenv(savedSessionsOnlyEnv, "")
	assert.False(t, newAccount(session.Filen).lowMem)
}

// A listing waits its turn with the downloads, and gives the slot back.
func TestLowMemListingsTakeTurns(t *testing.T) {
	fake, f := newFakeFilen(t, 2)
	fake.addFile(f.filen.BaseFolder.GetUUID(), "file-uuid", "file.bin", []byte("1"))

	requestSlot <- struct{}{}
	done := make(chan error)
	go func() {
		_, err := f.filen.FindFile(context.Background(), "file.bin")
		done <- err
	}()
	select {
	case <-done:
		t.Fatal("a listing did not wait for the slot")
	case <-time.After(100 * time.Millisecond):
	}
	<-requestSlot
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the listing did not go on")
	}
	assert.Empty(t, requestSlot)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	requestSlot <- struct{}{}
	defer func() { <-requestSlot }()
	_, _, err := f.filen.ReadDirectory(cancelled, &f.filen.BaseFolder)
	assert.ErrorIs(t, err, context.Canceled)
}
