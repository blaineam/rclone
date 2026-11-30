package filen

// A process that may only restore saved sessions is one with very little
// memory: the iOS File Provider extension is killed at about 20 MB, with only a
// few of them free once rclone has started. The SDK's own paths need more than
// that:
//
//   - finding anything by path lists every folder on the way, and listing holds
//     the whole reply, a second copy of its data and the decoded form of both
//     before the first entry is looked at;
//   - downloading reads each 1 MiB chunk into a buffer which grows as it is
//     read, leaving the smaller ones behind, and every download in progress
//     does so at once, as does every listing, each on a connection of its own.
//
// So such a process reads listings one entry at a time, keeps only what it was
// asked for, and downloads through one buffer per reader, in a mapped file so
// that it doesn't count against the limit. Listings and chunks are requested
// one at a time.

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	sdk "github.com/FilenCloudDienste/filen-sdk-go/filen"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/client"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/crypto"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/types"
	"github.com/FilenCloudDienste/filen-sdk-go/filen/util"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fshttp"
	"github.com/zeebo/blake3"
)

// lowMemory reports whether this process has to use the paths in this file.
func lowMemory() bool {
	return os.Getenv(savedSessionsOnlyEnv) == "true"
}

// account is the SDK's client. In a low memory process its path lookups,
// listings and downloads are the ones in this file.
type account struct {
	*sdk.Filen
	lowMem       bool
	lowMemClient *http.Client // nil but in tests
}

func newAccount(signedIn *sdk.Filen) *account {
	return &account{Filen: signedIn, lowMem: lowMemory()}
}

type lowMemFile struct {
	UUID      string                       `json:"uuid"`
	Metadata  crypto.EncryptedString       `json:"metadata"`
	Chunks    int64                        `json:"chunks"`
	Bucket    string                       `json:"bucket"`
	Region    string                       `json:"region"`
	Parent    string                       `json:"parent"`
	Version   crypto.FileEncryptionVersion `json:"version"`
	Favorited int                          `json:"favorited"`
}

type lowMemDirectory struct {
	UUID      string                 `json:"uuid"`
	Metadata  crypto.EncryptedString `json:"name"` // the name is the metadata
	Parent    string                 `json:"parent"`
	Color     types.DirColor         `json:"color"`
	Timestamp int64                  `json:"timestamp"`
	Favorited int                    `json:"favorited"`
}

func (a *account) decodeFile(wire *lowMemFile) (*types.File, error) {
	plain, err := a.DecryptMeta(wire.Metadata)
	if err != nil {
		return nil, fmt.Errorf("decrypting file metadata: %w", err)
	}
	var metadata types.FileMetadata
	if err := json.Unmarshal([]byte(plain), &metadata); err != nil {
		return nil, fmt.Errorf("reading file metadata: %w", err)
	}
	key, err := crypto.MakeEncryptionKeyFromUnknownStr(metadata.Key)
	if err != nil {
		return nil, fmt.Errorf("reading file key: %w", err)
	}
	return &types.File{
		IncompleteFile: types.IncompleteFile{
			UUID:          wire.UUID,
			Name:          metadata.Name,
			MimeType:      metadata.MimeType,
			EncryptionKey: *key,
			Created:       util.TimestampToTime(int64(metadata.Created)),
			LastModified:  util.TimestampToTime(int64(metadata.LastModified)),
			ParentUUID:    wire.Parent,
		},
		Size:      metadata.Size,
		Favorited: wire.Favorited == 1,
		Region:    wire.Region,
		Bucket:    wire.Bucket,
		Chunks:    wire.Chunks,
		Hash:      metadata.Hash,
		Version:   wire.Version,
	}, nil
}

func (a *account) decodeDirectory(wire *lowMemDirectory) (*types.Directory, error) {
	plain, err := a.DecryptMeta(wire.Metadata)
	if err != nil {
		return nil, fmt.Errorf("decrypting folder metadata: %w", err)
	}
	var metadata types.DirectoryMetaData
	if err := json.Unmarshal([]byte(plain), &metadata); err != nil {
		return nil, fmt.Errorf("reading folder metadata: %w", err)
	}
	created := metadata.Creation
	if created == 0 {
		created = wire.Timestamp
	}
	return &types.Directory{
		UUID:       wire.UUID,
		Name:       metadata.Name,
		ParentUUID: wire.Parent,
		Color:      wire.Color,
		Created:    util.TimestampToTime(int64(created)),
		Favorited:  wire.Favorited == 1,
	}, nil
}

func (a *account) lowMemDo(ctx context.Context, method, url string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+a.Client.APIKey)
	request.Header.Set("Content-Type", "application/json")
	httpClient := a.lowMemClient
	if httpClient == nil {
		// not fshttp.NewClient, which brings a pool of connections of its own:
		// each request would open one and leave it open
		httpClient = &http.Client{Transport: fshttp.NewTransport(ctx)}
	}
	response, err := httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("filen: %s: %w", url, err)
	}
	return response, nil
}

// expectDelim reads the next token of decoder, which must be delim.
func expectDelim(decoder *json.Decoder, delim json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != delim {
		return fmt.Errorf("expected %q, got %v", delim, token)
	}
	return nil
}

// eachMember calls member for each key of the object decoder is about to read.
// member must consume the value.
func eachMember(decoder *json.Decoder, member func(key string) error) error {
	if err := expectDelim(decoder, '{'); err != nil {
		return err
	}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return fmt.Errorf("expected a key, got %v", token)
		}
		if err := member(key); err != nil {
			return err
		}
	}
	return expectDelim(decoder, '}')
}

// eachElement decodes the array decoder is about to read one element at a time.
func eachElement[T any](decoder *json.Decoder, element func(*T) error) error {
	if err := expectDelim(decoder, '['); err != nil {
		return err
	}
	for decoder.More() {
		var value T
		if err := decoder.Decode(&value); err != nil {
			return err
		}
		if err := element(&value); err != nil {
			return err
		}
	}
	return expectDelim(decoder, ']')
}

// streamDirectory reads the contents of directory, handing over one entry at a
// time. The entries are only to be trusted if it returns nil.
func (a *account) streamDirectory(ctx context.Context, directory types.DirectoryInterface,
	onFile func(*types.File), onDirectory func(*types.Directory)) error {
	body, err := json.Marshal(map[string]string{"uuid": directory.GetUUID()})
	if err != nil {
		return err
	}
	release, err := takeSlot(ctx)
	if err != nil {
		return err
	}
	defer release()
	response, err := a.lowMemDo(ctx, http.MethodPost, client.GatewayURL("/v3/dir/content"), strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	defer fs.CheckClose(response.Body, &err)

	var (
		status         bool
		message, code  string
		sawData        bool
		discardedValue json.RawMessage
	)
	decoder := json.NewDecoder(response.Body)
	err = eachMember(decoder, func(key string) error {
		switch key {
		case "status":
			return decoder.Decode(&status)
		case "message":
			return decoder.Decode(&message)
		case "code":
			return decoder.Decode(&code)
		case "data":
			sawData = true
			return eachMember(decoder, func(key string) error {
				switch key {
				case "uploads":
					return eachElement(decoder, func(wire *lowMemFile) error {
						file, err := a.decodeFile(wire)
						if err != nil {
							return err
						}
						onFile(file)
						return nil
					})
				case "folders":
					return eachElement(decoder, func(wire *lowMemDirectory) error {
						found, err := a.decodeDirectory(wire)
						if err != nil {
							return err
						}
						onDirectory(found)
						return nil
					})
				}
				return decoder.Decode(&discardedValue)
			})
		}
		return decoder.Decode(&discardedValue)
	})
	if err != nil {
		return fmt.Errorf("filen: reading folder (HTTP %d): %w", response.StatusCode, err)
	}
	if !status {
		return fmt.Errorf("filen: reading folder: response error: %s %s", message, code)
	}
	if !sawData {
		return errors.New("filen: reading folder: no data in response")
	}
	return nil
}

// nameMatch keeps the entry called name from those offered to it, preferring
// an exact match over one which differs only in case, as the SDK does.
type nameMatch[T types.FileSystemObject] struct {
	name         string
	item         T
	found, exact bool
}

func (m *nameMatch[T]) offer(item T) {
	switch {
	case m.exact:
	case item.GetName() == m.name:
		m.item, m.found, m.exact = item, true, true
	case !m.found && sdk.NamesEqual(item.GetName(), m.name):
		m.item, m.found = item, true
	}
}

// findItem is sdk.Filen.FindItem, keeping only the entries on the way. It
// returns nil, nil if there is nothing at path.
func (a *account) findItem(ctx context.Context, path string) (types.FileSystemObject, error) {
	var current types.DirectoryInterface = &a.BaseFolder
	segments := strings.FieldsFunc(path, func(r rune) bool { return r == '/' })
	if len(segments) == 0 {
		return current, nil
	}
	for i, segment := range segments {
		last := i == len(segments)-1
		file := nameMatch[*types.File]{name: segment}
		directory := nameMatch[*types.Directory]{name: segment}
		err := a.streamDirectory(ctx, current, func(entry *types.File) {
			// a path through a file doesn't exist
			if last {
				file.offer(entry)
			}
		}, directory.offer)
		if err != nil {
			return nil, err
		}
		switch {
		case file.found:
			return file.item, nil
		case directory.found && last:
			return directory.item, nil
		case directory.found:
			current = directory.item
		default:
			return nil, nil
		}
	}
	return nil, nil
}

// FindFile is sdk.Filen.FindFile
func (a *account) FindFile(ctx context.Context, path string) (*types.File, error) {
	if !a.lowMem {
		return a.Filen.FindFile(ctx, path)
	}
	item, err := a.findItem(ctx, path)
	if err != nil || item == nil {
		return nil, err
	}
	file, ok := item.(*types.File)
	if !ok {
		return nil, fs.ErrorIsDir
	}
	return file, nil
}

// FindDirectory is sdk.Filen.FindDirectory
func (a *account) FindDirectory(ctx context.Context, path string) (types.DirectoryInterface, error) {
	if !a.lowMem {
		return a.Filen.FindDirectory(ctx, path)
	}
	item, err := a.findItem(ctx, path)
	if err != nil || item == nil {
		return nil, err
	}
	directory, ok := item.(types.DirectoryInterface)
	if !ok {
		return nil, fs.ErrorIsFile
	}
	return directory, nil
}

// FindDirectoryOrCreate is sdk.Filen.FindDirectoryOrCreate
func (a *account) FindDirectoryOrCreate(ctx context.Context, path string) (types.DirectoryInterface, error) {
	if !a.lowMem {
		return a.Filen.FindDirectoryOrCreate(ctx, path)
	}
	var current types.DirectoryInterface = &a.BaseFolder
	for _, segment := range strings.Split(path, "/") {
		if segment == "" || segment == "." {
			continue
		}
		match := nameMatch[*types.Directory]{name: segment}
		if err := a.streamDirectory(ctx, current, func(*types.File) {}, match.offer); err != nil {
			return nil, err
		}
		if match.found {
			current = match.item
			continue
		}
		created, err := a.Filen.CreateDirectory(ctx, current, segment)
		if err != nil {
			return nil, err
		}
		current = created
	}
	return current, nil
}

// ReadDirectory is sdk.Filen.ReadDirectory
func (a *account) ReadDirectory(ctx context.Context, directory types.DirectoryInterface) (files []*types.File, directories []*types.Directory, err error) {
	if !a.lowMem {
		return a.Filen.ReadDirectory(ctx, directory)
	}
	err = a.streamDirectory(ctx, directory,
		func(file *types.File) { files = append(files, file) },
		func(found *types.Directory) { directories = append(directories, found) })
	if err != nil {
		return nil, nil, err
	}
	return files, directories, nil
}

// requestSlot lets a low memory process have one listing or chunk on the way
// at a time, which also keeps it to few connections.
var requestSlot = make(chan struct{}, 1)

// slotPatience is how long a request waits for the slot. A caller which stops
// reading one file without closing it, to start on something else, must not
// stop for good, so after this the request goes ahead without it.
var slotPatience = 20 * time.Second

// takeSlot waits for requestSlot and returns the function which gives it back.
// That does nothing when called again, or if the slot was not obtained in time.
func takeSlot(ctx context.Context) (release func(), err error) {
	timer := time.NewTimer(slotPatience)
	defer timer.Stop()
	select {
	case requestSlot <- struct{}{}:
		return sync.OnceFunc(func() { <-requestSlot }), nil
	case <-timer.C:
		return func() {}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// encryptedChunkSize is the most a chunk of a version 2 or 3 file takes up.
const encryptedChunkSize = crypto.NonceSize + sdk.ChunkSize + 16 // 16: the GCM tag

// lowMemReader is the SDK's chunked reader with one buffer for its whole life.
type lowMemReader struct {
	ctx         context.Context
	account     *account
	file        *types.File
	hasher      hash.Hash
	buffer      []byte
	freeBuffer  func()
	chunk       []byte // what is left to hand over, inside buffer
	releaseSlot func() // gives back requestSlot, while this reader has it
	offset      int64
	read        int64
	wanted      int64
	closed      bool
	checkSum    bool
}

func (a *account) newLowMemReader(ctx context.Context, file *types.File, offset, limit int64) *lowMemReader {
	if limit == -1 {
		limit = file.Size
	} else {
		limit = min(limit, file.Size)
	}
	return &lowMemReader{
		ctx:      ctx,
		account:  a,
		file:     file,
		hasher:   blake3.New(),
		offset:   offset,
		wanted:   limit - offset,
		checkSum: offset == 0,
	}
}

func (r *lowMemReader) acquire() error {
	if r.releaseSlot != nil {
		return nil
	}
	release, err := takeSlot(r.ctx)
	if err != nil {
		return err
	}
	r.releaseSlot = release
	return nil
}

func (r *lowMemReader) release() {
	if r.releaseSlot != nil {
		r.releaseSlot()
		r.releaseSlot = nil
	}
}

// fetch downloads chunk index into the reader's buffer and decrypts it there.
func (r *lowMemReader) fetch(index int64) (plain []byte, err error) {
	url := client.EgestURL(fmt.Sprintf("/%s/%s/%s/%v", r.file.Region, r.file.Bucket, r.file.UUID, index))
	response, err := r.account.lowMemDo(r.ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	defer fs.CheckClose(response.Body, &err)
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("filen: downloading chunk %d: HTTP %s", index, response.Status)
	}
	if r.buffer == nil {
		// no bigger than the file needs; the spare byte shows a long reply
		size := min(int64(encryptedChunkSize), r.file.Size+encryptedChunkSize-sdk.ChunkSize)
		r.buffer, r.freeBuffer = newChunkBuffer(int(size + 1))
	}
	n, err := io.ReadFull(response.Body, r.buffer)
	switch {
	case err == nil:
		return nil, fmt.Errorf("filen: chunk %d is longer than a chunk can be", index)
	case !errors.Is(err, io.ErrUnexpectedEOF):
		return nil, fmt.Errorf("filen: downloading chunk %d: %w", index, err)
	}
	if n < encryptedChunkSize-sdk.ChunkSize {
		return nil, fmt.Errorf("filen: chunk %d is too short", index)
	}
	plain, err = r.file.EncryptionKey.DecryptData(r.buffer[:n])
	if err != nil {
		return nil, fmt.Errorf("filen: decrypting chunk %d: %w", index, err)
	}
	return plain, nil
}

// Read implements io.Reader
func (r *lowMemReader) Read(p []byte) (n int, err error) {
	if r.closed {
		return 0, errors.New("filen: read after close")
	}
	for n < len(p) {
		if r.read >= r.wanted {
			err = io.EOF
			break
		}
		if len(r.chunk) == 0 {
			// hand over what there is before waiting for more
			if n > 0 {
				break
			}
			if err = r.acquire(); err != nil {
				break
			}
			position := r.offset + r.read
			var plain []byte
			plain, err = r.fetch(position / sdk.ChunkSize)
			if err == nil {
				skip := position % sdk.ChunkSize
				if skip >= int64(len(plain)) {
					err = fmt.Errorf("filen: chunk %d ends early: %w", position/sdk.ChunkSize, io.ErrUnexpectedEOF)
				} else {
					r.chunk = plain[skip:]
				}
			}
			if err != nil {
				r.release()
				break
			}
		}
		copied := copy(p[n:n+int(min(int64(len(p)-n), r.wanted-r.read))], r.chunk)
		r.chunk = r.chunk[copied:]
		n += copied
		r.read += int64(copied)
		if len(r.chunk) == 0 || r.read >= r.wanted {
			r.chunk = nil
			r.release()
		}
	}
	if r.checkSum {
		_, _ = r.hasher.Write(p[:n]) // hashing cannot fail
	}
	return n, err
}

// Close implements io.Closer, checking the hash of a file read in full.
func (r *lowMemReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.chunk, r.buffer = nil, nil
	if r.freeBuffer != nil {
		r.freeBuffer()
		r.freeBuffer = nil
	}
	r.release()
	if r.checkSum && r.read == r.file.Size && r.file.Hash != "" {
		if sum := hex.EncodeToString(r.hasher.Sum(nil)); sum != r.file.Hash {
			return fmt.Errorf("hash mismatch: expected %s, got %s", r.file.Hash, sum)
		}
	}
	return nil
}

// GetDownloadReaderWithOffset reads file from offset up to limit, or to its end
// if limit is -1.
func (a *account) GetDownloadReaderWithOffset(ctx context.Context, file *types.File, offset, limit int64) io.ReadCloser {
	// version 1 files use another format, which the SDK reads
	if !a.lowMem || file.Version == 1 {
		return a.Filen.GetDownloadReaderWithOffset(ctx, file, offset, limit)
	}
	return a.newLowMemReader(ctx, file, offset, limit)
}
