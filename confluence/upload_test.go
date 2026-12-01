package confluence

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// newTestStorage returns a file-based storage ClientImpl rooted at dir. It uses in-memory piece
// completion so the test temporary directory can be removed on Windows, where completion DB files
// stay open.
func newTestStorage(t *testing.T, dir string) storage.ClientImpl {
	t.Helper()
	return storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   dir,
		PieceCompletion: storage.NewMapPieceCompletion(),
	})
}

// An upload request body, and the content of the file it declares.
type uploadBody struct {
	body     []byte
	fileName string
	content  []byte
	info     metainfo.Info
}

func makeUploadBody(t *testing.T, name, fileName string, content []byte) *uploadBody {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("name", name); err != nil {
		t.Fatal(err)
	}
	fw, err := mw.CreateFormFile("files", fileName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	info := metainfo.Info{
		Name:        name,
		PieceLength: metainfo.ChoosePieceLength(int64(len(content))),
		Files: []metainfo.FileInfo{{
			Length:   int64(len(content)),
			Path:     []string{fileName},
			PathUtf8: []string{fileName},
		}},
	}
	info.Pieces, err = metainfo.GeneratePieces(bytes.NewReader(content), info.PieceLength, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &uploadBody{
		body:     buf.Bytes(),
		fileName: fileName,
		content:  content,
		info:     info,
	}
}

// The info-hash an upload of this body would have. Info bytes come from the same bencode encoding
// the upload handler uses, so this matches what a completed upload would publish.
func (ub *uploadBody) infoHash(t *testing.T) metainfo.Hash {
	t.Helper()
	return metainfo.HashBytes(bencode.MustMarshal(ub.info))
}

func (ub *uploadBody) request(ctx context.Context) *http.Request {
	r := httptest.NewRequest("POST", "/upload", bytes.NewReader(ub.body))
	r = r.WithContext(ctx)
	r.Header.Set("Content-Type", "multipart/form-data; boundary="+multipartBoundary(ub.body))
	return r
}

func multipartBoundary(body []byte) string {
	line, _, ok := bytes.Cut(body, []byte("\r\n"))
	if !ok || !bytes.HasPrefix(line, []byte("--")) {
		panic("no multipart boundary found")
	}
	return string(line[2:])
}

// upload drives Handler.uploadHandler and returns its status code and body.
func upload(t *testing.T, h *Handler, ub *uploadBody) (int, []byte) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.uploadHandler(rec, ub.request(context.Background()))
	return rec.Code, rec.Body.Bytes()
}

func newTestHandler(t *testing.T, storageDir, metainfoDir string) *Handler {
	t.Helper()
	return &Handler{
		MetainfoCacheDir: &metainfoDir,
		Storage:          storage.NewClient(newTestStorage(t, storageDir)),
	}
}

func readCachedMetainfo(t *testing.T, h *Handler, ih metainfo.Hash) *metainfo.MetaInfo {
	t.Helper()
	mi, err := h.cachedMetaInfo(ih)
	if err != nil {
		t.Fatalf("reading cached metainfo: %v", err)
	}
	return mi
}

func mustUpload(t *testing.T, h *Handler, ub *uploadBody) *metainfo.MetaInfo {
	t.Helper()
	code, body := upload(t, h, ub)
	if code != http.StatusOK {
		t.Fatalf("upload status: got %v, body: %q", code, body)
	}
	mi, err := metainfo.Load(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("parsing uploaded metainfo: %v", err)
	}
	return mi
}

func TestUploadThenDataMatches(t *testing.T) {
	storageDir := t.TempDir()
	h := newTestHandler(t, storageDir, t.TempDir())

	content := bytes.Repeat([]byte("confluence upload test data. "), 1000)
	ub := makeUploadBody(t, "test", "content.txt", content)
	mi := mustUpload(t, h, ub)
	ih := mi.HashInfoBytes()

	if cached := readCachedMetainfo(t, h, ih); cached == nil {
		t.Fatal("expected metainfo to be cached after a successful upload")
	}

	// Serve the file back through a torrent client over the same storage.
	cfg := torrent.NewDefaultClientConfig()
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableIPv6 = true
	cfg.DefaultStorage = newTestStorage(t, storageDir)
	tc, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tc.Close()
	h.TC = tc
	h.TorrentGrace = 0

	srv := httptest.NewServer(h)
	defer srv.Close()
	resp, err := http.Get(fmt.Sprintf("%s/data?ih=%s&path=%s", srv.URL, ih.HexString(), ub.fileName))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("data status: %v, body: %q", resp.StatusCode, got)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("data mismatch: got %d bytes, want %d", len(got), len(content))
	}
}

func TestUploadCanceledMidStorageLeavesNoMetainfoAndRetryWorks(t *testing.T) {
	storageDir := t.TempDir()
	h := newTestHandler(t, storageDir, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Cancel the request after the first piece is written, simulating a client disconnect partway
	// through a multi-piece upload.
	cancelStorage := &cancelAfterWritesStorage{
		ClientImpl: newTestStorage(t, storageDir),
		after:      1,
		cancel:     cancel,
	}
	h.Storage = storage.NewClient(cancelStorage)

	content := bytes.Repeat([]byte("0123456789abcdef"), 20_000) // multiple pieces
	ub := makeUploadBody(t, "test", "content.txt", content)
	ih := ub.infoHash(t)
	rec := httptest.NewRecorder()
	h.uploadHandler(rec, ub.request(ctx))
	if rec.Code >= 200 && rec.Code < 300 {
		t.Fatalf("canceled upload returned success status %v", rec.Code)
	}
	if got := cancelStorage.numWrites(); got < 1 {
		t.Fatalf("expected at least one piece write before cancellation, got %v", got)
	}
	if cached := readCachedMetainfo(t, h, ih); cached != nil {
		t.Fatal("canceled upload left a cached metainfo")
	}

	// A fresh upload of the same content must succeed and publish the same info bytes.
	cancelStorage.stopCanceling()
	miRetry := mustUpload(t, h, ub)
	if !bytes.Equal(miRetry.InfoBytes, bencode.MustMarshal(ub.info)) {
		t.Fatal("retried upload produced different info bytes")
	}
	if cached := readCachedMetainfo(t, h, ih); cached == nil {
		t.Fatal("expected metainfo after successful retry")
	}
}

func TestUploadStorageFailureReturnsErrorAndLeavesNoMetainfo(t *testing.T) {
	storageDir := t.TempDir()
	h := newTestHandler(t, storageDir, t.TempDir())
	h.Storage = storage.NewClient(failingStorage{
		ClientImpl:  newTestStorage(t, storageDir),
		failWriteAt: func(metainfo.Hash) bool { return true },
	})

	content := bytes.Repeat([]byte("failure test data "), 5000)
	ub := makeUploadBody(t, "test", "content.txt", content)
	ih := ub.infoHash(t)
	code, body := upload(t, h, ub)
	if code >= 200 && code < 300 {
		t.Fatalf("failed upload returned success status %v, body: %q", code, body)
	}
	if cached := readCachedMetainfo(t, h, ih); cached != nil {
		t.Fatal("failed upload left a cached metainfo")
	}

	// Re-upload with working storage must succeed despite anything the failure left behind.
	h.Storage = storage.NewClient(newTestStorage(t, storageDir))
	mustUpload(t, h, ub)
	if cached := readCachedMetainfo(t, h, ih); cached == nil {
		t.Fatal("expected metainfo after successful re-upload")
	}
}

func TestConcurrentUploadsDoNotInterfere(t *testing.T) {
	storageDir := t.TempDir()
	h := newTestHandler(t, storageDir, t.TempDir())
	// Fail all writes for one of the two infohashes. The other upload must still succeed, and the
	// failed one must not remove the successful one's metainfo or pieces.
	var (
		failMu sync.Mutex
		failIH metainfo.Hash
		armed  bool
	)
	h.Storage = storage.NewClient(failingStorage{
		ClientImpl: newTestStorage(t, storageDir),
		failWriteAt: func(ih metainfo.Hash) bool {
			failMu.Lock()
			defer failMu.Unlock()
			return armed && ih == failIH
		},
	})

	badUB := makeUploadBody(t, "bad", "bad.txt", bytes.Repeat([]byte("bad upload "), 4000))
	goodUB := makeUploadBody(t, "good", "good.txt", bytes.Repeat([]byte("good upload "), 4000))
	badIH := badUB.infoHash(t)
	goodIH := goodUB.infoHash(t)
	failMu.Lock()
	failIH = badIH
	armed = true
	failMu.Unlock()

	var wg sync.WaitGroup
	var badCode, goodCode int
	var goodBody []byte
	wg.Add(2)
	go func() {
		defer wg.Done()
		badCode, _ = upload(t, h, badUB)
	}()
	go func() {
		defer wg.Done()
		goodCode, goodBody = upload(t, h, goodUB)
	}()
	wg.Wait()

	if badCode >= 200 && badCode < 300 {
		t.Fatalf("failing upload returned success status %v", badCode)
	}
	if goodCode != http.StatusOK {
		t.Fatalf("good upload returned status %v, body: %q", goodCode, goodBody)
	}
	if cached := readCachedMetainfo(t, h, goodIH); cached == nil {
		t.Fatal("successful upload's metainfo is missing")
	}
	if cached := readCachedMetainfo(t, h, badIH); cached != nil {
		t.Fatal("failed upload left a metainfo")
	}
	gotMI, err := metainfo.Load(bytes.NewReader(goodBody))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotMI.InfoBytes, bencode.MustMarshal(goodUB.info)) {
		t.Fatal("successful upload returned another upload's metainfo")
	}
}

// Wraps a storage ClientImpl, failing WriteAt for selected torrents.
type failingStorage struct {
	storage.ClientImpl
	failWriteAt func(ih metainfo.Hash) bool
}

func (me failingStorage) OpenTorrent(
	ctx context.Context, info *metainfo.Info, ih metainfo.Hash,
) (storage.TorrentImpl, error) {
	ti, err := me.ClientImpl.OpenTorrent(ctx, info, ih)
	if err != nil {
		return ti, err
	}
	fail := me.failWriteAt(ih)
	pieceWithHash := ti.PieceWithHash
	piece := ti.Piece
	wrap := func(p storage.PieceImpl) storage.PieceImpl {
		return failingPiece{PieceImpl: p, fail: fail}
	}
	if pieceWithHash != nil {
		ti.PieceWithHash = func(mp metainfo.Piece, hash g.Option[[]byte]) storage.PieceImpl {
			return wrap(pieceWithHash(mp, hash))
		}
	} else {
		ti.Piece = func(mp metainfo.Piece) storage.PieceImpl {
			return wrap(piece(mp))
		}
	}
	return ti, nil
}

type failingPiece struct {
	storage.PieceImpl
	fail bool
}

func (me failingPiece) WriteAt(b []byte, off int64) (int, error) {
	if me.fail {
		return 0, fmt.Errorf("injected storage write failure")
	}
	return me.PieceImpl.WriteAt(b, off)
}

// Wraps a storage ClientImpl, canceling a context after a number of piece writes.
type cancelAfterWritesStorage struct {
	storage.ClientImpl
	after  int
	cancel context.CancelFunc
	mu     sync.Mutex
	writes int
	done   bool
}

func (me *cancelAfterWritesStorage) numWrites() int {
	me.mu.Lock()
	defer me.mu.Unlock()
	return me.writes
}

func (me *cancelAfterWritesStorage) stopCanceling() {
	me.mu.Lock()
	defer me.mu.Unlock()
	me.done = true
	me.cancel = func() {}
}

func (me *cancelAfterWritesStorage) OpenTorrent(
	ctx context.Context, info *metainfo.Info, ih metainfo.Hash,
) (storage.TorrentImpl, error) {
	ti, err := me.ClientImpl.OpenTorrent(ctx, info, ih)
	if err != nil {
		return ti, err
	}
	pieceWithHash := ti.PieceWithHash
	piece := ti.Piece
	wrap := func(p storage.PieceImpl) storage.PieceImpl {
		return &cancelPiece{PieceImpl: p, s: me}
	}
	if pieceWithHash != nil {
		ti.PieceWithHash = func(mp metainfo.Piece, hash g.Option[[]byte]) storage.PieceImpl {
			return wrap(pieceWithHash(mp, hash))
		}
	} else {
		ti.Piece = func(mp metainfo.Piece) storage.PieceImpl {
			return wrap(piece(mp))
		}
	}
	return ti, nil
}

type cancelPiece struct {
	storage.PieceImpl
	s *cancelAfterWritesStorage
}

func (me *cancelPiece) WriteAt(b []byte, off int64) (int, error) {
	n, err := me.PieceImpl.WriteAt(b, off)
	me.s.mu.Lock()
	me.s.writes++
	shouldCancel := !me.s.done && me.s.writes >= me.s.after
	cancel := me.s.cancel
	me.s.mu.Unlock()
	if shouldCancel {
		cancel()
	}
	return n, err
}
