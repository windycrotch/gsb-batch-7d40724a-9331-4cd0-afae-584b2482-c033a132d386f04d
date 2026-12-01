package confluence

import (
	"bytes"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/anacrolix/missinggo/v2/httptoo"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/types/infohash"
)

// Path is the given request path.
func torrentFileByPath(t *torrent.Torrent, path_ string) *torrent.File {
	for _, f := range t.Files() {
		if f.DisplayPath() == path_ {
			return f
		}
	}
	return nil
}

func (h *Handler) saveTorrentFile(t *torrent.Torrent) error {
	return h.saveMetaInfo(t.Metainfo(), t.InfoHash())
}

// Take info-hash separately in case we don't have the info-bytes.
func (h *Handler) saveMetaInfo(mi metainfo.MetaInfo, ih infohash.T) error {
	var miBuf bytes.Buffer
	err := mi.Write(&miBuf)
	if err != nil {
		return err
	}
	if h.MetainfoStorageInterface != nil {
		return h.MetainfoStorageInterface.Put(ih, miBuf.Bytes())
	}
	key := path.Join(h.metainfoCacheDir(), ih.HexString()+".torrent")
	if h.MetainfoStorage != nil {
		return h.MetainfoStorage.Put(key, miBuf.Bytes())
	}
	return writeFileAtomic(filepath.FromSlash(key), miBuf.Bytes())
}

// Writes data to a temporary file in the destination directory and renames it into place, so
// readers never observe a partially written file and a failed write leaves no file at all.
func writeFileAtomic(fp string, data []byte) (err error) {
	dir := filepath.Dir(fp)
	err = os.MkdirAll(dir, 0o750)
	if err != nil {
		return
	}
	f, err := os.CreateTemp(dir, filepath.Base(fp)+".tmp*")
	if err != nil {
		return
	}
	tmpName := f.Name()
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(tmpName)
		}
	}()
	_, err = f.Write(data)
	if err != nil {
		return
	}
	err = f.Sync()
	if err != nil {
		return
	}
	err = f.Close()
	if err != nil {
		return
	}
	err = os.Rename(tmpName, fp)
	if err != nil {
		os.Remove(tmpName)
	}
	return
}

func ServeTorrent(w http.ResponseWriter, r *http.Request, t *torrent.Torrent) {
	select {
	case <-t.GotInfo():
	case <-r.Context().Done():
		return
	}
	ServeTorrentReader(w, r, t.NewReader(), t.Name())
}

func ServeTorrentReader(w http.ResponseWriter, r *http.Request, tr torrent.Reader, name string) {
	tr.SetContext(r.Context())
	defer tr.Close()
	http.ServeContent(w, r, name, time.Time{}, tr)
}

func ServeFile(w http.ResponseWriter, r *http.Request, t *torrent.Torrent, _path string) {
	select {
	case <-r.Context().Done():
		http.Error(w, "request canceled", httptoo.StatusClientCancelledRequest)
		return
	case <-t.GotInfo():
	}
	tf := torrentFileByPath(t, _path)
	if tf == nil {
		http.Error(w, "file not found", http.StatusNotFound)
		return
	}
	// w.Header().Set("ETag", httptoo.EncodeQuotedString(fmt.Sprintf("%s/%s", t.InfoHash().HexString(), _path)))
	ServeTorrentReader(w, r, tf.NewReader(), _path)
}
