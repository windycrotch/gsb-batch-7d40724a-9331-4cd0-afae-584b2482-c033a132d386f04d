package confluence

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/anacrolix/dht/v2"
	"github.com/anacrolix/log"
	"github.com/anacrolix/missinggo/v2/refclose"
	"github.com/anacrolix/squirrel"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

type Handler struct {
	Logger         *log.Logger
	TC             *torrent.Client
	TorrentGrace   time.Duration
	OnTorrentGrace func(t *torrent.Torrent)

	// Caching metainfos is worthwhile for Confluence because it provides a cache eviction
	// implemention by default. The torrent Client handles caching pieces, but doesn't cache the
	// infos. If the metainfo isn't provided each time a torrent is evicted, each new access of
	// torrent will have to wait to get the info again to be useful.

	// If non-nil, this is the directory to cache metainfos in.
	MetainfoCacheDir *string
	// A squirrel Cache to storage the metainfos. Supercedes the MetainfoCacheDir.
	MetainfoStorage *squirrel.Cache
	// Bring your own metainfo storage. Supercedes all alternatives.
	MetainfoStorageInterface MetainfoStorage

	// Called as soon as a new torrent is added, with the cached metainfo if it's found.
	OnNewTorrent func(newTorrent *torrent.Torrent, cachedMetainfo *metainfo.MetaInfo)
	DhtServers   []*dht.Server
	Storage      *storage.Client
	// Alter metainfos returned from upload handler. For example to add trackers, nodes, comments etc.
	ModifyUploadMetainfo func(mi *metainfo.MetaInfo)

	mux         http.ServeMux
	initOnce    sync.Once
	torrentRefs refclose.RefPool

	// Serializes uploads per info-hash so concurrent uploads of the same content don't clean up
	// or publish each other's pieces/metainfo. Uploads of different content never contend.
	uploadLocksMu sync.Mutex
	uploadLocks   map[metainfo.Hash]*uploadLock
}

// A per-info-hash mutual exclusion lock for uploads. refs counts holders and waiters so the map
// entry can be dropped once nobody is interested in it.
type uploadLock struct {
	sem  chan struct{}
	refs int
}

// Acquires the upload lock for the given info-hash. Waiting for the lock respects ctx, so a
// canceled request doesn't linger behind a long upload of the same content.
func (h *Handler) lockUpload(ctx context.Context, ih metainfo.Hash) (unlock func(), err error) {
	h.uploadLocksMu.Lock()
	if h.uploadLocks == nil {
		h.uploadLocks = make(map[metainfo.Hash]*uploadLock)
	}
	l, ok := h.uploadLocks[ih]
	if !ok {
		l = &uploadLock{sem: make(chan struct{}, 1)}
		h.uploadLocks[ih] = l
	}
	l.refs++
	h.uploadLocksMu.Unlock()
	select {
	case l.sem <- struct{}{}:
		return func() {
			<-l.sem
			h.releaseUploadLock(ih, l)
		}, nil
	case <-ctx.Done():
		h.releaseUploadLock(ih, l)
		return nil, ctx.Err()
	}
}

func (h *Handler) releaseUploadLock(ih metainfo.Hash, l *uploadLock) {
	h.uploadLocksMu.Lock()
	defer h.uploadLocksMu.Unlock()
	l.refs--
	if l.refs == 0 {
		delete(h.uploadLocks, ih)
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.init()
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) metainfoCacheDir() string {
	if h.MetainfoCacheDir == nil {
		return "torrents"
	}
	return *h.MetainfoCacheDir
}
