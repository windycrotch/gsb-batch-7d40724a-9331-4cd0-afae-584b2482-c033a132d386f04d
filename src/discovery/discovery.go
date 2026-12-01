package discovery

/**
 * discovery.go - discovery
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/logging"
)

/**
 * Registry of factory methods for Discoveries
 */
var registry = make(map[string]func(config.DiscoveryConfig) interface{})

/**
 * Initialize type registry
 */
func init() {
	registry["static"] = NewStaticDiscovery
	registry["srv"] = NewSrvDiscovery
	registry["docker"] = NewDockerDiscovery
	registry["json"] = NewJsonDiscovery
	registry["exec"] = NewExecDiscovery
	registry["plaintext"] = NewPlaintextDiscovery
	registry["consul"] = NewConsulDiscovery
	registry["lxd"] = NewLXDDiscovery
}

/**
 * Create new Discovery based on strategy
 */
func New(strategy string, cfg config.DiscoveryConfig) *Discovery {
	return registry[strategy](cfg).(*Discovery)
}

/**
 * Fetch func for pullig backends
 */
type FetchFunc func(config.DiscoveryConfig) (*[]core.Backend, error)

/**
 * Options for pull discovery
 */
type DiscoveryOpts struct {
	RetryWaitDuration time.Duration
}

/**
 * Discovery
 */
type Discovery struct {

	/**
	 * Cached backends
	 */
	backends *[]core.Backend

	/**
	 * Function to fetch / discovery backends
	 */
	fetch FetchFunc

	/**
	 * Options for fetch
	 */
	opts DiscoveryOpts

	/**
	 * Discovery configuration
	 */
	cfg config.DiscoveryConfig

	/**
	 * Channel where to push newly discovered backends
	 */
	out chan ([]core.Backend)

	/**
	 * Channel for stopping discovery
	 */
	stop chan bool

	/**
	 * Closed when the discovery goroutine has finished
	 */
	done chan struct{}

	/**
	 * Lifecycle flags
	 */
	started  uint32
	stopped  uint32
	stopOnce sync.Once

	/**
	 * Signals that the discovery goroutine has fully stopped
	 */
	Done chan struct{}
}

/**
 * Pull / fetch backends loop
 */
func (this *Discovery) Start() {

	log := logging.For("discovery")

	if !atomic.CompareAndSwapUint32(&this.started, 0, 1) {
		return
	}

	this.out = make(chan []core.Backend)
	this.stop = make(chan bool)

	if this.done == nil {
		this.done = make(chan struct{})
	}
	this.Done = this.done

	// Prepare interval
	interval, err := time.ParseDuration(this.cfg.Interval)
	if err != nil {
		log.Fatal(err)
	}

	// TODO: rewrite with channels for stop
	go func() {
		defer close(this.done)

		for {
			backends, err := this.fetch(this.cfg)

			select {
			case <-this.stop:
				log.Info("Stopping discovery ", this.cfg)
				return
			default:
			}

			if err != nil {
				log.Error(this.cfg.Kind, " error ", err, " retrying in ", this.opts.RetryWaitDuration.String())
				log.Info("Applying failpolicy ", this.cfg.Failpolicy)

				if this.cfg.Failpolicy == "setempty" {
					this.backends = &[]core.Backend{}
					if !this.send() {
						log.Info("Stopping discovery ", this.cfg)
						return
					}
				}

				if !this.wait(this.opts.RetryWaitDuration) {
					log.Info("Stopping discovery ", this.cfg)
					return
				}

				continue
			}

			// cache
			this.backends = backends
			if !this.send() {
				log.Info("Stopping discovery ", this.cfg)
				return
			}

			// exit gorouting if no cacheTtl
			// used for static discovery
			if interval == 0 {
				return
			}

			if !this.wait(interval) {
				log.Info("Stopping discovery ", this.cfg)
				return
			}
		}
	}()
}

func (this *Discovery) send() bool {
	// out if not stopped
	select {
	case <-this.stop:
		return false
	default:
	}

	select {
	case this.out <- *this.backends:
		return true
	case <-this.stop:
		return false
	}
}

/**
 * wait waits for interval or stop
 * returns true if waiting was successfull
 * return false if waiting was interrupted with stop
 */
func (this *Discovery) wait(interval time.Duration) bool {

	t := time.NewTimer(interval)

	select {
	case <-t.C:
		return true

	case <-this.stop:
		if !t.Stop() {
			<-t.C
		}
		return false
	}

}

/**
 * Stop discovery
 */
func (this *Discovery) Stop() {
	this.stopOnce.Do(func() {
		atomic.StoreUint32(&this.stopped, 1)

		if atomic.LoadUint32(&this.started) == 0 {
			return
		}

		// Closing the channel reliably wakes up the possibly-idle discovery
		// goroutine. If it already exited (e.g. static discovery finishes
		// after its first fetch), the closed channel is simply never read.
		close(this.stop)
	})
}

/**
 * Returns backends channel
 */
func (this *Discovery) Discover() <-chan []core.Backend {
	return this.out
}
