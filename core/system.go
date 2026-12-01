package core

import (
	"context"
	"errors"
	"sync"

	"github.com/pojol/braid/lib/pubsub"
	"github.com/pojol/braid/router/msg"
)

type CreateFunc func(IActorBuilder) IActor

var ErrActorRegisterRepeat = errors.New("[braid.system] register actor repeat")

// ErrActorExiting is returned when a message/call reaches an actor whose exit
// has already begun. The actor no longer accepts new work, but work that was
// already accepted is still being drained.
var ErrActorExiting = errors.New("[braid.actor] actor is exiting")

// ErrActorExited is returned when a message/call reaches an actor that has
// fully exited (or the tombstone an exited actor left in the system). It is
// also the error used to force-complete reentrant futures that outlived the
// actor's exit grace period.
var ErrActorExited = errors.New("[braid.actor] actor has exited")

type ISystem interface {
	Register(context.Context, IActorBuilder) (IActor, error)
	Unregister(id, ty string) error

	Actors() []IActor

	FindActor(ctx context.Context, id string) (IActor, error)

	// Call sends an event to another actor
	// Synchronous call semantics (actual implementation is asynchronous, each call is in a separate goroutine)
	Call(idOrSymbol, actorType, event string, mw *msg.Wrapper) error

	// Send sends an event to another actor
	// Asynchronous call semantics, does not block the current goroutine, used for long-running RPC calls
	Send(idOrSymbol, actorType, event string, mw *msg.Wrapper) error

	// Pub semantics for pubsub, used to publish messages to an actor's message cache queue
	Pub(topic string, event string, body []byte) error

	// Sub listens to messages in a channel within a specific topic
	//  opts can be used to set initial values on first listen, such as setting the TTL for messages in this topic
	Sub(topic string, channel string, opts ...pubsub.TopicOption) (*pubsub.Channel, error)

	// Loader returns the actor loader
	Loader(string) IActorBuilder

	AddressBook() IAddressBook

	Exit(*sync.WaitGroup)
}

// chlidren ...
