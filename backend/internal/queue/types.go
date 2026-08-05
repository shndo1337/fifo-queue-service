package queue

import "time"

type State string

const (
	StateNotInQueue State = "not_in_queue"
	StateWaiting    State = "waiting"
	StateGranted    State = "granted"
	StateConsumed   State = "consumed"
	StateExpired    State = "expired"
	StateReleased   State = "released"
	StateSoldOut    State = "sold_out"
)

type NextAction string

const (
	ActionWait          NextAction = "wait"
	ActionJoin          NextAction = "join"
	ActionCheckout      NextAction = "checkout"
	ActionRejoin        NextAction = "rejoin"
	ActionBrowseSimilar NextAction = "browse_similar"
)

type Grant struct {
	Token      string    `json:"token"`
	ExpiresAt  time.Time `json:"expires_at"`
	TTLSeconds int       `json:"ttl_seconds"`
}

type Status struct {
	State       State      `json:"state"`
	Position    *int       `json:"position"`
	QueueLength int        `json:"queue_length"`
	ETASeconds  *int       `json:"eta_seconds"`
	Grant       *Grant     `json:"grant"`
	Message     string     `json:"message"`
	NextAction  NextAction `json:"next_action"`
}
