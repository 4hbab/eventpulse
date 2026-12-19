package broker

// State is the lifecycle state of a Client.
//
//	Disconnected -> Connecting -> Initializing -> Ready
//	      ^             |              |            |
//	      +-------------+--------------+------------+   (failure)
//	any state -> Closing -> Closed                       (cancellation)
type State int32

const (
	StateDisconnected State = iota
	StateConnecting
	StateInitializing
	StateReady
	StateClosing
	StateClosed
)

func (s State) String() string {
	switch s {
	case StateDisconnected:
		return "disconnected"
	case StateConnecting:
		return "connecting"
	case StateInitializing:
		return "initializing"
	case StateReady:
		return "ready"
	case StateClosing:
		return "closing"
	case StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}
