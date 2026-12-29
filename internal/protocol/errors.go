package protocol

type RPCError struct {
	Kind string
	Code int
	Msg  string
}

func (e *RPCError) Error() string { return e.Msg }

func (e *RPCError) Is(target error) bool {
	return target == ErrSessionInUse && e.Kind == SessionInUseCode
}

type HTTPError struct {
	Code int
	Msg  string
}

func (e *HTTPError) Error() string { return e.Msg }

// MethodError preserves the name of a compiled RPC operation for diagnostics.
type MethodError struct {
	Method string
	Err    error
}

func (e *MethodError) Error() string { return e.Err.Error() }
func (e *MethodError) Unwrap() error { return e.Err }
