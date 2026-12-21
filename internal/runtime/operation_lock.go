package runtime

import "context"

// The session serializes operations across Agent RPCs. A request can expire
// while waiting, whereas turn settlement and shutdown must always run.
type operationLock chan struct{}

func (op operationLock) Lock()   { op <- struct{}{} }
func (op operationLock) Unlock() { <-op }

func (op operationLock) TryLock() bool {
	select {
	case op <- struct{}{}:
		return true
	default:
		return false
	}
}

func (op operationLock) LockContext(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case op <- struct{}{}:
		// Both cases can be ready if the previous owner just released op.
		if err := ctx.Err(); err != nil {
			op.Unlock()
			return err
		}
		return nil
	}
}
