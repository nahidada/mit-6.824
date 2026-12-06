package lock

import (
	"6.5840/kvtest1"
    "6.5840/kvsrv1/rpc"
    "time"
	"sync/atomic"
	"strconv"
)

var nextClientID uint64

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	lockname string
	clientID string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {

	id := atomic.AddUint64(&nextClientID, 1)

	lk := &Lock{ck: ck,
	lockname: lockname,
	clientID: strconv.FormatUint(id, 10),
}

	// You may add code here
	ck.Put(lockname, "0", 0) // Initialize the lock to unlocked state with version 0

	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
		val, version, err := lk.ck.Get(lk.lockname)

		if err != rpc.OK {
			continue // Retry on error
		}

		if val == lk.clientID {
			return // Already holds the lock
		}

		if val != "0" {
			time.Sleep(10 * time.Millisecond) // Wait before retrying
			continue
		}

		// Try to acquire the lock by setting it to clietnID
		putErr := lk.ck.Put(lk.lockname, lk.clientID, version)
		if putErr == rpc.OK {
			// Successfully acquired the lock
			return
		}

		time.Sleep(10 * time.Millisecond)

	}
}

func (lk *Lock) Release() {
	// Your code here
	for	{
		val, version, err := lk.ck.Get(lk.lockname)

		if err != rpc.OK {
			continue // Retry on error
		}
		
		if val != lk.clientID {
			return // Lock is not held, nothing to release
		}

		// Try to release the lock by setting it back to "0"
		putErr := lk.ck.Put(lk.lockname, "0", version)
		if putErr == rpc.OK {
			// Successfully released the lock
			return
		}

		time.Sleep(10 * time.Millisecond) // Wait before retrying

	}
}
