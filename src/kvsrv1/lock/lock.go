package lock

import (
	"fmt"
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	l  string
	me string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// Use l as the key to store the "lock state" (you would have to decide
// precisely what the lock state is).
func MakeLock(ck kvtest.IKVClerk, l string) *Lock {
	lk := &Lock{ck: ck, l: l}
	// 为每个锁客户端生成唯一标识符
	lk.me = kvtest.RandValue(8)
	// You may add code here
	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
		string, version, err := lk.ck.Get(lk.l)
		if err == rpc.ErrNoKey {
			err := retryPut(lk.ck, lk.l, lk.me+"-locked", 0)
			if err == rpc.OK {
				fmt.Printf("Client %s: Acquire lock %v with version %v\n", lk.me, lk.l, version)
				break
			} else if err == rpc.ErrPutFailed {
				continue
			}
		} else if string == "unlocked" {
			err := retryPut(lk.ck, lk.l, lk.me+"-locked", version)
			if err == rpc.OK {
				fmt.Printf("Client %s: Acquire lock %v with version %v\n", lk.me, lk.l, version)
				break
			} else if err == rpc.ErrPutFailed {
				continue
			}
		}
		// fmt.Printf("Acquire lock %v failed with err %v, string %v, version %v\n", lk.l, err, string, version)
		time.Sleep(1000 * time.Millisecond)
	}

}

func (lk *Lock) Release() {
	// Your code here
	for {
		string, version, err := lk.ck.Get(lk.l)
		if err != rpc.OK {
			fmt.Printf("Client %s: 1Release lock %v failed with err %v\n", lk.me, lk.l, err)
			time.Sleep(1000 * time.Millisecond)
			continue
		}
		if string != lk.me+"-locked" {
			fmt.Printf("Client %s: 2Release lock %v failed with err %v,string %v\n", lk.me, lk.l, err, string)
			time.Sleep(1000 * time.Millisecond)
			continue
		}
		err = retryPut(lk.ck, lk.l, "unlocked", version)
		fmt.Printf("Client %s: 3Release lock %v with version %v\n", lk.me, lk.l, version)
		if err == rpc.OK {
			break
		} else if err == rpc.ErrPutFailed {
			time.Sleep(100 * time.Millisecond)
			continue
		} else{
			panic(fmt.Sprintf("Client %s: Release lock %v failed with err %v", lk.me, lk.l, err))
		}
	}
}
func retryPut(ck kvtest.IKVClerk, l string, value string, version rpc.Tversion) rpc.Err {
	for {
		err := ck.Put(l, value, version)
		if err == rpc.ErrMaybe {
			string1, version1, err := ck.Get(l)
			fmt.Printf("retryPut %v, %v, %v, %v, %v, %v\n", l, value, version, string1, version1, err)
			if err != rpc.OK {
				continue
			}
			if version1 == version {
				continue
			} else if version1 == version+1 {
				if string1 == value {
					return rpc.OK
				} else {
					return rpc.ErrPutFailed
				}
			} else {
				panic(fmt.Sprintf("retryPut failed with version %v, version1 %v, string1 %v, value %v", version, version1, string1, value))
			}
		} else {
			return err
		}
	}

}
