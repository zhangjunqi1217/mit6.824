package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}


type KVServer struct {
	mu sync.Mutex
	kv map[string]KVvalue
	// Your definitions here.
}

type KVvalue struct {
	value string
	version rpc.Tversion
}

func MakeKVServer() *KVServer {
	kv := &KVServer{}
	kv.kv = make(map[string]KVvalue)
	// Your code here.
	return kv
}

// Get returns the value and version for args.Key, if args.Key
// exists. Otherwise, Get returns ErrNoKey.
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()
	v, ok := kv.kv[args.Key]
	if ok {
		reply.Value = v.value
		reply.Version = v.version
		reply.Err = rpc.OK
	} else {
		reply.Err = rpc.ErrNoKey
	}
}


// Update the value for a key if args.Version matches the version of
// the key on the server. If versions don't match, return ErrVersion.
// If the key doesn't exist, Put installs the value if the
// args.Version is 0, and returns ErrNoKey otherwise.
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()
	v, ok := kv.kv[args.Key]
	if ok {
		if args.Version != v.version {
			reply.Err = rpc.ErrVersion
		} else {
			newv := KVvalue{args.Value, v.version+1}
			kv.kv[args.Key] = newv
			reply.Err = rpc.OK
		}
	} else {
		if args.Version != 0 {
			reply.Err = rpc.ErrNoKey
		} else {
			newv := KVvalue{args.Value, 1}
			kv.kv[args.Key] = newv
			reply.Err = rpc.OK
		}
	}
}

// You can ignore Kill() for this lab
func (kv *KVServer) Kill() {
}


// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []tester.IService {
	kv := MakeKVServer()
	return []tester.IService{kv}
}
