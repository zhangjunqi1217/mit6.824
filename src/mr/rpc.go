package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
	"time"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

type AllocateTaskArgs struct {
	StartTime time.Time
}
type AllocateTaskReplys struct {
	TaskType  TaskType
	BucketID  int
	FileName  string
	BucketNum int
	FileNum   int
	FileID    int
}

type TaskType int

const (
	MapTask TaskType = iota
	ReduceTask
	FinishTash
	SleepTask
)

type ReportTaskStatusArgs struct {
	TaskType TaskType
	BucketID int
	FileID   int
}

type ReportTaskStatusReply struct {
}

// Add your RPC definitions here.

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
