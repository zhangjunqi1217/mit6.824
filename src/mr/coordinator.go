package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type status int

type taskStatus int

const (
	mapStatus taskStatus = iota
	reduceStatus
	finishStatus
)
const (
	notAssigned status = iota
	assigned
	finished
)

type Coordinator struct {
	// Your definitions here.
	files      []string
	nReduce    int
	mapNum     int
	mapTask    []mapTask
	reduceTask []reduceTask
	status     taskStatus
	mu         sync.Mutex
}

type mapTask struct {
	fileID    int
	status    status
	startTime time.Time
}

type reduceTask struct {
	bucketID  int
	status    status
	startTime time.Time
}

func (c *Coordinator) AllocateTaskRpc(args *AllocateTaskArgs, reply *AllocateTaskReplys) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Printf("AllocateTaskRpc: %v\n", args)
	switch c.status {
	case mapStatus:
		for i := range c.mapTask {
			if c.mapTask[i].status == notAssigned {
				c.mapTask[i].status = assigned
				c.mapTask[i].startTime = args.StartTime
				reply.TaskType = MapTask
				reply.BucketID = c.mapTask[i].fileID
				reply.FileName = c.files[c.mapTask[i].fileID]
				reply.BucketNum = c.nReduce
				reply.FileID = i
				return nil
			}
		}
		reply.TaskType = SleepTask
		return nil
	case reduceStatus:
		for i := range c.reduceTask {
			if c.reduceTask[i].status == notAssigned {
				c.reduceTask[i].status = assigned
				c.reduceTask[i].startTime = args.StartTime
				reply.TaskType = ReduceTask
				reply.BucketID = c.reduceTask[i].bucketID
				reply.BucketNum = c.nReduce
				reply.FileNum = len(c.files)
				return nil
			}
		}
		reply.TaskType = SleepTask
		return nil
	case finishStatus:
		reply.TaskType = FinishTash
		return nil
	}
	return nil
}

func (c *Coordinator) ReportTaskStatusRpc(args *ReportTaskStatusArgs, reply *ReportTaskStatusReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Printf("ReportTaskStatusRpc: %v\n", args)
	switch args.TaskType {
	case MapTask:
		c.mapTask[args.FileID].status = finished
	case ReduceTask:
		c.reduceTask[args.BucketID].status = finished
	}
	// fmt.Printf("c.mapTask: %v\n", c.mapTask)
	fmt.Printf("c.reduceTask: %v\n", c.reduceTask)

	if c.status == mapStatus {
		mapDone := true
		for i := range c.mapTask {
			if c.mapTask[i].status != finished {
				mapDone = false
				break
			}
		}
		if mapDone {
			c.status = reduceStatus
		}
	}
	reduceDone := true
	for i := range c.reduceTask {
		if c.reduceTask[i].status != finished {
			reduceDone = false
			break
		}
	}
	if reduceDone {
		c.status = finishStatus
	}
	return nil
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	defer c.mu.Unlock()
	c.mu.Lock()
	return c.status == finishStatus
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files:      files,
		nReduce:    nReduce,
		mapNum:     len(files),
		mapTask:    make([]mapTask, len(files)),
		reduceTask: make([]reduceTask, nReduce),
		status:     mapStatus,
	}

	for i := range c.mapTask {
		c.mapTask[i].fileID = i
		c.mapTask[i].status = notAssigned
	}
	for i := range c.reduceTask {
		c.reduceTask[i].bucketID = i
		c.reduceTask[i].status = notAssigned
	}
	fmt.Printf("MakeCoordinator: %v\n", c)
	c.server()
	return &c
}
