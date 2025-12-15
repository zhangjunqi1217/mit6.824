package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// 已移除 ByKey 类型定义，避免与下方同名函数冲突
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
	for {
		allocateTaskArgs := AllocateTaskArgs{StartTime: time.Now()}
		reply := AllocateTaskReplys{}
		ok := call("Coordinator.AllocateTaskRpc", &allocateTaskArgs, &reply)
		fmt.Printf("AllocateTaskRpc reply: %v\n", reply)
		if ok {
			if reply.TaskType == MapTask {
				intermediate := []KeyValue{}
				filename := reply.FileName
				bucketNum := reply.BucketNum
				file, err := os.Open(filename)
				if err != nil {
					log.Fatalf("cannot open %v", filename)
				}
				content, err := ioutil.ReadAll(file)
				if err != nil {
					log.Fatalf("cannot read %v", filename)
				}
				file.Close()
				kva := mapf(filename, string(content))
				intermediate = append(intermediate, kva...)
				buckects := make([][]KeyValue, bucketNum)
				for i := range buckects {
					buckects[i] = []KeyValue{}
				}
				for _, kv := range intermediate {
					buckects[ihash(kv.Key)%bucketNum] = append(buckects[ihash(kv.Key)%bucketNum], kv)
				}
				for i := 0; i < bucketNum; i++ {
					fName := "mr-" + strconv.Itoa(reply.FileID) + "-" + strconv.Itoa(i)
					tmpFile, err := ioutil.TempFile("", fName+"*")
					if err != nil {
						log.Fatalf("cannot create %v", tmpFile)
					}
					enc := json.NewEncoder(tmpFile)

					for _, kv := range buckects[i] {
						err := enc.Encode(&kv)
						if err != nil {
							log.Fatalf("cannot write into %v", tmpFile)
						}
					}
					os.Rename(tmpFile.Name(), fName)
					tmpFile.Close()
				}
				args := ReportTaskStatusArgs{
					TaskType: MapTask,
					FileID:   reply.FileID,
				}
				reply := ReportTaskStatusReply{}
				ok := call("Coordinator.ReportTaskStatusRpc", &args, &reply)
				if !ok {
					log.Fatalf("call ReportTaskStatusRpc failed")
				}
			} else if reply.TaskType == ReduceTask {
				fileNum := reply.FileNum
				intermediate := []KeyValue{}
				for i := 0; i < fileNum; i++ {
					fName := "mr-" + strconv.Itoa(int(i)) + "-" + strconv.Itoa(reply.BucketID)
					file, err := os.Open(fName)
					if err != nil {
						log.Fatalf("cannot open %v", fName)
					}
					dec := json.NewDecoder(file)
					for dec.More() {
						var kv KeyValue
						err := dec.Decode(&kv)
						if err != nil {
							log.Fatalf("cannot read %v", fName)
						}
						intermediate = append(intermediate, kv)
					}
					file.Close()
				}
				sort.Sort(ByKey(intermediate))
				fName := "mr-out-" + strconv.Itoa(reply.BucketID)
				tmpFile, err := ioutil.TempFile("", fName+"*")
				if err != nil {
					log.Fatalf("cannot create %v", tmpFile)
				}
				i := 0
				for i < len(intermediate) {
					j := i + 1
					for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
						j++
					}
					values := []string{}
					for k := i; k < j; k++ {
						values = append(values, intermediate[k].Value)
					}
					output := reducef(intermediate[i].Key, values)

					// this is the correct format for each line of Reduce output.
					fmt.Fprintf(tmpFile, "%v %v\n", intermediate[i].Key, output)

					i = j
				}
				os.Rename(tmpFile.Name(), fName)
				tmpFile.Close()
				for i := 0; i < reply.FileNum; i++ {
					iname := "mr-" + strconv.Itoa(i) + "-" + strconv.Itoa(reply.BucketID)
					err := os.Remove(iname)
					if err != nil {
						log.Fatalf("cannot open delete" + iname)
					}
				}
				args := ReportTaskStatusArgs{
					TaskType: ReduceTask,
					BucketID: reply.BucketID,
				}
				reply := ReportTaskStatusReply{}
				ok := call("Coordinator.ReportTaskStatusRpc", &args, &reply)
				if !ok {
					log.Fatalf("call ReportTaskStatusRpc failed")
				}
			} else if reply.TaskType == SleepTask {
				time.Sleep(1000 * time.Millisecond)
				args := ReportTaskStatusArgs{
					TaskType: SleepTask,
				}
				reply := ReportTaskStatusReply{}
				ok := call("Coordinator.ReportTaskStatusRpc", &args, &reply)
				if !ok {
					log.Fatalf("call ReportTaskStatusRpc failed")
				}
			} else if reply.TaskType == FinishTash {
				break
			}
		}
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
