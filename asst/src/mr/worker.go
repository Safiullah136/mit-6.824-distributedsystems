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

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	var ack Ack = Ack{}
	for {
		task := Task{}

		err := call("Master.AssignTask", &ack, &task)

		if !err {
			return
		}

		nReduce := task.NReduce
		filename := task.Filename
		taskno := task.TaskNo
		tasktype := task.TaskType
		taskTime := task.TaskAssignTime

		switch tasktype {
		case "Map":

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

			buckets := make([][]KeyValue, nReduce)
			for _, keyValue := range kva {
				bucketNo := ihash(keyValue.Key) % nReduce
				buckets[bucketNo] = append(buckets[bucketNo], keyValue)
			}

			for i, bucket := range buckets {
				fname := fmt.Sprintf("mr-%d-%d", taskno, i)

				tmpfile, err := ioutil.TempFile(".", "mr-tmp-*")
				if err != nil {
					log.Fatalf("cannot create %v", fname)
				}

				enc := json.NewEncoder(tmpfile)
				for _, kv := range bucket {
					enc.Encode(&kv)
				}
				tmpfile.Close()

				err = os.Rename(tmpfile.Name(), fname)
				if err != nil {
					log.Fatal(err)
				}
			}

			ack = Ack{FinishedTaskNo: taskno, FinishedTaskTime: taskTime}
		case "Reduce":
			kva := []KeyValue{}
			for i := 0; i < nReduce; i++ {
				fname := filename + strconv.Itoa(i) + "-" + strconv.Itoa(taskno)
				file, err := os.Open(fname)
				if err != nil {
					log.Fatalf("cannot open %v", filename)
				}

				dec := json.NewDecoder(file)
				for {
					var kv KeyValue
					if err := dec.Decode(&kv); err != nil {
						break
					}
					kva = append(kva, kv)
				}
			}

			sort.Sort(ByKey(kva))

			tmpfile, err := ioutil.TempFile(".", "mr-out-temp-*")
			if err != nil {
				log.Fatal(err)
			}

			i := 0
			for i < len(kva) {
				j := i + 1
				for j < len(kva) && kva[j].Key == kva[i].Key {
					j++
				}
				values := []string{}
				for k := i; k < j; k++ {
					values = append(values, kva[k].Value)
				}
				output := reducef(kva[i].Key, values)

				// this is the correct format for each line of Reduce output.
				fmt.Fprintf(tmpfile, "%v %v\n", kva[i].Key, output)

				i = j
			}

			tmpfile.Close()

			err = os.Rename(tmpfile.Name(), "mr-out-"+strconv.Itoa(taskno))
			if err != nil {
				log.Fatal(err)
			}

			ack = Ack{FinishedTaskNo: taskno, FinishedTaskTime: taskTime}
		default:
			time.Sleep(time.Second)
			ack = Ack{}
		}

	}
}

// example function to show how to make an RPC call to the master.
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
	call("Master.Example", &args, &reply)

	// reply.Y should be 100.
	fmt.Printf("reply.Y %v\n", reply.Y)
}

// send an RPC request to the master, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := masterSock()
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
