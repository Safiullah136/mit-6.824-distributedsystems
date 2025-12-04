package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Master struct {
	// Your definitions here.
	files      []string
	nReduce    int
	assignTime map[int]time.Time
	current    int
	retryQueue []int
	mu         sync.Mutex
	jobStatus  string
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (m *Master) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func setTask(reply *Task, filename string, nReduce int, taskno int, tasktype string, taskTime time.Time) {
	reply.Filename = filename
	reply.NReduce = nReduce
	reply.TaskNo = taskno
	reply.TaskType = tasktype
	reply.TaskAssignTime = taskTime
}

func (m *Master) AssignTask(ack *Ack, reply *Task) error {
	var taskno int
	var tasktype string

	m.mu.Lock()
	switch m.jobStatus {
	case "Map":
		if m.jobStatus == "Reduce" {
			m.mu.Unlock()
			return m.AssignTask(ack, reply)
		}
		if ack != nil && m.assignTime[ack.FinishedTaskNo].Equal(ack.FinishedTaskTime) {
			delete(m.assignTime, ack.FinishedTaskNo)
		}

		if m.current < len(m.files) {
			taskno = m.current
			m.current = m.current + 1
			tasktype = "Map"
		} else if len(m.retryQueue) != 0 {
			taskno = m.retryQueue[0]
			m.retryQueue = m.retryQueue[1:]
			tasktype = "Map"
		} else {
			tasktype = "Wait"
			m.mu.Unlock()
			return nil
		}
		currTime := time.Now()
		m.assignTime[taskno] = currTime

		setTask(reply, m.files[taskno], m.nReduce, taskno, tasktype, currTime)
	case "Reduce":
		if ack != nil {
			delete(m.assignTime, ack.FinishedTaskNo)
		}

		if m.current < m.nReduce {
			taskno = m.current
			m.current = m.current + 1
			tasktype = "Reduce"
		} else if len(m.retryQueue) != 0 {
			taskno = m.retryQueue[0]
			m.retryQueue = m.retryQueue[1:]
			tasktype = "Reduce"
		} else {
			tasktype = "Wait"
			m.mu.Unlock()
			return nil
		}
		currTime := time.Now()
		m.assignTime[taskno] = currTime

		// i am using nReduce to communicate total map tasks in reduce phase.
		setTask(reply, "mr-", len(m.files), taskno, tasktype, currTime)
	}
	m.mu.Unlock()
	return nil
}

// setMapInput(reply, m.files[taskno], m.nReduce, taskno)

func (m *Master) updateMaster() {
	for {
		time.Sleep(time.Second)

		m.mu.Lock()
		if len(m.assignTime) == 0 && m.current == len(m.files) && len(m.retryQueue) == 0 {
			m.jobStatus = "Reduce"
			m.current = 0
		}

		for taskno, t := range m.assignTime {
			if time.Since(t) > 10*time.Second {
				m.retryQueue = append(m.retryQueue, taskno)
				delete(m.assignTime, taskno)
			}
		}
		m.mu.Unlock()
	}
}

// start a thread that listens for RPCs from worker.go
func (m *Master) server() {
	rpc.Register(m)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := masterSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrmaster.go calls Done() periodically to find out
// if the entire job has finished.
func (m *Master) Done() bool {
	ret := false

	// Your code here.
	m.mu.Lock()
	ret = m.jobStatus == "Reduce" && len(m.assignTime) == 0 && m.current == len(m.files) && len(m.retryQueue) == 0
	m.mu.Unlock()

	return ret
}

// create a Master.
// main/mrmaster.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeMaster(files []string, nReduce int) *Master {
	m := Master{}

	// Your code here.
	m.files = files
	m.nReduce = nReduce
	m.current = 0
	m.assignTime = make(map[int]time.Time)
	m.jobStatus = "Map"

	m.server()
	go m.updateMaster()
	return &m
}
