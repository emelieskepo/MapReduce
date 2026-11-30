package mr

import "os"
import "strconv"

type TaskType int

// The different task types that exists
const (
	MapTask TaskType = iota
	ReduceTask
	WaitTask
	ExitTask
)

type RequestTaskArgs struct{}

type RequestTaskReply struct {
	TaskType TaskType
	TaskID   int
	Filename string
	NReduce  int // Each mapper needs to create nreduce intermediate files for consumption
	NMap     int // Total number of map tasks
}

type ReportTaskReply struct{}

type ReportTaskArgs struct {
	TaskType TaskType
	TaskID   int
}


func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}