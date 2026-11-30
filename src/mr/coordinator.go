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

// Possible states for a task
type TaskStatus int

// Three task states, iota assigns values starting from 0 
const (
	Idle TaskStatus = iota
	InProgress
	Completed
)

// Stores information about a map or reduce task
type Task struct {
	ID        int
	Status    TaskStatus
	StartTime time.Time
	Filename  string
}

// Keeps track of all tasks and their status
type Coordinator struct {
	mu                 sync.Mutex
	MapTasks           []Task
	ReduceTasks        []Task
	NReduce            int
	allMapTasksDone    bool
	allReduceTasksDone bool
}

// Assigns an available task to a worker
func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.checkTimeOut()

	// Assign map tasks first
	if !c.allMapTasksDone {
		for i := range c.MapTasks {
			task := &c.MapTasks[i]

			if task.Status == Idle {
				task.Status = InProgress
				task.StartTime = time.Now()

				reply.TaskType = MapTask
				reply.TaskID = task.ID
				reply.Filename = task.Filename
				reply.NReduce = c.NReduce
				reply.NMap = len(c.MapTasks)

				log.Printf("[coordinator] map task %d assigned", task.ID) //NEW LINE: Log info
				return nil
			}
		}

		if c.allMapTasksCompleted() {
			c.allMapTasksDone = true
		} else {
			reply.TaskType = WaitTask // Wait if other workers are still processing tasks
			return nil
		}
	}

	// Assign reduce tasks after all map tasks are done
	for i := range c.ReduceTasks {
		task := &c.ReduceTasks[i]

		if task.Status == Idle {
			task.Status = InProgress
			task.StartTime = time.Now()

			reply.TaskType = ReduceTask
			reply.TaskID = task.ID
			reply.NReduce = c.NReduce
			reply.NMap = len(c.MapTasks)

			log.Printf("[coordinator] reduce task %d assigned", task.ID) //NEW LINE: Log info
			return nil
		}
	}

	if c.allReduceTasksCompleted() {
		c.allReduceTasksDone = true
		reply.TaskType = ExitTask
		return nil
	} else {
		reply.TaskType = WaitTask
	}

	return nil
}

// Updates the status when a worker finishes a task
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.TaskType == MapTask {
		for i := range c.MapTasks {
			if c.MapTasks[i].ID == args.TaskID && c.MapTasks[i].Status == InProgress {
				c.MapTasks[i].Status = Completed
				log.Printf("[coordinator] map task %d complete", args.TaskID)	//NEW LINE: Log info
				break
			}
		}
		if c.allMapTasksCompleted() {
			c.allMapTasksDone = true
		}
	} else if args.TaskType == ReduceTask {
		for i := range c.ReduceTasks {
			if c.ReduceTasks[i].ID == args.TaskID && c.ReduceTasks[i].Status == InProgress {
				c.ReduceTasks[i].Status = Completed
				log.Printf("[coordinator] reduce task %d complete", args.TaskID)	//NEW LINE: Log info
				break
			}
		}
		if c.allReduceTasksCompleted() {
			c.allReduceTasksDone = true
		}
	}
	return nil
}

// Start the RPC server so workers can request and report tasks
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

// Returns true when all reduce tasks are completed.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.allReduceTasksDone
}

// Creates a Coordinator and initializes all Map and Reduce tasks
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	if nReduce <= 0 {
		log.Fatal("nReduce must be greater than 0")
	}

	c := Coordinator{NReduce: nReduce, allMapTasksDone: false, allReduceTasksDone: false}

	// Create one map task for each input file
	for i, file := range files {
		task := Task{
			ID:       i,
			Status:   Idle,
			Filename: file,
		}
		c.MapTasks = append(c.MapTasks, task)
	}
	
	// Create the reduce task
	for i := 0; i < nReduce; i++ {
		task := Task{
			ID:     i,
			Status: Idle,
		}
		c.ReduceTasks = append(c.ReduceTasks, task)
	}

	c.server()
	return &c
}

// Checks whether all map tasks are completed
func (c *Coordinator) allMapTasksCompleted() bool {
	for _, task := range c.MapTasks {
		if task.Status != Completed {
			return false
		}
	}
	return true
}

// Checks whether all reduce tasks are completed
func (c *Coordinator) allReduceTasksCompleted() bool {
	for _, task := range c.ReduceTasks {
		if task.Status != Completed {
			return false
		}
	}
	return true
}

// Reset tasks that have been running for more than 10s
func (c *Coordinator) checkTimeOut() {
	if !c.allMapTasksDone {
		for i := range c.MapTasks {
			task := &c.MapTasks[i]
			if task.Status == InProgress && time.Since(task.StartTime) > 10*time.Second {
				task.Status = Idle
				log.Printf("[coordinator] task %d timeout -> Idle, reassigned again", task.ID)		// NEW LINE: Log info
			}
		}
	} else if !c.allReduceTasksDone {
		for i := range c.ReduceTasks {
			task := &c.ReduceTasks[i]
			if task.Status == InProgress && time.Since(task.StartTime) > 10*time.Second {
				log.Printf("[coordinator] task %d timeout -> Idle, reassigned again", task.ID)		// NEW LINE: Log info
				task.Status = Idle
			}
		}
	}

}
