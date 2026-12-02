package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "time"
import "sync"

type TaskState int

const(
	Idle TaskState = iota
	InProgress
	Completed
)

type TaskType int

const(
	MapTask TaskType = iota
	ReduceTask
)

type Phase int

const(
	MapPhase Phase = iota
	ReducePhase 
	DonePhase
)

type Task struct{
	TaskID int
	TaskType TaskType
	State TaskState
	FileName string
	AttemptID int
	StartTime time.Time
}


type Coordinator struct {
	// Your definitions here.
	mapTasks []Task
	reduceTasks []Task
	
	phase Phase
	nReduce int

	mu sync.Mutex

}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) allTasksCompleted(tasks []Task) bool {
    for _, task := range tasks {
        if task.State != Completed {
            return false
        }
    }
    return true
}

func (c *Coordinator) resetTimedOutTasks(tasks []Task) {
    for i := range tasks {
        if tasks[i].State == InProgress &&
            time.Since(tasks[i].StartTime) > 60*time.Second {

            log.Printf(
                "[Coordinator] TaskID=%d timed out, resetting to Idle",
                tasks[i].TaskID,
            )

            tasks[i].State = Idle
        }
    }
}

func (c *Coordinator) RequestTask(
    args *RequestTaskArgs,
    reply *RequestTaskReply,
) error {
    c.mu.Lock()
    defer c.mu.Unlock()

    reply.NMap = len(c.mapTasks)
    reply.NReduce = c.nReduce

	switch c.phase {
    case MapPhase:
        c.resetTimedOutTasks(c.mapTasks)

    case ReducePhase:
        c.resetTimedOutTasks(c.reduceTasks)
    }

    switch c.phase {
    case MapPhase:
        for i := range c.mapTasks {
            if c.mapTasks[i].State == Idle {
                c.mapTasks[i].State = InProgress
                c.mapTasks[i].StartTime = time.Now()
				c.mapTasks[i].AttemptID++

                reply.Task = c.mapTasks[i]
                reply.Status = TaskAvailable
                return nil
            }
        }

        if c.allTasksCompleted(c.mapTasks) {
            c.phase = ReducePhase
        } else {
            reply.Status = Wait
            return nil
        }

        fallthrough

    case ReducePhase:
        for i := range c.reduceTasks {
            if c.reduceTasks[i].State == Idle {
                c.reduceTasks[i].State = InProgress
                c.reduceTasks[i].StartTime = time.Now()
				c.reduceTasks[i].AttemptID++

                reply.Task = c.reduceTasks[i]
                reply.Status = TaskAvailable
                return nil
            }
        }

        if c.allTasksCompleted(c.reduceTasks) {
            c.phase = DonePhase
            reply.Status = Done
        } else {
            reply.Status = Wait
        }

    case DonePhase:
        reply.Status = Done
    }

    return nil
}


func (c *Coordinator) ReportTask(
    args *ReportTaskArgs,
    reply *ReportTaskReply,
) error {

    c.mu.Lock()
    defer c.mu.Unlock()

    switch args.TaskType {

    case MapTask:

        if args.TaskID < 0 || args.TaskID >= len(c.mapTasks) {
            return nil
        }

		task := &c.mapTasks[args.TaskID]

        // 验证任务是否仍然属于当前执行尝试
        if task.State != InProgress ||
            task.AttemptID != args.AttemptID {
			log.Printf(
				"[Coordinator] Reject report: TaskID=%d, State=%d, CurrentAttempt=%d, WorkerAttempt=%d",
				args.TaskID,
				task.State,
				task.AttemptID,
				args.AttemptID,
			)
            return nil
        }

        task.State = Completed

        c.mapTasks[args.TaskID].State = Completed
		allCompleted := true

        for _, task := range c.mapTasks {
            if task.State != Completed {
                allCompleted = false
                break
            }
        }

        // 只有所有 Map Task 完成，才切换阶段
        if allCompleted {
            c.phase = ReducePhase
        }

    case ReduceTask:

        if args.TaskID < 0 || args.TaskID >= len(c.reduceTasks) {
            return nil
        }

		task := &c.reduceTasks[args.TaskID]

        // 验证任务是否仍然属于当前执行尝试
        if task.State != InProgress ||
            task.AttemptID != args.AttemptID {
            return nil
        }

        c.reduceTasks[args.TaskID].State = Completed
		// 检查是否所有 Reduce Task 都完成
        allCompleted := true

        for _, task := range c.reduceTasks {
            if task.State != Completed {
                allCompleted = false
                break
            }
        }

        // 只有所有 Reduce Task 完成，才结束 Job
        if allCompleted {
            c.phase = DonePhase
        }

    }

    return nil
}


// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
    c.mu.Lock()
    defer c.mu.Unlock()
    for _, t := range c.mapTasks {
        if t.State != Completed { return false }
    }
    for _, t := range c.reduceTasks {
        if t.State != Completed { return false }
    }
    return true
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.nReduce = nReduce
	c.phase = MapPhase

	for i,file:= range files{
		task := Task{
			TaskID: i,
			TaskType: MapTask,
			State: Idle,
			FileName: file,
		}
		c.mapTasks = append(c.mapTasks, task)
	}

	for i:=0; i<nReduce; i++{
		task := Task{
			TaskID: i,
			TaskType: ReduceTask,
			State: Idle,
		}
		c.reduceTasks = append(c.reduceTasks, task)
	}
	c.server(sockname)
	return &c
}
