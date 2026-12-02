package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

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

type ReplyStatus int

const (
    TaskAvailable ReplyStatus = iota
    Wait
    Done
)

type RequestTaskArgs struct{
	
}

type RequestTaskReply struct {
	Task Task
	NMap int
    NReduce int
	Status  ReplyStatus
}

type ReportTaskArgs struct {
	TaskID   int
    TaskType TaskType
	AttemptID int
}

type ReportTaskReply struct {

}



// Add your RPC definitions here.

