package mr

import (
    "encoding/json"
    "fmt"
    "hash/fnv"
    "io"
    "log"
    "net/rpc"
    "os"
    "time"
)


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

var coordSockName string // socket for coordinator


// main/mrworker.go calls this function.
func Worker(sockname string,
    mapf func(string, string) []KeyValue,
    reducef func(string, []string) string) {

    coordSockName = sockname

	for {
        // 1. 请求任务
        args := RequestTaskArgs{}
        reply := RequestTaskReply{}

        log.Printf("[Worker PID=%d] Requesting task", os.Getpid())

        ok := call("Coordinator.RequestTask", &args, &reply)
        if !ok {
            log.Printf("[Worker PID=%d] RequestTask RPC failed", os.Getpid())
            time.Sleep(time.Second)
            continue
        }

        // 2. 根据 Status 判断 Coordinator 的回复
        switch reply.Status {
        case Wait:
            log.Printf("[Worker PID=%d] No task available, waiting", os.Getpid())
            time.Sleep(time.Second)
            continue

        case Done:
            log.Printf("[Worker PID=%d] All tasks completed, exiting", os.Getpid())
            return

        case TaskAvailable:
            // 有任务，继续执行
        }

        log.Printf(
            "[Worker PID=%d] Received TaskID=%d Type=%d File=%s NMap=%d NReduce=%d",
            os.Getpid(),
            reply.Task.TaskID,
            reply.Task.TaskType,
            reply.Task.FileName,
            reply.NMap,
            reply.NReduce,
        )

        // 3. 执行任务
        switch reply.Task.TaskType {
        case MapTask:
			if reply.Task.FileName == "" {
				log.Printf("[Worker PID=%d] Empty MapTask, waiting", os.Getpid())
				time.Sleep(time.Second)
				continue
			}

			log.Printf(
				"[Worker PID=%d] START MAP TaskID=%d File=%s",
				os.Getpid(),
				reply.Task.TaskID,
				reply.Task.FileName,
			)



            content, err := os.ReadFile(reply.Task.FileName)

			if err != nil {
				log.Printf(
					"[Worker PID=%d] Read input failed TaskID=%d err=%v",
					os.Getpid(),
					reply.Task.TaskID,
					err,
				)
				return
			}

			kva := mapf(reply.Task.FileName, string(content))

			log.Printf(
				"[Worker PID=%d] MAP TaskID=%d produced %d KeyValue pairs",
				os.Getpid(),
				reply.Task.TaskID,
				len(kva),
			)

			files := make([]*os.File, reply.NReduce)
			encoders := make([]*json.Encoder, reply.NReduce)

			for i := 0; i < reply.NReduce; i++ {
				filename := fmt.Sprintf("mr-%d-%d", reply.Task.TaskID, i)

				file, err := os.Create(filename)
				if err != nil {
					log.Fatal(err)
				}

				files[i] = file
				encoders[i] = json.NewEncoder(file)
				log.Printf(
					"[Worker PID=%d] Created intermediate file %s",
					os.Getpid(),
					filename,
				)
			}

			for _, kv := range kva {
				reduceID := ihash(kv.Key) % reply.NReduce

				err := encoders[reduceID].Encode(&kv)
				if err != nil {
					log.Printf(
						"[Worker PID=%d] Encode failed TaskID=%d ReduceID=%d err=%v",
						os.Getpid(),
						reply.Task.TaskID,
						reduceID,
						err,
					)
				}
			}

			for _, file := range files {
				if err := file.Close(); err != nil {
					log.Printf("Close intermediate file failed: %v", err)
					return
				}
			}


        case ReduceTask:
            executeReduce(reply.Task, reply.NMap, reducef)
        }

        // 4. 汇报任务完成
        reportArgs := ReportTaskArgs{
            TaskID:   reply.Task.TaskID,
            TaskType: reply.Task.TaskType,
			AttemptID: reply.Task.AttemptID,
        }

        reportReply := ReportTaskReply{}

        call("Coordinator.ReportTask", &reportArgs, &reportReply)
    }
}

func executeReduce(
    task Task,
    nMap int,
    reducef func(string, []string) string,
) {
	log.Printf(
		"[Worker PID=%d] START REDUCE TaskID=%d, reading %d Map files",
		os.Getpid(),
		task.TaskID,
		nMap,
	)
    intermediate := make(map[string][]string)

    // 1. 读取所有 Map Task 产生的中间文件
	//the i 个 reduce 获取 mr-map ID-reduce id
	//mr-mapID-0 到 mr-mapID-(nReduce-1)
    for mapID := 0; mapID < nMap; mapID++ {
        filename := fmt.Sprintf("mr-%d-%d", mapID, task.TaskID)

        file, err := os.Open(filename)
        if err != nil {
            log.Fatal(err)
        }

        decoder := json.NewDecoder(file)

        // 2. 读取 JSON，收集相同 Key 的 Value
        for {
            var kv KeyValue

            err := decoder.Decode(&kv)
            if err == io.EOF {
                break
            }
            if err != nil {
                log.Fatal(err)
            }

            intermediate[kv.Key] = append(
                intermediate[kv.Key],
                kv.Value,
            )
        }

        file.Close()
    }

    // 3. 创建 Reduce 输出文件
    filename := fmt.Sprintf("mr-out-%d", task.TaskID)

    ofile, err := os.Create(filename)
    if err != nil {
        log.Fatal(err)
    }
    defer ofile.Close()

    // 4. 执行 Reduce 函数并输出结果
    for key, values := range intermediate {
        result := reducef(key, values)

        fmt.Fprintf(ofile, "%v %v\n", key, result)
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
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
