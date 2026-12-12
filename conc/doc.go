// Package conc 编排单次调用中的并发任务。
//
// ForEach 用于有界并发地原地处理切片，不创建逐项报告。参数有效时空切片直接成功。
// 回调失败时取消同批其他工作，等待已启动的回调结束。回调应响应取消，已写入的元素不会回滚。
//
//	values := []int{1, 2, 3}
//	err := conc.ForEach(ctx, values, 2, func(ctx context.Context, value *int) error {
//		*value *= 2
//		return nil
//	})
//
// RunNamed 用于按名称汇总独立任务的结果和耗时。典型调用：
//
//	package main
//
//	import (
//		"context"
//		"fmt"
//		"time"
//
//		"github.com/bpcoder16/pixiu/conc"
//	)
//
//	func main() {
//		report, err := conc.RunNamed(context.Background(), map[string]conc.Task{
//			"profile": func(context.Context) (any, error) { return "alice", nil },
//			"orders":  func(context.Context) (any, error) { return 3, nil },
//		}, conc.WithCancelOnError(), conc.WithTimeout(500*time.Millisecond))
//		for name, result := range report.Results {
//			if result.TimedOut {
//				fmt.Printf("%s 超时，是否启动: %t\n", name, result.Started)
//				continue
//			}
//			fmt.Printf("%s 结果: %v，错误: %v，耗时: %s\n", name, result.Value, result.Err, result.Duration)
//		}
//		fmt.Println("整组耗时:", report.Duration)
//		if err != nil {
//			fmt.Println("整组错误:", err)
//		}
//	}
//
// RunNamed 默认等待全部任务结束，返回整组耗时、每项任务的结果和带任务名的聚合错误。
// 调度前已观察到父 context 取消时，直接记录跳过结果。若本次整体时限也已耗尽，有效任务标记为整体超时。
// 需要调度时，默认每项任务直接启动一个 goroutine。WithLimit 的限额小于任务数时，
// 最多启动限额指定数量的 worker，任务已全部领取时停止增派。
// 两种模式在调度期间观察到取消后都停止派发，批量记录未派发任务的取消错误。
// 设置 WithTimeout 后，逐项检查时限并直接启动任务，到期停止派发，不等待仍在执行的任务。
// 整体截止时间先到时，回调收到 context.DeadlineExceeded。
// 快照前已完成的结果会保留。汇总全部任务的结果仍需时间，返回耗时可能超过设置的时限。
// 已开始且不响应 context 取消的任务可能在返回后继续运行。
// nil 任务即使未派发也返回 ErrNilTask。
// 因整体超时未启动或仍在执行的任务以 Result.TimedOut=true、Result.Err=context.DeadlineExceeded 标记，
// Result.Started 区分是否已经启动；其 Result.Duration 为零。
// 已完成任务的 Result.Duration 仅包含实际执行，极短任务也可能为零，是否启动以 Started 为准。
// Report.Duration 还包含调度与限流等待。
// 未执行的任务以 Result.Started=false、Result.Duration=0 表示。
// 即使部分任务失败，返回的结果仍包含各任务的 Result，调用方可逐项检查 Result.Err。
// 汇总时不格式化任务错误或 panic 值；调用方读取错误文本时才格式化，errors.Is/As 仍可检查原始错误。
// 默认任务失败不会取消其他任务；WithCancelOnError 可让任务失败后取消传给任务的派生 context。
// 调用方传入的 context 不会因此被取消。
// 未设置整体超时时，取消模式仍等待已启动的任务结束；任务函数需要自行响应 context。
// 调用方可用 WithLimit 限制本次调用的并发数；WithLimit 与 WithTimeout 不能同时使用。
// 本包不支持同时限制并发数并在整体超时后立即返回；父 context 取消仍须等待已启动的任务，
// 直到全部任务结束，或本次显式设置的 WithTimeout 到达。
// 任务来自 map，启动顺序及聚合错误的文本顺序不保证。
// 传入的 context 取消后，尚未开始且已观察到取消的任务不会执行。
// 任务 panic 会转为包含堆栈的 PanicError，由调用方决定如何记录或上报。
// 任务及其同步调用的函数不得调用 runtime.Goexit，包括内部使用它的 testing.T.Fatal/FailNow；
// 此类退出会终止工作协程，本包不保证其结果收集或剩余任务调度。任务失败应返回错误。
//
// 本包没有全局任务池或进程级并发额度，也不执行后台任务或自动写日志。
package conc
