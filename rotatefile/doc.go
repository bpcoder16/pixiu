// Package rotatefile 提供独立于日志模块的按本地小时或天轮转的文件写入器。
//
// 直接写入的调用样例：
//
//	package main
//
//	import (
//		"errors"
//		"fmt"
//		"os"
//		"path/filepath"
//		"time"
//
//		"github.com/bpcoder16/pixiu/rotatefile"
//	)
//
//	func main() {
//		dir, err := os.MkdirTemp("", "pixiu-rotate-example-")
//		if err != nil {
//			fmt.Println(err)
//			return
//		}
//		defer os.RemoveAll(dir)
//		path := filepath.Join(dir, "app.log")
//		file, err := rotatefile.New(path,
//			rotatefile.OptEvery(time.Hour),
//			rotatefile.OptMaxFiles(48),
//		)
//		if err != nil {
//			fmt.Println(err)
//			return
//		}
//		_, writeErr := file.Write([]byte("started\n"))
//		if err := errors.Join(writeErr, file.Close()); err != nil {
//			fmt.Println(err)
//		}
//	}
//
// New 只接受指向文件的绝对路径，并建立指向当前时段文件的稳定软链；若路径已是普通文件或目录则返回错误并保留原内容。
// 默认按本地整小时轮转，OptEvery(24*time.Hour) 改为按天轮转。进入新时段后的首次 Write 才会切换文件，
// 每个本地整点执行一次旧文件清理。调用方使用结束后必须 Close，以等待收尾并停止清理循环。
// 如需立即同步当前文件，可调用 Sync；旧文件同步、关闭错误及后台清理错误仅输出到 stderr，
// 不由 Sync/Close 返回。Fd 返回借用的描述符，关闭后返回 ^uintptr(0)，下一次轮转或关闭可能使此前借用的描述符失效。
//
// 调用方约束：
//   - 同一路径只应由一个 Writer 管理，日志目录须可信，使用期间避免其他程序并发替换目录、稳定软链或时段文件。
//   - 时段划分使用 time.Local；如需指定时区须在创建前设置，运行期不得切换。
//     系统时间跳变、夏令时切换及目录中预先存在未来时段文件不在轮转正确性保证范围内。
//   - 清理按字节匹配文件名前缀，即使在不区分大小写的文件系统上，跨重启也应保持路径大小写一致。
package rotatefile
