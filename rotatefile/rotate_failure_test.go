package rotatefile

import (
	"context"
	"errors"
	"github.com/bpcoder16/pixiu/logit"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestRotateWriteFailureKeepsPreviousPeriodAndRecovers(t *testing.T) {
	for _, failure := range []string{"open", "link"} {
		t.Run(failure, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
			now := periodStart(time.Now(), time.Hour)
			r, err := openFile(path, defaultConfig(), now.Add(-time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = r.Close() })
			previous := r.f.Name()
			if _, err := r.f.Write([]byte("previous\n")); err != nil {
				t.Fatal(err)
			}
			blocked := r.periodPath(now)
			if failure == "open" {
				err = os.Mkdir(blocked, 0o755)
			} else {
				blocked = path
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				err = os.WriteFile(path, []byte("do not overwrite"), 0o644)
			}
			if err != nil {
				t.Fatal(err)
			}
			if n, err := r.Write([]byte("must not enter previous period\n")); n != 0 || err == nil {
				t.Fatalf("blocked Write = %d, %v", n, err)
			}
			if data, err := os.ReadFile(previous); err != nil || string(data) != "previous\n" {
				t.Fatalf("previous period changed: %q, %v", data, err)
			}
			if failure == "link" {
				if data, err := os.ReadFile(path); err != nil || string(data) != "do not overwrite" {
					t.Fatalf("conflicting path changed: %q, %v", data, err)
				}
			} else {
				assertLink(t, path, previous)
			}
			if err := os.Remove(blocked); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Write([]byte("current\n")); err != nil {
				t.Fatalf("retry: %v", err)
			}
			assertLink(t, path, r.periodPath(now))
			if data, err := os.ReadFile(path); err != nil || string(data) != "current\n" {
				t.Fatalf("current period: %q, %v", data, err)
			}
		})
	}
}

func TestRotateCleanupFailureRetriesOnNextTick(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("需要通过目录权限限制 ReadDir")
	}
	stderr := captureRotateStderr(t)
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "app.log")
		cfg := defaultConfig()
		cfg.maxFiles = 3
		r, err := openFile(path, cfg, time.Now().Add(-time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		previous := r.periodPath(r.boundary.Add(-2 * time.Hour))
		for _, name := range []string{previous, r.periodPath(r.boundary.Add(-time.Hour))} {
			if err := os.WriteFile(name, []byte("archive\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		callbacks := 0
		l := logit.MustNew(logit.OptWriter(logit.NewWriter(r)), logit.OptOnWriteError(func(error) { callbacks++ }))
		l.Info(context.Background(), "current")
		if err := r.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o300); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(dir, 0o700)
		if _, err := os.ReadDir(dir); !os.IsPermission(err) {
			t.Skipf("无法模拟目录读取失败: %v", err)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		failedOutput := stderr()
		if !strings.Contains(failedOutput, "rotatefile: cleanup") || !strings.Contains(failedOutput, path) {
			t.Fatalf("定时清理错误未输出到 stderr: %q", failedOutput)
		}
		stats := l.(logit.WriteErrorStats)
		if callbacks != 0 || stats.WriteErrors() != 0 || stats.LastWriteError() != nil {
			t.Fatal("后台错误不应进入 Write 错误统计或回调")
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		l.Info(context.Background(), "no immediate retry")
		if err := r.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(previous); err != nil {
			t.Fatalf("Write/Sync 不应提前重试清理: %v", err)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if _, err := os.Stat(previous); !os.IsNotExist(err) {
			t.Fatalf("下一个 tick 未清理过期文件: %v", err)
		}
		if stderr() != failedOutput {
			t.Fatal("成功清理不应重复报告历史错误")
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close 不应返回历史清理错误: %v", err)
		}
	})
}

func TestRotateRejectsNonRegularPeriodFile(t *testing.T) {
	now := periodStart(time.Now(), time.Hour)
	for _, kind := range []string{"symlink", "dangling_symlink", "fifo", "dir"} {
		t.Run("open/"+kind, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "app.log")
			periodPath := path + "." + now.Format(hourlyLayout)
			outside := filepath.Join(dir, "outside.txt")
			switch kind {
			case "symlink":
				if err := os.WriteFile(outside, []byte("keep"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, periodPath); err != nil {
					t.Fatal(err)
				}
			case "dangling_symlink":
				if err := os.Symlink(outside, periodPath); err != nil {
					t.Fatal(err)
				}
			case "fifo":
				if err := syscall.Mkfifo(periodPath, 0o644); err != nil {
					t.Fatal(err)
				}
			case "dir":
				if err := os.Mkdir(periodPath, 0o755); err != nil {
					t.Fatal(err)
				}
			}

			r, err := openFile(path, defaultConfig(), now)
			if err == nil {
				_ = r.Close()
				t.Fatalf("openFile 接受了非普通时段文件(%s)", kind)
			}
			if kind == "dir" && !errors.Is(err, syscall.EISDIR) {
				t.Fatalf("目录冲突应保留系统路径错误: %v", err)
			}
			if kind == "symlink" {
				if data, readErr := os.ReadFile(outside); readErr != nil || string(data) != "keep" {
					t.Fatalf("软链目标文件被修改: %q, %v", data, readErr)
				}
			}
			if kind == "dangling_symlink" {
				if _, statErr := os.Stat(outside); !os.IsNotExist(statErr) {
					t.Fatalf("悬空软链目标不应被创建: %v", statErr)
				}
			}
			if _, statErr := os.Lstat(path); !os.IsNotExist(statErr) {
				t.Fatalf("构造失败不应创建稳定软链: %v", statErr)
			}
		})

		t.Run("rotate/"+kind, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "app.log")
			r, err := openFile(path, defaultConfig(), now.Add(-time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = r.Close() })
			previous := r.f.Name()
			if _, err := r.f.Write([]byte("previous\n")); err != nil {
				t.Fatal(err)
			}

			periodPath := r.periodPath(now)
			outside := filepath.Join(dir, "outside.txt")
			switch kind {
			case "symlink":
				if err := os.WriteFile(outside, []byte("keep"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, periodPath); err != nil {
					t.Fatal(err)
				}
			case "dangling_symlink":
				if err := os.Symlink(outside, periodPath); err != nil {
					t.Fatal(err)
				}
			case "fifo":
				if err := syscall.Mkfifo(periodPath, 0o644); err != nil {
					t.Fatal(err)
				}
			case "dir":
				if err := os.Mkdir(periodPath, 0o755); err != nil {
					t.Fatal(err)
				}
			}

			if n, writeErr := r.Write([]byte("blocked\n")); n != 0 || writeErr == nil {
				t.Fatalf("轮转遇到非普通时段文件(%s)应失败: n=%d, err=%v", kind, n, writeErr)
			} else if kind == "dir" && !errors.Is(writeErr, syscall.EISDIR) {
				t.Fatalf("目录冲突应保留系统路径错误: %v", writeErr)
			}
			assertLink(t, path, previous)
			if data, readErr := os.ReadFile(previous); readErr != nil || string(data) != "previous\n" {
				t.Fatalf("轮转失败不应写入旧时段文件: %q, %v", data, readErr)
			}
			if kind == "symlink" {
				if data, readErr := os.ReadFile(outside); readErr != nil || string(data) != "keep" {
					t.Fatalf("软链目标文件被修改: %q, %v", data, readErr)
				}
			}
			if kind == "dangling_symlink" {
				if _, statErr := os.Stat(outside); !os.IsNotExist(statErr) {
					t.Fatalf("悬空软链目标不应被创建: %v", statErr)
				}
			}

			// 移除冲突后下一次写入应能正常轮转恢复。
			if err := os.Remove(periodPath); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Write([]byte("recovered\n")); err != nil {
				t.Fatalf("移除冲突后重试失败: %v", err)
			}
			assertLink(t, path, periodPath)
			if data, err := os.ReadFile(path); err != nil || string(data) != "recovered\n" {
				t.Fatalf("恢复后当前时段内容异常: %q, %v", data, err)
			}
		})
	}
}
