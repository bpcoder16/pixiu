package rotatefile

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// readAll 只读取实际日志文件，避免通过 path 软链重复读取活动文件。
func readAll(t *testing.T, dir, prefix string) (string, int) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	files := 0
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), prefix+".") || !e.Type().IsRegular() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		sb.Write(data)
		files++
	}
	return sb.String(), files
}

func assertLink(t *testing.T, path, target string) {
	t.Helper()
	got, err := os.Readlink(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != filepath.Base(target) {
		t.Fatalf("link %s = %q, want %q", path, got, filepath.Base(target))
	}
}

func TestRotateCreatesPeriodFileAndStableLink(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	w, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	r := w
	want := path + "." + periodStart(time.Now(), time.Hour).Format(hourlyLayout)
	assertLink(t, path, want)
	if _, err := w.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("关闭后 Sync 应返回 ErrClosed: %v", err)
	}
	if err := w.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("重复 Close 应返回 ErrClosed: %v", err)
	}
	data, err := os.ReadFile(want)
	if err != nil || string(data) != "hello\n" {
		t.Fatalf("period file: data=%q, err=%v", data, err)
	}
	if _, err := w.Write([]byte("after close")); err == nil {
		t.Fatal("Write after Close succeeded")
	}
}

func TestRotateConcurrent(t *testing.T) {
	dir := t.TempDir()
	w, err := New(filepath.Join(dir, "app.log"))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if _, err := w.Write([]byte(fmt.Sprintf("g%d-j%03d\n", n, j))); err != nil {
					t.Errorf("Write: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	all, _ := readAll(t, dir, "app.log")
	if got := strings.Count(all, "\n"); got != 800 {
		t.Errorf("lines = %d, want 800", got)
	}
}

func TestRotateRejectsRegularPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	if err := os.WriteFile(path, []byte("old data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := New(path); err == nil {
		t.Fatal("regular path was accepted as stable link")
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "old data" {
		t.Fatalf("old path changed: data=%q, err=%v", data, err)
	}
}

func TestRotateLongNameLeavesNoTemporaryFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, strings.Repeat("a", 220)+".log")
	w, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("hello\n")); err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "hello\n" {
		t.Fatalf("长文件名日志内容异常: %q, %v", data, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("目录应只有稳定软链和实际日志文件: %v, %v", entries, err)
	}
}

func TestRotatePreservesSymlinkDirPrefixForWriteAndCleanup(t *testing.T) {
	root := t.TempDir()
	actualParent := filepath.Join(root, "nested", "target")
	actualDir := filepath.Join(root, "nested", "logs")
	otherDir := filepath.Join(root, "logs")
	for _, dir := range []string{actualParent, actualDir, otherDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	linkDir := filepath.Join(root, "link")
	if err := os.Symlink(actualParent, linkDir); err != nil {
		t.Fatal(err)
	}

	now := periodStart(time.Now(), time.Hour)
	// link/../logs 经文件系统解析落在 nested/logs，而词法 Clean 会误指向 root/logs。
	path := linkDir + "/../logs/app.log"
	for i := 2; i <= 5; i++ {
		suffix := now.Add(-time.Duration(i) * time.Hour).Format(hourlyLayout)
		for _, dir := range []string{actualDir, otherDir} {
			if err := os.WriteFile(filepath.Join(dir, "app.log."+suffix), []byte("archive\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}

	cfg := defaultConfig()
	cfg.maxFiles = 3
	r, err := openFile(path, cfg, now.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.f.Write([]byte("first\n")); err != nil {
		_ = r.Close()
		t.Fatal(err)
	}
	if _, err := r.Write([]byte("second\n")); err != nil {
		_ = r.Close()
		t.Fatal(err)
	}
	if err := r.cleanup(); err != nil {
		_ = r.Close()
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	if _, otherCount := readAll(t, otherDir, "app.log"); otherCount != 4 {
		t.Fatalf("无关目录文件数 = %d，期望保持 4 不被误删", otherCount)
	}
	if _, actualCount := readAll(t, actualDir, "app.log"); actualCount != 3 {
		t.Fatalf("实际写入目录文件数 = %d，期望清理至 3", actualCount)
	}
	wantTarget := filepath.Join(actualDir, "app.log."+now.Format(hourlyLayout))
	assertLink(t, filepath.Join(actualDir, "app.log"), wantTarget)
	if data, err := os.ReadFile(path); err != nil || string(data) != "second\n" {
		t.Fatalf("稳定软链内容异常: %q, %v", data, err)
	}

	// 目标子目录尚未创建时，也必须通过原始前缀建在 nested/newlogs，而不是 root/newlogs。
	newPath := linkDir + "/../newlogs/app.log"
	created, err := New(newPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "nested", "newlogs", "app.log")); err != nil {
		t.Fatalf("新目录未按软链前缀创建: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "newlogs")); !os.IsNotExist(err) {
		t.Fatalf("不应在词法 Clean 目录创建文件: %v", err)
	}
}

func TestRotateRejectsDirectoryLikePath(t *testing.T) {
	dir := t.TempDir()
	cases := []string{
		"/",
		filepath.Join(dir, "sub") + "/",
		dir + "/.",
		dir + "/..",
	}
	for _, path := range cases {
		w, err := New(path)
		if err == nil {
			_ = w.Close()
			t.Errorf("New 接受了非文件路径 %q", path)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("无效路径构造失败后不应残留目录或文件: %v", entries)
	}
}
