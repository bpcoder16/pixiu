package rotatefile

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

func TestRotateNamesPreviousPeriodAtBoundary(t *testing.T) {
	loc := time.FixedZone("CST", 8*3600)
	boundary := time.Date(2026, 9, 23, 0, 0, 0, 0, loc)
	for _, tt := range []struct {
		name   string
		every  time.Duration
		before time.Time
		old    string
		new    string
	}{
		{"hour", time.Hour, boundary.Add(-time.Minute), "2026092223", "2026092300"},
		{"day", 24 * time.Hour, boundary.Add(-time.Hour), "20260922", "20260923"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
			cfg := defaultConfig()
			cfg.every = tt.every
			r, err := openFile(path, cfg, tt.before)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			oldPath := path + "." + tt.old
			assertLink(t, path, oldPath)
			if _, err := r.f.Write([]byte("previous\n")); err != nil {
				t.Fatal(err)
			}
			r.mu.Lock()
			err = r.advanceLocked(boundary)
			r.mu.Unlock()
			if err != nil {
				t.Fatalf("轮转后当前时段应就绪: %v", err)
			}
			newPath := path + "." + tt.new
			assertLink(t, path, newPath)
			if data, err := os.ReadFile(oldPath); err != nil || string(data) != "previous\n" {
				t.Fatalf("previous period: data=%q, err=%v", data, err)
			}
			if data, err := os.ReadFile(newPath); err != nil || len(data) != 0 {
				t.Fatalf("new period: data=%q, err=%v", data, err)
			}
			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil || len(entries) != 3 {
				t.Fatalf("轮转后应只有软链和两个时段文件: %v, %v", entries, err)
			}
		})
	}
}

func TestRotateRestartOpensCurrentPeriodWithoutBackfill(t *testing.T) {
	loc := time.FixedZone("CST", 8*3600)
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := defaultConfig()
	cfg.every = 24 * time.Hour
	first := time.Date(2026, 9, 23, 0, 0, 0, 0, loc)
	r, err := openFile(path, cfg, first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.f.Write([]byte("old\n")); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := openFile(path, cfg, first.AddDate(0, 0, 3))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertLink(t, path, path+".20260926")
	if _, err := reopened.f.Write([]byte("new\n")); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"20260923": "old\n", "20260926": "new\n"} {
		data, err := os.ReadFile(path + "." + name)
		if err != nil || string(data) != want {
			t.Fatalf("%s: data=%q, err=%v", name, data, err)
		}
	}
	for _, name := range []string{"20260924", "20260925"} {
		if _, err := os.Stat(path + "." + name); !os.IsNotExist(err) {
			t.Fatalf("downtime file %s exists: %v", name, err)
		}
	}
}

func TestRotateRestartWithinPeriodAppends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "app.log")
		first, err := New(path)
		if err != nil {
			t.Fatal(err)
		}
		defer first.Close()
		if _, err := first.Write([]byte("first\n")); err != nil {
			t.Fatal(err)
		}
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		second, err := New(path)
		if err != nil {
			t.Fatal(err)
		}
		defer second.Close()
		if _, err := second.Write([]byte("second\n")); err != nil {
			t.Fatal(err)
		}
		if err := second.Close(); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil || string(data) != "first\nsecond\n" {
			t.Fatalf("same period: data=%q, err=%v", data, err)
		}
	})
}

func TestRotateMaxFilesCountsCurrentPhysicalFile(t *testing.T) {
	loc := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, loc)
	path := filepath.Join(t.TempDir(), "app.log")
	for i := 1; i <= 4; i++ {
		name := path + "." + now.Add(-time.Duration(i)*time.Hour).Format(hourlyLayout)
		if err := os.WriteFile(name, []byte("archive"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg := defaultConfig()
	cfg.maxFiles = 3
	r, err := openFile(path, cfg, now)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	_, count := readAll(t, filepath.Dir(path), "app.log")
	if count != 3 {
		t.Fatalf("physical files = %d, want 3", count)
	}
	for _, age := range []int{1, 2} {
		name := path + "." + now.Add(-time.Duration(age)*time.Hour).Format(hourlyLayout)
		if _, err := os.Stat(name); err != nil {
			t.Fatalf("recent archive missing: %s: %v", name, err)
		}
	}
}

func TestRotateMaxFilesThreeKeepsPreviousPeriods(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	cfg := defaultConfig()
	cfg.maxFiles = 3
	start := time.Date(2026, 9, 22, 23, 0, 0, 0, time.Local)
	r, err := openFile(path, cfg, start)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for i := 1; i <= 3; i++ {
		r.mu.Lock()
		err := r.advanceLocked(start.Add(time.Duration(i) * time.Hour))
		r.mu.Unlock()
		if err != nil {
			t.Fatalf("轮转失败: %v", err)
		}
	}
	if err := r.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := r.cleanup(); err != nil {
		t.Fatal(err)
	}
	_, count := readAll(t, filepath.Dir(path), "app.log")
	if count != 3 {
		t.Fatalf("physical files = %d, want 3", count)
	}
	for i := 1; i <= 3; i++ {
		if _, err := os.Stat(r.periodPath(start.Add(time.Duration(i) * time.Hour))); err != nil {
			t.Fatalf("应保留当前及最近两个历史文件: %v", err)
		}
	}
	assertLink(t, path, path+".2026092302")
}

func TestRotateCleanupUsesSameDirectoryAsPeriodFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows 会先按路径文本折叠 ..")
	}
	root := t.TempDir()
	storage := filepath.Join(root, "storage")
	instance := filepath.Join(storage, "instance")
	if err := os.MkdirAll(instance, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "current")
	if err := os.Symlink(instance, link); err != nil {
		t.Fatal(err)
	}
	// 两个目录放入同名历史文件，确保清理只影响实际写入的目录。
	for _, dir := range []string{root, storage} {
		for _, suffix := range []string{"2000010100", "2000010101", "2000010102", "2000010103"} {
			if err := os.WriteFile(filepath.Join(dir, "app.log."+suffix), []byte("archive"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	// 保留原始的 ..，由文件系统解析 current 后再回到 storage。
	r, err := New(link+"/../app.log", OptMaxFiles(3))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := os.Stat(filepath.Join(storage, "app.log")); err != nil {
		t.Fatalf("实际目录的稳定软链不可读: %v", err)
	}
	if _, count := readAll(t, storage, "app.log"); count != 3 {
		t.Errorf("实际目录有 %d 个时段文件，期望 3 个", count)
	}
	if _, count := readAll(t, root, "app.log"); count != 4 {
		t.Errorf("其他目录的历史文件只剩 %d 个，期望保留全部 4 个", count)
	}
}

func TestRotateCleanupCountsCurrentPeriodAndPreservesUnrelatedFiles(t *testing.T) {
	for _, tt := range []struct {
		name      string
		every     time.Duration
		current   string
		expired   string
		preserved []string
		directory string
		symlink   string
	}{
		{
			name:      "day",
			every:     24 * time.Hour,
			current:   "20260923",
			expired:   "20260918",
			preserved: []string{"20260921", "20260922", "2026092210", "2026092222", "20260999", "20261301", "20260230", "2026092200.gz", "notes"},
			directory: "20260924",
			symlink:   "20260925",
		},
		{
			name:      "hour",
			every:     time.Hour,
			current:   "2026092312",
			expired:   "2026083123",
			preserved: []string{"2026090100", "2026092300", "20260921", "20260922", "2026092324", "2026130100", "2026023000", "2026092200.gz", "notes"},
			directory: "2026092313",
			symlink:   "2026092314",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.log")
			for _, suffix := range append([]string{tt.expired}, tt.preserved...) {
				if err := os.WriteFile(path+"."+suffix, []byte("keep data"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			// 排在当前文件之后的目录和软链也不能占用保留名额。
			if err := os.Mkdir(path+"."+tt.directory, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Base(path)+".notes", path+"."+tt.symlink); err != nil {
				t.Fatal(err)
			}
			cfg := defaultConfig()
			cfg.every = tt.every
			cfg.maxFiles = 3
			r, err := openFile(path, cfg, time.Date(2026, 9, 23, 12, 0, 0, 0, time.Local))
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if _, err := os.Stat(path + "." + tt.expired); !os.IsNotExist(err) {
				t.Fatalf("最旧时段文件未删除: %v", err)
			}
			for _, suffix := range append(tt.preserved, tt.symlink) {
				if data, err := os.ReadFile(path + "." + suffix); err != nil || string(data) != "keep data" {
					t.Errorf("应保留文件 %s: %q, %v", suffix, data, err)
				}
			}
			if info, err := os.Stat(path + "." + tt.directory); err != nil || !info.IsDir() {
				t.Fatalf("无关目录被修改: %v", err)
			}
			assertLink(t, path, path+"."+tt.current)
		})
	}
}

func TestRotateRejectsInvalidPeriodAndFileLimit(t *testing.T) {
	for _, opts := range [][]Option{
		{OptEvery(0)},
		{OptEvery(-time.Hour)},
		{OptEvery(5 * time.Minute)},
		{OptEvery(2 * time.Hour)},
		{OptMaxFiles(1)},
		{OptMaxFiles(2)},
		{OptMaxFiles(0)},
		{OptMaxFiles(-1)},
	} {
		_, err := New(filepath.Join(t.TempDir(), "app.log"), opts...)
		if err == nil {
			t.Fatalf("New accepted invalid options: %v", opts)
		}
	}
}

func TestRotateRejectsRelativePath(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, path := range []string{"app.log", "./app.log"} {
		if w, err := New(path); err == nil {
			_ = w.Close()
			t.Errorf("New accepted relative path %q", path)
		}
	}
}

func TestPeriodStart(t *testing.T) {
	loc := time.FixedZone("CST", 8*3600)
	base := time.Date(2026, 9, 23, 10, 37, 22, 0, loc)
	for _, tt := range []struct {
		every time.Duration
		start string
	}{
		{time.Hour, "2026-09-23 10:00:00"},
		{24 * time.Hour, "2026-09-23 00:00:00"},
	} {
		start := periodStart(base, tt.every)
		if got := start.Format("2006-01-02 15:04:05"); got != tt.start {
			t.Errorf("periodStart(%v) = %s, want %s", tt.every, got, tt.start)
		}
	}
}
