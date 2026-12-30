package logit

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func encodeLine(level Level, fields []Field, msg string) string {
	enc := DefaultTextEncoder
	buf := enc.AppendPrefix(nil, level,
		time.Date(2026, 9, 14, 18, 0, 0, 0, time.FixedZone("CST", 8*60*60)),
		"log/x.go:42")
	for _, f := range fields {
		buf = enc.AppendField(buf, f)
	}
	buf = enc.AppendMessage(buf, msg)
	return string(enc.Finish(buf))
}

func TestTextEncoderBasicLine(t *testing.T) {
	got := encodeLine(InfoLevel, []Field{Int("uid", 42), Str("op", "login")}, "user login")
	want := "INFO: 2026-09-14T18:00:00.000+08:00 log/x.go:42 uid=[42] op=[login] msg=[user login]\n"
	if got != want {
		t.Errorf("line =\n%q\nwant\n%q", got, want)
	}
}

func TestTextEncoderFieldValues(t *testing.T) {
	ts := time.Date(2026, 9, 14, 18, 0, 0, 123000000, time.FixedZone("CST", 8*60*60))
	tests := []struct {
		desc string
		f    Field
		want string
	}{
		{"bool true", Bool("k", true), "k=[true] "},
		{"bool false", Bool("k", false), "k=[false] "},
		{"int neg", Int("k", -7), "k=[-7] "},
		{"uint64", Uint64("k", 7), "k=[7] "},
		{"float", Float64("k", 1.25), "k=[1.25] "},
		{"str", Str("k", "v"), "k=[v] "},
		{"err", Err(errors.New("boom")), "err=[boom] "},
		{"dur", Dur("k", 1500*time.Millisecond), "k=[1500.000] "},
		{"dur sub-ms", Dur("k", 500*time.Microsecond), "k=[0.500] "},
		{"dur negative", Dur("k", -1500*time.Millisecond), "k=[-1500.000] "},
		{"time", Time("k", ts), "k=[2026-09-14T18:00:00.123+08:00] "},
		{"any struct", Any("k", struct{ A int }{1}), "k=[{\"A\":1}] "},
	}
	for _, tt := range tests {
		got := string(DefaultTextEncoder.AppendField(nil, tt.f))
		if got != tt.want {
			t.Errorf("%s: %q, want %q", tt.desc, got, tt.want)
		}
	}
}

func TestTextEncoderNoCaller(t *testing.T) {
	buf := DefaultTextEncoder.AppendPrefix(nil, ErrorLevel,
		time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("CST", 8*60*60)), "")
	if string(buf) != "ERROR: 2026-01-02T03:04:05.000+08:00 " {
		t.Errorf("prefix without caller = %q", buf)
	}
}

func TestTimestampMatchesStdlib(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("load America/New_York: %v", err)
	}

	samples := []time.Time{
		{}, // 0001-01-01 UTC 零值
		time.Now(),
		time.Date(1969, 12, 31, 23, 59, 59, 999999999, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1900, 2, 28, 23, 59, 59, 123456789, time.UTC),
		time.Date(1900, 3, 1, 0, 0, 0, 1000000, time.UTC),
		time.Date(2000, 2, 29, 12, 34, 56, 789000000, time.FixedZone("CST", 8*3600)),
		time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.FixedZone("IST", 5*3600+30*60)),
		time.Date(2026, 9, 14, 0, 0, 0, 5000000, time.FixedZone("EST", -5*3600)),
		time.Date(2026, 9, 14, 18, 5, 9, 42000000, time.FixedZone("NST", -(3*3600+30*60))),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("GMT0", 0)),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("pos-submin", 30)),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("neg-submin", -30)),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("pos-oddsec", 90)),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("neg-oddsec", -90)),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("max-2digit", 99*3600+59*60)),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("min-2digit", -(99*3600+59*60))),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("over-100h", 100*3600)),
		time.Date(2026, 9, 14, 18, 5, 9, 0, time.FixedZone("under-100h", -100*3600)),
		// 夏令时切换前后
		time.Date(2026, 3, 8, 1, 59, 59, 999000000, ny),
		time.Date(2026, 3, 8, 3, 0, 0, 0, ny),
		// 回拨时本地 01:30 出现两次，从 UTC 明确选中各自的偏移。
		time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC).In(ny), // 01:30 -04:00
		time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).In(ny), // 01:30 -05:00
		// 年份边界：0000 年初、负年份、9999 年末、5 位年份
		time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(0, 2, 29, 23, 59, 59, 999000000, time.UTC),
		time.Date(0, 3, 1, 0, 0, 0, 0, time.UTC),
		time.Date(-5, 6, 15, 8, 9, 10, 11000000, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.FixedZone("max-2digit", 99*3600+59*60)),
		time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.FixedZone("min-2digit", -(99*3600+59*60))),
		time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		// UTC 年份在四位数范围内，本地年份已越界。
		time.Date(-1, 12, 31, 23, 59, 59, 999000000, time.FixedZone("west", -3600)),
		time.Date(10000, 1, 1, 0, 0, 0, 0, time.FixedZone("east", 3600)),
	}

	// 额外覆盖跨越完整 400 年闰年周期的日期样本。
	base := time.Date(1999, 12, 30, 12, 0, 0, 123000000, time.UTC)
	for days := 0; days < 400*366; days += 97 {
		samples = append(samples, base.AddDate(0, 0, days))
	}

	for _, ts := range samples {
		want := string(ts.AppendFormat(nil, timestampLayout))

		if got := string(appendTimestamp(nil, ts)); got != want {
			t.Fatalf("appendTimestamp(%v) = %q, want %q", ts, got, want)
		}
		if got := string(DefaultTextEncoder.AppendPrefix(nil, InfoLevel, ts, "")); got != "INFO: "+want+" " {
			t.Fatalf("TextEncoder.AppendPrefix(%v) = %q, want %q", ts, got, "INFO: "+want+" ")
		}
		if got := string(DefaultTextEncoder.AppendField(nil, Time("t", ts))); got != "t=["+want+"] " {
			t.Fatalf("TextEncoder.AppendField(%v) = %q, want %q", ts, got, "t=["+want+"] ")
		}
		wantJSONPrefix := `{"level":"INFO","ts":"` + want + `",`
		if got := string(DefaultJSONEncoder.AppendPrefix(nil, InfoLevel, ts, "")); got != wantJSONPrefix {
			t.Fatalf("JSONEncoder.AppendPrefix(%v) = %q, want %q", ts, got, wantJSONPrefix)
		}
		wantJSONField := `"t":"` + want + `",`
		if got := string(DefaultJSONEncoder.AppendField(nil, Time("t", ts))); got != wantJSONField {
			t.Fatalf("JSONEncoder.AppendField(%v) = %q, want %q", ts, got, wantJSONField)
		}
	}
}

func TestTextEncoderEscapesRecordBoundaries(t *testing.T) {
	got := encodeLine(InfoLevel, []Field{
		Str("text", "line1\nline2\r\nvalue]\\tail\t\x01"),
		Str("bad\nkey]", "value"),
		Err(errors.New("boom\nnext]")),
		Any("items", []string{"a]", "b\n"}),
	}, "message\nnext]\\tail")
	want := "INFO: 2026-09-14T18:00:00.000+08:00 log/x.go:42 " +
		"text=[line1\\nline2\\r\\nvalue\\]\\\\tail\\t\\x01] " +
		"bad\\nkey\\]=[value] " +
		"err=[boom\\nnext\\]] items=[[\"a\\]\",\"b\\\\n\"\\]] " +
		"msg=[message\\nnext\\]\\\\tail]\n"
	if got != want {
		t.Fatalf("escaped line =\n%q\nwant\n%q", got, want)
	}
	if bytes.Count([]byte(got), []byte{'\n'}) != 1 {
		t.Fatalf("one log call must produce one physical line: %q", got)
	}
}

func TestAppendFieldValueUnknown(t *testing.T) {
	f := Field{Key: "k", typ: invalidType}
	if got := string(appendFieldValue(nil, f)); got != "<?>" {
		t.Errorf("invalid type = %q", got)
	}
}

func TestCallerPath(t *testing.T) {
	path := CallerPath(0)
	if path == "unknown" || !bytes.Contains([]byte(path), []byte(":")) {
		t.Errorf("CallerPath(0) = %q", path)
	}
	inner := func() string { return CallerPath(1) }
	outerPath := inner()
	if outerPath == "unknown" || len(outerPath) == 0 {
		t.Errorf("CallerPath(1) = %q", outerPath)
	}
}

func TestTrimCallerPath(t *testing.T) {
	// 本包文件一定命中 moduleRoot 前缀
	got := trimCallerPath(moduleRoot + "logit/logger.go")
	if got != "logit/logger.go" {
		t.Errorf("trim module path = %q", got)
	}
	cases := []struct {
		name string
		file string
		want string
	}{
		{"pkg/mod", "/home/u/go/pkg/mod/gin@v1/gin.go", "gin@v1/gin.go"},
		{"repeated pkg/mod", "/tmp/pkg/mod/cache/pkg/mod/gin@v1/gin.go", "gin@v1/gin.go"},
		{"pkg/mod before src", "/home/u/go/pkg/mod/foo@v1/src/bar.go", "foo@v1/src/bar.go"},
		{"src", "/usr/local/go/src/net/http/server.go", "net/http/server.go"},
		{"repeated src", "/home/u/src/workspace/src/order/handler.go", "order/handler.go"},
		{"external application path", "/home/u/work/order-service/handler/order.go", "handler/order.go"},
		{"root path", "/order.go", "order.go"},
		{"bare file", "order.go", "order.go"},
	}
	for _, tc := range cases {
		if got := trimCallerPath(tc.file); got != tc.want {
			t.Errorf("%s: trimCallerPath(%q) = %q, want %q", tc.name, tc.file, got, tc.want)
		}
	}
}

func TestLastIndexFastMatchesStdlib(t *testing.T) {
	cases := []struct {
		s      string
		substr string
	}{
		{"", ""},
		{"abc", ""},
		{"", "src/"},
		{"/home/u/work/order-service/handler/order.go", "pkg/mod/"},
		{"/home/u/work/order-service/handler/order.go", "src/"},
		{"src/", "src/"},
		{"src/a/src/", "src/"},
		{"/a/src/b/src/c.go", "src/"},
		{"/a/pkg/mod/b/pkg/mod/c.go", "pkg/mod/"},
		{"aaaaa", "aa"},
		{"abababa", "aba"},
	}
	for _, tc := range cases {
		got := lastIndexFast(tc.s, tc.substr)
		want := strings.LastIndex(tc.s, tc.substr)
		if got != want {
			t.Errorf("lastIndexFast(%q, %q) = %d, want %d", tc.s, tc.substr, got, want)
		}
	}
}

func TestNewLogIDConcurrentUnique(t *testing.T) {
	const (
		workers   = 16
		perWorker = 64
	)
	ids := make(chan string, workers*perWorker)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				ids <- NewLogID()
			}
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[string]struct{}, workers*perWorker)
	for id := range ids {
		assertUUIDV4(t, id)
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate concurrent logid %s", id)
		}
		seen[id] = struct{}{}
	}
}

func assertUUIDV4(t *testing.T, id string) {
	t.Helper()
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		t.Fatalf("logid %q is not a canonical UUID", id)
	}
	if id != strings.ToLower(id) {
		t.Fatalf("logid %q contains uppercase hex", id)
	}
	raw, err := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
	if err != nil {
		t.Fatalf("decode logid %q: %v", id, err)
	}
	if raw[6]&0xf0 != 0x40 {
		t.Fatalf("logid %q version = %x, want 4", id, raw[6]>>4)
	}
	if raw[8]&0xc0 != 0x80 {
		t.Fatalf("logid %q variant bits = %08b, want 10xxxxxx", id, raw[8])
	}
}
