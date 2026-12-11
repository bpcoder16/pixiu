package jsonx

import (
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
)

func TestDecodeOneSingleValue(t *testing.T) {
	for _, tt := range []struct {
		name  string
		input string
		want  any
	}{
		{"对象", `{"count":1}`, map[string]any{"count": float64(1)}},
		{"首尾空白", " \n{\"count\":1}\t\r\n", map[string]any{"count": float64(1)}},
		{"数组", `[1,true]`, []any{float64(1), true}},
		{"字符串", `"value"`, "value"},
		{"数字", `42`, float64(42)},
		{"布尔值", `true`, true},
		{"空值", `null`, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, split := range []bool{false, true} {
				var reader io.Reader = strings.NewReader(tt.input)
				if split {
					reader = iotest.OneByteReader(reader)
				}
				var got any
				if err := DecodeOne(reader, &got); err != nil || !reflect.DeepEqual(got, tt.want) {
					t.Fatalf("分段=%v: got=%#v err=%v, want=%#v", split, got, err, tt.want)
				}
			}
		})
	}
}

func TestDecodeOneIgnoresTrailingContent(t *testing.T) {
	for _, input := range []string{
		`{"count":1}{"count":2}`,
		`{"count":1} null`,
		`{"count":1} 2`,
		`{"count":1} []`,
		`{"count":1} "text"`,
		`{"count":1} true`,
		`{"count":1} trailing`,
		`{"count":1} {`,
		"{\"count\":1}\v",
		"{\"count\":1}\f",
		"{\"count\":1}\u00a0",
		"{\"count\":1}\x00",
	} {
		t.Run(input, func(t *testing.T) {
			for _, split := range []bool{false, true} {
				var reader io.Reader = strings.NewReader(input)
				if split {
					reader = iotest.OneByteReader(reader)
				}
				var got struct {
					Count int `json:"count"`
				}
				if err := DecodeOne(reader, &got); err != nil || got.Count != 1 {
					t.Fatalf("分段=%v: 应只解析首值: got=%v err=%v", split, got, err)
				}
			}
		})
	}
}

func TestDecodeOneDoesNotReadAfterFirstValue(t *testing.T) {
	for _, input := range []string{`{"count":1}`, `[1]`, `"value" `, `42 `, `true `, `null `} {
		t.Run(input, func(t *testing.T) {
			// 单个标量保留分隔空白，避免将解析首值所需的读取误判为尾部检查。
			reader := io.MultiReader(strings.NewReader(input), iotest.ErrReader(errors.New("不应额外读取 EOF")))
			var got any
			if err := DecodeOne(reader, &got); err != nil {
				t.Fatalf("首值解析成功后不应继续读取: %v", err)
			}
		})
	}
}

func TestDecodeOneStandardSemantics(t *testing.T) {
	for _, input := range []string{"", " \n\t"} {
		var got any
		if err := DecodeOne(strings.NewReader(input), &got); err != io.EOF {
			t.Fatalf("空输入错误=%v, want EOF", err)
		}
	}
	var got struct {
		Count int `json:"count"`
	}
	if err := DecodeOne(strings.NewReader(`{"count":1,"unknown":true}`), &got); err != nil || got.Count != 1 {
		t.Fatalf("未知字段应沿用标准库行为: got=%v err=%v", got, err)
	}
	var typeErr *json.UnmarshalTypeError
	if err := DecodeOne(strings.NewReader(`{"count":"invalid"}`), &got); !errors.As(err, &typeErr) {
		t.Fatalf("目标类型错误未保留: %v", err)
	}
	var invalidTarget *json.InvalidUnmarshalError
	if err := DecodeOne(strings.NewReader(`{}`), got); !errors.As(err, &invalidTarget) {
		t.Fatalf("非法目标错误未保留: %v", err)
	}
}

// 同一次 Read 可以同时返回有效字节与读取错误；后续读取不再重复该错误。
type finalErrorReader struct {
	data        string
	err         error
	readPastEnd bool
}

func (r *finalErrorReader) Read(p []byte) (int, error) {
	if r.data == "" {
		r.readPastEnd = true
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if r.data == "" {
		return n, r.err
	}
	return n, nil
}

func TestDecodeOnePreservesReadErrors(t *testing.T) {
	readErr := errors.New("读取失败")
	for _, input := range []string{`{"count":1}`, `{"count":`, `{"count":]}`, `42`, " "} {
		t.Run(input, func(t *testing.T) {
			reader := &finalErrorReader{data: input, err: readErr}
			var got any
			err := DecodeOne(reader, &got)
			if reader.readPastEnd {
				t.Fatal("读取出错后不应再次读取底层 Reader")
			}
			if !errors.Is(err, readErr) {
				t.Fatalf("读取错误丢失: %v", err)
			}
			if input == `{"count":]}` {
				var syntaxErr *json.SyntaxError
				if !errors.As(err, &syntaxErr) {
					t.Fatalf("语法错误丢失: %v", err)
				}
			} else if err != readErr {
				t.Fatalf("应原样返回读取错误: %v", err)
			}
		})
	}
	var got any
	if err := DecodeOne(&finalErrorReader{data: `{"count":1}`, err: io.EOF}, &got); err != nil {
		t.Fatalf("有效 JSON 随 EOF 返回不应失败: %v", err)
	}
}

type readErrorWithDetail struct {
	detail any
}

func (readErrorWithDetail) Error() string { return "读取失败" }

func TestDecodeOneNonComparableReadError(t *testing.T) {
	// 结构体类型可比较，但接口字段中的切片会让两个错误值的比较触发 panic。
	readErr := readErrorWithDetail{detail: []int{1}}
	var got any
	if err := DecodeOne(iotest.ErrReader(readErr), &got); !reflect.DeepEqual(err, readErr) {
		t.Fatalf("应原样返回读取错误: %v", err)
	}
}

type matchingDecodeError struct{}

func (matchingDecodeError) Error() string { return "解码失败" }

func (matchingDecodeError) Is(target error) bool {
	_, ok := target.(readErrorWithDetail)
	return ok
}

func (e matchingDecodeError) UnmarshalJSON([]byte) error { return e }

func TestDecodeOnePreservesDistinctMatchingErrors(t *testing.T) {
	// 解码错误的 Is 方法匹配读取错误，但其错误链并不包含原始读取错误。
	readErr := readErrorWithDetail{detail: "连接中断"}
	var target matchingDecodeError
	err := DecodeOne(&finalErrorReader{data: `{}`, err: readErr}, &target)
	var decodeErr matchingDecodeError
	var got readErrorWithDetail
	if !errors.As(err, &decodeErr) || !errors.As(err, &got) || got != readErr {
		t.Fatalf("应同时保留解码错误和读取错误: %v", err)
	}
}

type trackedReadCloser struct {
	io.Reader
	closed bool
}

func (r *trackedReadCloser) Close() error {
	r.closed = true
	return nil
}

func TestDecodeOneDoesNotCloseReader(t *testing.T) {
	for _, input := range []string{`{}`, `{`} {
		reader := &trackedReadCloser{Reader: strings.NewReader(input)}
		var got any
		_ = DecodeOne(reader, &got)
		if reader.closed {
			t.Fatalf("不应关闭调用方的 Reader: %q", input)
		}
	}
}
