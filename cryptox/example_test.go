package cryptox_test

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/bpcoder16/pixiu/cryptox"
)

func ExampleHMACSHA256() {
	// 生产密钥由安全配置加载；此处临时生成仅为完整示例。
	key, err := cryptox.RandomBytes(32)
	if err != nil {
		panic(err)
	}
	signer, err := cryptox.NewHMACSHA256(key)
	if err != nil {
		panic(err)
	}
	nonce, err := cryptox.RandomToken(16)
	if err != nil {
		panic(err)
	}
	body := []byte(`{"job":"42"}`)
	req, err := http.NewRequest(http.MethodPost, "https://internal.example?queue=normal", bytes.NewReader(body))
	if err != nil {
		panic(err)
	}
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	message, err := requestMessage(req, body, timestamp, nonce)
	if err != nil {
		panic(err)
	}
	signature, err := signer.Sign(message)
	if err != nil {
		panic(err)
	}
	req.Header.Set("X-Timestamp", timestamp)
	req.Header.Set("X-Nonce", nonce)
	req.Header.Set("X-Signature", hex.EncodeToString(signature))

	// 在内存中模拟 HTTP 收发。实际服务还应在入口限制请求头大小。
	var wire bytes.Buffer
	if err := req.Write(&wire); err != nil {
		panic(err)
	}
	incoming, err := http.ReadRequest(bufio.NewReader(&wire))
	if err != nil {
		panic(err)
	}
	// 接收端只用收到的请求重建签名消息，示例将正文限制为 64 KiB。
	incoming.Body = http.MaxBytesReader(nil, incoming.Body, 64<<10)
	defer incoming.Body.Close()
	receivedBody, err := io.ReadAll(incoming.Body)
	if err != nil {
		panic(err)
	}
	receivedMessage, err := requestMessage(
		incoming,
		receivedBody,
		incoming.Header.Get("X-Timestamp"),
		incoming.Header.Get("X-Nonce"),
	)
	if err != nil {
		panic(err)
	}
	receivedSignature, err := hex.DecodeString(incoming.Header.Get("X-Signature"))
	if err != nil {
		panic(err)
	}
	// 验签成功后还须校验时间窗口并原子登记 nonce。
	fmt.Println(signer.Verify(receivedMessage, receivedSignature))
	// Output: true
}

// requestMessage 是应用协议示例，不是 cryptox 的 HTTP 公共 API。
// 签名放在独立 header 中；body 为读取了大小受限的请求体后取得的原始字节。
func requestMessage(req *http.Request, body []byte, timestamp, nonce string) ([]byte, error) {
	query, err := url.ParseQuery(req.URL.RawQuery)
	if err != nil {
		return nil, err
	}
	for _, values := range query {
		if len(values) != 1 {
			return nil, fmt.Errorf("duplicate query parameter")
		}
	}
	path := req.URL.EscapedPath()
	if path == "" {
		// HTTP 发送时会把空路径写成 "/"，签名须与接收端一致。
		path = "/"
	}
	digest := sha256.Sum256(body)
	fields := []string{
		"cryptox:request:v1",
		req.Method,
		req.Host,
		path,
		query.Encode(),
		string(digest[:]),
		timestamp,
		nonce,
	}
	var message []byte
	for _, field := range fields {
		message = binary.AppendUvarint(message, uint64(len(field)))
		message = append(message, field...)
	}
	return message, nil
}

func ExampleAESGCM_EncryptToken() {
	key, err := cryptox.RandomBytes(32)
	if err != nil {
		panic(err)
	}
	box, err := cryptox.NewAESGCM(key)
	if err != nil {
		panic(err)
	}
	type share struct {
		Resource string `json:"resource"`
		Scope    string `json:"scope"`
		Expires  int64  `json:"exp"`
	}
	now := time.Now()
	payload, err := json.Marshal(share{
		Resource: "file-42",
		Scope:    "download",
		Expires:  now.Add(5 * time.Minute).Unix(),
	})
	if err != nil {
		panic(err)
	}
	token, err := box.EncryptToken(payload, "share-download")
	if err != nil {
		panic(err)
	}
	decrypted, err := box.DecryptToken(token, "share-download")
	if err != nil {
		panic(err)
	}
	var claims share
	if err := json.Unmarshal(decrypted, &claims); err != nil {
		panic(err)
	}
	if time.Now().Unix() >= claims.Expires || claims.Resource == "" || claims.Scope != "download" {
		panic("invalid share claims")
	}
	// 应用继续检查资源是否仍可分享及撤销状态，再执行下载。
	fmt.Println(claims.Resource, claims.Scope)
	// Output: file-42 download
}

func ExampleRandomToken() {
	token, err := cryptox.RandomToken(32)
	if err != nil {
		panic(err)
	}
	// 服务端保存 token 的摘要及资源、有效期；一次性使用须原子消费该记录。
	fmt.Println(len(token))
	// Output: 43
}
