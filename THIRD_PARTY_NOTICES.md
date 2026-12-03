# Pixiu 第三方软件声明

Pixiu 自身采用 Apache License 2.0。顶层基础包的生产代码只使用 Go 标准库。`infra/` 按包引入第三方 Go 模块，其中 `infra/ginx` 还随仓库分发 OpenAPI 文档页的 JavaScript 和 CSS。发布应用时，应按实际编入程序或随程序分发的组件核对许可和署名。[Pixiu 许可证](LICENSE) · [Go 模块定义](go.mod)

[内嵌前端资源](#内嵌前端资源) · [Go 直接依赖](#go-直接依赖) · [组件附带的其他声明](#组件附带的其他声明) · [核对具体发行物](#核对具体发行物)

## 内嵌前端资源

`infra/ginx` 的文档页通过 `go:embed` 加载以下三个文件。前两个取自 npm 发布包 **`@stoplight/elements@9.0.28`**。Stoplight Elements 采用 Apache-2.0，打包进其 JavaScript 的组件保留各自的许可和署名。[上游发布包](https://registry.npmjs.org/@stoplight/elements/-/elements-9.0.28.tgz) · [随附许可证](infra/ginx/elements/LICENSE)

| 文件 | 来源与修改 |
| --- | --- |
| `elements/web-components.min.js` | **Pixiu 修改了上游 JavaScript。** 对标有 `x-pixiu-bearer` 的 Swagger 2.0 认证方案，在线调试和生成的请求示例会为 `Authorization` 补齐一次 `Bearer` 前缀。[补丁脚本](infra/ginx/elements/patch-bearer.mjs) |
| `elements/styles.min.css` | Stoplight Elements 原版样式表。[资源来源及 SHA-256](infra/ginx/elements/README.md) |
| `openapi.js` | Pixiu 编写的页面加载脚本，负责适配文档地址和文件上传参数。[加载脚本](infra/ginx/openapi.js) |

在仓库根目录运行 `node infra/ginx/elements/patch-bearer.mjs --check` 可校验 JavaScript 补丁。分发带有这些资源的程序时，应随发行材料保留适用的许可证和组件声明。下表摘列部分署名，完整内容见发布包随附的声明文件。[上游组件声明原文](infra/ginx/elements/web-components.min.js.LICENSE.txt)

| 组件 | 上游署名与许可 |
| --- | --- |
| Font Awesome Free 6.1.1 | Copyright 2022 Fonticons, Inc. 图标采用 CC BY 4.0，字体采用 SIL OFL 1.1，代码采用 MIT。[Font Awesome 许可说明](https://fontawesome.com/license/free) |
| EventEmitter 5.2.9 | Oliver Caldwell，Unlicense |
| ieee754 | Feross Aboukhadijeh，BSD-3-Clause |
| React、React DOM 16.14.0 | Facebook, Inc. and its affiliates，MIT |
| React Router、React Router DOM 6.28.0 | Remix Software Inc.，MIT |

## Go 直接依赖

下表列出 `go.mod` 中的直接依赖，许可证取自对应版本的模块根目录，所列版权署名取自该版许可证、`NOTICE` 或源码文件头。单独许可的文件和数据见下节。Go 会按应用导入的包选择参与构建的代码。测试直接导入的模块也在表中，例如 `infra/natsx` 使用 `nats.go` 连接 NATS，测试使用 `nats-server/v2` 启动本地服务。

| Go 模块 | 版本 | 根许可证及上游署名 | 在 Pixiu 中的用途 |
| --- | --- | --- | --- |
| `github.com/ClickHouse/ch-go` | `v0.76.0` | Apache-2.0 · [2016–2023 ClickHouse, Inc.](https://github.com/ClickHouse/ch-go/blob/v0.76.0/LICENSE) | `infra/clickhousex` 测试直接使用原生协议类型，生产驱动 `clickhouse-go/v2` 也使用该模块 |
| `github.com/ClickHouse/clickhouse-go/v2` | `v2.51.0` | Apache-2.0 · [2016–2023 ClickHouse, Inc.](https://github.com/ClickHouse/clickhouse-go/blob/v2.51.0/LICENSE) | ClickHouse Go 驱动 |
| `github.com/alibabacloud-go/darabonba-openapi/v2` | `v2.2.6` | Apache-2.0 · [2009–至今 Alibaba Cloud](https://pkg.go.dev/github.com/alibabacloud-go/darabonba-openapi/v2@v2.2.6?tab=licenses) | 阿里云 OpenAPI 客户端 |
| `github.com/alibabacloud-go/elasticsearch-20170613/v6` | `v6.4.2` | Apache-2.0 · [2009–至今 Alibaba Cloud](https://pkg.go.dev/github.com/alibabacloud-go/elasticsearch-20170613/v6@v6.4.2?tab=licenses) | 阿里云 Elasticsearch 管理 API |
| `github.com/alibabacloud-go/sts-20150401/v2` | `v2.1.0` | Apache-2.0 · [2009–至今 Alibaba Cloud](https://pkg.go.dev/github.com/alibabacloud-go/sts-20150401/v2@v2.1.0?tab=licenses) | 阿里云 STS API |
| `github.com/alibabacloud-go/tea` | `v1.5.4` | Apache-2.0 · [2009–至今 Alibaba Cloud](https://github.com/alibabacloud-go/tea/blob/v1.5.4/LICENSE) | 阿里云 Tea SDK 运行库 |
| `github.com/aliyun/alibabacloud-oss-go-sdk-v2` | `v1.6.1` | Apache-2.0 · [此版本未列具体版权署名](https://github.com/aliyun/alibabacloud-oss-go-sdk-v2/blob/v1.6.1/LICENSE) | 阿里云 OSS SDK |
| `github.com/aliyun/credentials-go` | `v1.4.14` | Apache-2.0 · [2009–至今 Alibaba Cloud](https://github.com/aliyun/credentials-go/blob/v1.4.14/LICENSE) | 阿里云凭据提供器 |
| `github.com/elastic/elastic-transport-go/v8` | `v8.11.0` | Apache-2.0 · [2014–2021 Elasticsearch BV](https://github.com/elastic/elastic-transport-go/blob/v8.11.0/NOTICE) | Elasticsearch HTTP 传输层 |
| `github.com/elastic/go-elasticsearch/v7` | `v7.17.10` | Apache-2.0 · [2018 Elasticsearch BV](https://github.com/elastic/go-elasticsearch/blob/v7.17.10/LICENSE) | Elasticsearch 7 客户端 |
| `github.com/elastic/go-elasticsearch/v8` | `v8.19.7` | Apache-2.0 · [2018 Elasticsearch BV](https://github.com/elastic/go-elasticsearch/blob/v8.19.7/LICENSE) | Elasticsearch 8 客户端 |
| `github.com/elastic/go-elasticsearch/v9` | `v9.5.3` | Apache-2.0 · [2018 Elasticsearch BV](https://github.com/elastic/go-elasticsearch/blob/v9.5.3/LICENSE) | Elasticsearch 9 客户端 |
| `github.com/gin-gonic/gin` | `v1.12.0` | MIT · [2014 Manuel Martínez-Almeida](https://github.com/gin-gonic/gin/blob/v1.12.0/LICENSE) | Gin 路由与中间件 |
| `github.com/go-co-op/gocron/v2` | `v2.23.2` | MIT · [2014 辣椒面](https://github.com/go-co-op/gocron/blob/v2.23.2/LICENSE) | 任务调度 |
| `github.com/go-resty/resty/v2` | `v2.17.2` | MIT · [2015–2024 Jeevanandam M.](https://github.com/go-resty/resty/blob/v2.17.2/LICENSE) | Resty HTTP 客户端 |
| `github.com/go-sql-driver/mysql` | `v1.10.2` | MPL-2.0 · [2012 The Go-MySQL-Driver Authors](https://github.com/go-sql-driver/mysql/blob/v1.10.2/driver.go) | MySQL 驱动 |
| `github.com/go-viper/mapstructure/v2` | `v2.5.0` | MIT · [2013 Mitchell Hashimoto](https://github.com/go-viper/mapstructure/blob/v2.5.0/LICENSE) | 配置到结构体的映射 |
| `github.com/golang-jwt/jwt/v5` | `v5.3.1` | MIT · [2012 Dave Grijalva、2021 golang-jwt maintainers](https://github.com/golang-jwt/jwt/blob/v5.3.1/LICENSE) | JWT 签发与验签 |
| `github.com/gorilla/websocket` | `v1.5.3` | BSD-2-Clause · [2013 The Gorilla WebSocket Authors](https://github.com/gorilla/websocket/blob/v1.5.3/LICENSE) | WebSocket 握手与读写 |
| `github.com/jackc/pgx/v5` | `v5.13.0` | MIT · [2013–2021 Jack Christensen](https://github.com/jackc/pgx/blob/v5.13.0/LICENSE) | PostgreSQL 驱动 |
| `github.com/jellydator/ttlcache/v3` | `v3.4.1` | MIT · [2022 Jellydator](https://github.com/jellydator/ttlcache/blob/v3.4.1/LICENSE) | 带 TTL 的进程内缓存 |
| `github.com/mattn/go-sqlite3` | `v1.14.53` | MIT · [2014 Yasuhiro Matsumoto](https://github.com/mattn/go-sqlite3/blob/v1.14.53/LICENSE) | SQLite 的 Go 驱动 |
| `github.com/nats-io/nats-server/v2` | `v2.15.3` | Apache-2.0 · [2012–2026 The NATS Authors](https://github.com/nats-io/nats-server/blob/v2.15.3/server/server.go) | NATS 测试用内嵌服务端 |
| `github.com/nats-io/nats.go` | `v1.56.0` | Apache-2.0 · [2012–2026 The NATS Authors](https://github.com/nats-io/nats.go/blob/v1.56.0/nats.go) | NATS Core 与 JetStream 客户端 |
| `github.com/redis/go-redis/v9` | `v9.24.0` | BSD-2-Clause · [2013 The github.com/redis/go-redis Authors](https://github.com/redis/go-redis/blob/v9.24.0/LICENSE) | Redis 客户端 |
| `github.com/robfig/cron/v3` | `v3.0.1` | MIT · [2012 Rob Figueiredo](https://github.com/robfig/cron/blob/v3.0.1/LICENSE) | Cron 表达式解析 |
| `github.com/spf13/viper` | `v1.21.0` | MIT · [2014 Steve Francia](https://github.com/spf13/viper/blob/v1.21.0/LICENSE) | 配置文件读取 |
| `github.com/swaggo/swag` | `v1.16.6` | MIT · [2017 Eason Lin](https://github.com/swaggo/swag/blob/v1.16.6/license) | OpenAPI 文档注册与读取 |
| `golang.org/x/net` | `v0.63.0` | BSD-3-Clause · [2009 The Go Authors](https://github.com/golang/net/blob/v0.63.0/LICENSE) | HTTP 头字段校验 |
| `gorm.io/driver/clickhouse` | `v0.7.0` | MIT · [2020–至今 Daniel](https://github.com/go-gorm/clickhouse/blob/v0.7.0/LICENCE)、[2013–至今 Jinzhu](https://github.com/go-gorm/clickhouse/blob/v0.7.0/License) | GORM ClickHouse 方言 |
| `gorm.io/driver/mysql` | `v1.6.0` | MIT · [2013–至今 Jinzhu](https://github.com/go-gorm/mysql/blob/v1.6.0/License) | GORM MySQL 方言 |
| `gorm.io/driver/postgres` | `v1.6.3` | MIT · [2013–至今 Jinzhu](https://github.com/go-gorm/postgres/blob/v1.6.3/License) | GORM PostgreSQL 方言 |
| `gorm.io/driver/sqlite` | `v1.6.0` | MIT · [2013–至今 Jinzhu](https://github.com/go-gorm/sqlite/blob/v1.6.0/License) | GORM SQLite 方言 |
| `gorm.io/gorm` | `v1.31.2` | MIT · [2013–至今 Jinzhu](https://github.com/go-gorm/gorm/blob/v1.31.2/LICENSE) | 数据库会话与模型操作 |

## 组件附带的其他声明

个别 Go 模块还附有 `NOTICE`、多份许可文本，或包含按其他条款授权的源码。下列条目涉及直接依赖及其依赖链。`go.mod` 中的 `// indirect` 标记可用于核对间接依赖的版本。

- **ClickHouse**。`ch-go` 的 `AUTHORS` 另列 ClickHouse, LLC. 和 The Go Faster Authors。随 `ch-go` 源码分发的上游测试辅助包 `internal/ztest` 含 Uber Technologies, Inc. 的 MIT 代码（2016、2017）。[作者名录](https://github.com/ClickHouse/ch-go/blob/v0.76.0/AUTHORS) · [测试辅助包](https://github.com/ClickHouse/ch-go/tree/v0.76.0/internal/ztest)
- **MySQL**。驱动源码采用 MPL-2.0，个人与组织署名列在 `AUTHORS`。`auth.go` 的 `authEd25519` 注明改编自 MariaDB 的 `ref10/sign.c`。MariaDB 将原始公有领域实现归于 Daniel J. Bernstein、Niels Duif、Tanja Lange、Peter Schwabe 和 Bo-Yin Yang。[作者名录](https://github.com/go-sql-driver/mysql/blob/v1.10.2/AUTHORS) · [驱动中的来源说明](https://github.com/go-sql-driver/mysql/blob/v1.10.2/auth.go#L231-L235) · [原实现及作者](https://github.com/MariaDB/server/blob/d8e6bb00888b1f82c031938f4c8ac5d97f6874c3/plugin/auth_ed25519/README)
- **SQLite**。Go 驱动的根许可为 MIT。`sqlite3.go` 还署名 G.J.R. Timmer，部分可选功能文件另署名 segment.com 或 Jakob Borg。`convert.go` 摘自 Go 的 `database/sql`，署名 2011 The Go Authors，适用 BSD-3-Clause。内嵌的 SQLite C 核心由上游作者贡献至公有领域。[驱动源码](https://github.com/mattn/go-sqlite3/tree/v1.14.53) · [转换代码](https://github.com/mattn/go-sqlite3/blob/v1.14.53/convert.go) · [Go 许可证](https://go.dev/LICENSE) · [SQLite 官方声明](https://sqlite.org/copyright.html)
- **Elasticsearch**。`elastic-transport-go/v8` 的 `NOTICE` 除 Elasticsearch BV 外，还注明包含 Apache Software Foundation 开发的软件。v7.17.10 客户端的 README 另署名 2019 Elasticsearch。v8.19.7 和 v9.5.3 客户端各自随附 `NOTICE`，两份原文均为「Elasticsearch Go Client」及「Copyright 2021 Elasticsearch B.V.」。[传输层 NOTICE](https://github.com/elastic/elastic-transport-go/blob/v8.11.0/NOTICE) · [v7 README](https://github.com/elastic/go-elasticsearch/blob/v7.17.10/README.md#license) · [v8 NOTICE](https://github.com/elastic/go-elasticsearch/blob/v8.19.7/NOTICE) · [v9 NOTICE](https://github.com/elastic/go-elasticsearch/blob/v9.5.3/NOTICE)
- **Redis**。`internal/once.go` 采用 Apache-2.0，署名 2014 The Camlistore Authors。`internal/util/atomic_min.go` 和 `atomic_max.go` 采用 ISC，署名 2023–至今 Harald Rudell，并注明由 htemelski-redis 修改。`internal/hashtag/hashtag.go` 的 CRC16 实现署名 2001–2010 Georges Menie 和 2013 The Go Authors，其引用的 C 参考实现采用 BSD-3-Clause。[Once](https://github.com/redis/go-redis/blob/v9.24.0/internal/once.go) · [AtomicMin](https://github.com/redis/go-redis/blob/v9.24.0/internal/util/atomic_min.go) · [AtomicMax](https://github.com/redis/go-redis/blob/v9.24.0/internal/util/atomic_max.go) · [CRC16 署名](https://github.com/redis/go-redis/blob/v9.24.0/internal/hashtag/hashtag.go) · [C 参考实现](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#appendix-a-crc16-reference-implementation-in-ansi-c)
- **NATS 测试服务端**。`nats-server` 的 `server/cron.go` 保留 Rob Figueiredo（2012）的 MIT 声明，`server/util.go` 的 `comma` 函数保留 Dustin Sallings 的 MIT 署名。`internal/ldap/dn.go` 另署名 Michael Mitton（2011–2015）和 go-ldap Authors（2015–2016）。Windows 证书存储适配保留 Google Inc.（2017）的 Apache-2.0 声明。[Cron](https://github.com/nats-io/nats-server/blob/v2.15.3/server/cron.go) · [数值格式化](https://github.com/nats-io/nats-server/blob/v2.15.3/server/util.go#L196-L197) · [LDAP](https://github.com/nats-io/nats-server/blob/v2.15.3/internal/ldap/dn.go) · [Windows 证书存储](https://github.com/nats-io/nats-server/blob/v2.15.3/server/certstore/certstore_windows.go)
- **Go 网络模块**。`golang.org/x/net` 根目录另附 Google 的专利授权 `PATENTS`。`idna` 在本项目的 Go 1.27 工具链下使用 Unicode 17.0.0 映射表，源数据署名 © 2025 Unicode®, Inc.，适用 Unicode-3.0。`publicsuffix` 内嵌表的数据来源见下方 MPL-2.0 源码清单。[专利授权](https://github.com/golang/net/blob/v0.63.0/PATENTS) · [IDNA 表](https://github.com/golang/net/blob/v0.63.0/idna/tables17.0.0.go) · [Unicode 源数据](https://www.unicode.org/Public/17.0.0/idna/IdnaMappingTable.txt) · [Unicode 许可](https://www.unicode.org/license.txt)
- **Gin**。`tree.go` 和 `path.go` 保留 httprouter 的 BSD-3-Clause 许可及 Julien Schmidt（2013）的署名。`path.go` 另署名 The Go Authors（2009）。部分 MIT 文件署名 Gin Core Team，贡献者另列在 `AUTHORS.md`。[路由树](https://github.com/gin-gonic/gin/blob/v1.12.0/tree.go) · [路径处理](https://github.com/gin-gonic/gin/blob/v1.12.0/path.go) · [httprouter 许可证](https://github.com/julienschmidt/httprouter/blob/v1.3.0/LICENSE) · [团队署名](https://github.com/gin-gonic/gin/blob/v1.12.0/version.go) · [作者名录](https://github.com/gin-gonic/gin/blob/v1.12.0/AUTHORS.md)
- **Resty**。`transport_js.go` 和 `transport_other.go` 按目标平台选用，均署名 2021 The Go Authors，适用 BSD-3-Clause。MIT 文件中，`digest.go` 另署名 Segev Dagan（2023）和 Philipp Wolfer（2024），`shellescape/shellescape.go` 另署名 Ahuigo（2024），上游测试 `context_test.go` 另署名 Andrew Grigorev（2016）。[JS 传输](https://github.com/go-resty/resty/blob/v2.17.2/transport_js.go) · [其他平台传输](https://github.com/go-resty/resty/blob/v2.17.2/transport_other.go) · [Go 许可证](https://go.dev/LICENSE) · [Digest](https://github.com/go-resty/resty/blob/v2.17.2/digest.go) · [Shell 转义](https://github.com/go-resty/resty/blob/v2.17.2/shellescape/shellescape.go) · [测试署名](https://github.com/go-resty/resty/blob/v2.17.2/context_test.go)
- **Viper 与 mapstructure**。Viper 的 `stringToStringConv` 和 `stringToIntConv` 改编自 pflag，原代码采用 BSD-3-Clause，署名 2012 Alex Ogier 和 The Go Authors。mapstructure 的 `internal/errors/join_go1_19.go` 采用 Go 的 BSD-3-Clause 许可，署名 2022 The Go Authors，仅在 Go 1.20 之前编译。[Viper 转换函数](https://github.com/spf13/viper/blob/v1.21.0/viper.go#L1339-L1365) · [pflag 许可证](https://github.com/spf13/pflag/blob/d5e0c0615acee7028e1e2740a11102313be88de1/LICENSE) · [mapstructure 兼容实现](https://github.com/go-viper/mapstructure/blob/v2.5.0/internal/errors/join_go1_19.go) · [Go 许可证](https://go.dev/LICENSE)
- **Gorilla WebSocket**。`AUTHORS` 列出 Gary Burd、Google LLC 和 Joachim Bauch。`x_net_proxy.go` 由 `golang.org/x/net/proxy` 源码生成，适用 The Go Authors 的 BSD-3-Clause 许可。上游 Autobahn 示例中的 UTF-8 解码器另采用 MIT，署名 2008–2009 Bjoern Hoehrmann。[作者名录](https://github.com/gorilla/websocket/blob/v1.5.3/AUTHORS) · [内嵌代理代码](https://github.com/gorilla/websocket/blob/v1.5.3/x_net_proxy.go) · [Go 网络模块许可证](https://github.com/golang/net/blob/v0.63.0/LICENSE) · [示例署名](https://github.com/gorilla/websocket/blob/v1.5.3/examples/autobahn/server.go#L213-L232)
- **Swag**。`field_parser.go` 的 `parseOneOfParam2` 取自 go-playground/validator，原代码采用 MIT，署名 2015 Dean Karn。Swag 上游文档的 Gopher 图像来自 tenntenn/gopher-stickers，采用 CC BY 3.0，原角色由 Renee French 设计，贴纸由 Takuya Ueda 制作。[解析函数](https://github.com/swaggo/swag/blob/v1.16.6/field_parser.go#L668-L694) · [原代码许可证](https://github.com/go-playground/validator/blob/d4271985b44b735c6f76abc7a06532ee997f9476/LICENSE) · [Swag 图像出处](https://github.com/swaggo/swag/blob/v1.16.6/README.md#about-the-project) · [贴纸署名](https://github.com/tenntenn/gopher-stickers) · [图像许可证](https://creativecommons.org/licenses/by/3.0/)
- **golang-jwt 项目标志**。上游 README 说明该项目的标志改编自采用 MIT 许可的 JWT 标志。[v5.3.1 的标志说明](https://github.com/golang-jwt/jwt/blob/v5.3.1/README.md)
- **GORM**。语句缓存使用 `internal/lru/lru.go`，其中的过期淘汰逻辑来自 HashiCorp 的 golang-lru（MPL-2.0，2014 HashiCorp, Inc.），合入的链表实现另适用 BSD-3-Clause，署名 2009 The Go Authors。`schema/naming.go` 中的常用缩写表引用 golang/lint（BSD-3-Clause，2013 The Go Authors）。[GORM 缓存实现](https://github.com/go-gorm/gorm/blob/v1.31.2/internal/lru/lru.go) · [上游过期淘汰代码](https://github.com/hashicorp/golang-lru/blob/v2.0.7/expirable/expirable_lru.go) · [HashiCorp 许可证](https://github.com/hashicorp/golang-lru/blob/v2.0.7/LICENSE) · [链表许可证](https://github.com/hashicorp/golang-lru/blob/v2.0.7/simplelru/LICENSE_list) · [缩写表来源](https://github.com/go-gorm/gorm/blob/v1.31.2/schema/naming.go#L118-L119) · [golang/lint 许可证](https://github.com/golang/lint/blob/d0100b6bd8b3/LICENSE)
- **GORM ClickHouse 驱动**。`gorm.io/driver/clickhouse` 随附两份 MIT 文本，`LICENCE` 署名 Daniel，`License` 署名 Jinzhu，分发材料应保留两份声明。
- **YAML**。间接模块 `go.yaml.in/yaml/v3 v3.0.6` 中从 libyaml 移植的文件采用 MIT，其余文件采用 Apache-2.0。上游根目录的 `LICENSE` 列出了文件范围，`NOTICE` 保留 Canonical Ltd. 的归属。

### MPL-2.0 对应源码

下表列出 MPL-2.0 模块、GORM 改编的缓存源码，以及公共后缀表的上游数据。对外分发含 MPL 受覆盖代码的可执行文件时，应按 MPL 第 3.2 节向接收者说明如何获取相应受覆盖源码。使用未修改版本时可从下列标签或固定提交取得源码，发布者应确保获取方式可用且与实际分发版本一致。修改过受覆盖文件时，应提供包含这些修改的对应源码。[MPL-2.0 原文](https://www.mozilla.org/en-US/MPL/2.0/)

| 组件 | 引入方式 | 对应版本源码 |
| --- | --- | --- |
| `github.com/go-sql-driver/mysql` | 直接 | [v1.10.2 源码](https://codeload.github.com/go-sql-driver/mysql/zip/refs/tags/v1.10.2) |
| `github.com/hashicorp/go-version` | 间接 | [v1.9.0 源码](https://codeload.github.com/hashicorp/go-version/zip/refs/tags/v1.9.0) |
| GORM 过期 LRU | `gorm.io/gorm` 预编译语句缓存内的改编代码 | [v1.31.2 实际分发的源码](https://github.com/go-gorm/gorm/blob/v1.31.2/internal/lru/lru.go) |
| Public Suffix List | `golang.org/x/net/publicsuffix` 的内嵌数据 | [该版本的生成表及修订号](https://github.com/golang/net/blob/v0.63.0/publicsuffix/table.go) · [原始数据及 MPL-2.0 声明](https://github.com/publicsuffix/list/blob/d6c92f1bbb7433e5db7b8405c25d4035fb8ff376/public_suffix_list.dat) |

## 核对具体发行物

1. 对最终的 Go 可执行文件运行 `go version -m <可执行文件路径>`，查看构建时记录的模块版本和替换项。若程序提供内嵌 OpenAPI 文档页，还要核对上面的前端资源及随附声明。
2. 用 `go mod download -json 模块路径@版本` 取得对应源码目录（`Dir`）。检查其中的 `LICENSE`、`LICENCE`、`COPYING`、`NOTICE` 及具体文件的版权头。使用本地替换或补丁时，以实际参与构建的源码为准。
3. 按发行物包含的代码和资源附上相应材料。MIT 和 BSD 组件须保留适用的版权、许可条件和免责声明。Apache-2.0 组件需附许可证、保留适用的归属声明，并标明对文件的修改。MPL 组件还需按上节提供对应源码的获取方式。[Apache-2.0 第 4 节](https://www.apache.org/licenses/LICENSE-2.0#redistribution)
