# Pool - 高性能网络连接池

[![Go Reference](https://pkg.go.dev/badge/github.com/vistone/pool.svg)](https://pkg.go.dev/github.com/vistone/pool)
[![Go Report Card](https://goreportcard.com/badge/github.com/vistone/pool)](https://goreportcard.com/report/github.com/vistone/pool)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## 简介

Pool 是一个用 Go 语言实现的高性能、可靠的网络连接池管理系统。它专为高并发场景设计，提供了客户端和服务端两种连接池模式，支持连接ID跟踪、线程安全、自动健康检查、keep-alive 维护以及动态容量与间隔调整等高级特性。

## 特性

- **双模式支持**：同时支持客户端连接池和服务端连接池
- **TLS 安全通信**：支持三种 TLS 安全模式：
  - 无加密模式
  - 自签名证书模式（跳过验证）
  - 验证证书模式（安全模式）
- **连接ID跟踪**：每个连接都有唯一的ID标识，便于管理和追踪
- **线程安全**：采用 sync.Map 和 channel 实现线程安全的操作
- **动态调整**：根据使用情况动态调整连接创建间隔和池容量
- **健康监测**：内置错误统计机制，支持监控和告警
- **IP限制**：可限制接入的客户端IP地址
- **保活机制**：支持 TCP Keep-Alive 设置
- **优雅关闭**：提供完整的资源清理和关闭机制

## 安装

```bash
go get github.com/vistone/pool
```

## 快速开始

### 客户端连接池

```go
package main

import (
    "crypto/tls"
    "net"
    "time"
    "github.com/vistone/pool"
)

func main() {
    // 创建客户端连接池
    clientPool := pool.NewClientPool(
        5,                     // 最小容量
        20,                    // 最大容量
        time.Second,           // 最小创建间隔
        5*time.Second,         // 最大创建间隔
        30*time.Second,        // Keep-Alive 时间
        "2",                   // TLS 模式 (2=验证证书)
        "example.com",         // 主机名
        func() (net.Conn, error) {
            return net.Dial("tcp", "example.com:8080")
        },
    )
    
    // 启动客户端连接池管理器
    go clientPool.ClientManager()
    
    // 获取连接
    conn, err := clientPool.IncomingGet(5 * time.Second)
    if err != nil {
        panic(err)
    }
    
    // 使用连接...
    
    // 归还连接
    // 注意：这里需要根据具体实现确定如何归还连接
}
```

### 服务端连接池

```go
package main

import (
    "crypto/tls"
    "net"
    "time"
    "github.com/vistone/pool"
)

func main() {
    // 创建监听器
    listener, err := net.Listen("tcp", ":8080")
    if err != nil {
        panic(err)
    }
    
    // TLS 配置（可选）
    tlsConfig := &tls.Config{
        // ... TLS 配置
    }
    
    // 创建服务端连接池
    serverPool := pool.NewServerPool(
        100,                   // 最大容量
        "192.168.1.100",       // 允许的客户端IP（空字符串表示不限制）
        tlsConfig,             // TLS 配置（nil 表示不使用 TLS）
        listener,              // 监听器
        30*time.Second,        // Keep-Alive 时间
    )
    
    if serverPool == nil {
        panic("Failed to create server pool")
    }
    
    // 启动服务端连接池管理器
    go serverPool.ServerManager()
    
    // 服务将持续运行并处理连接
}
```

## API 文档

### 结构体

#### Pool
连接池结构体，用于管理多个网络连接。

### 函数

#### NewClientPool
创建新的客户端连接池。

```go
func NewClientPool(
    minCap, maxCap int,
    minIvl, maxIvl time.Duration,
    keepAlive time.Duration,
    tlsCode string,
    hostname string,
    dialer func() (net.Conn, error),
) *Pool
```

参数说明：
- `minCap`: 最小连接池容量
- `maxCap`: 最大连接池容量
- `minIvl`: 最小连接创建间隔
- `maxIvl`: 最大连接创建间隔
- `keepAlive`: TCP Keep-Alive 时间
- `tlsCode`: TLS 安全模式代码 ("0"=无加密, "1"=自签名证书, "2"=验证证书)
- `hostname`: 主机名（用于 TLS 验证）
- `dialer`: 创建连接的函数

#### NewServerPool
创建新的服务端连接池。

```go
func NewServerPool(
    maxCap int,
    clientIP string,
    tlsConfig *tls.Config,
    listener net.Listener,
    keepAlive time.Duration,
) *Pool
```

参数说明：
- `maxCap`: 最大连接池容量
- `clientIP`: 允许的客户端 IP 地址（空字符串表示不限制）
- `tlsConfig`: TLS 配置（nil 表示不使用 TLS）
- `listener`: 网络监听器
- `keepAlive`: TCP Keep-Alive 时间

### 方法

#### ClientManager
客户端连接池管理器，负责维护连接池中的连接数量。

```go
func (p *Pool) ClientManager()
```

#### ServerManager
服务端连接池管理器，负责接受和处理新的连接请求。

```go
func (p *Pool) ServerManager()
```

#### OutgoingGet
根据ID获取指定的连接。

```go
func (p *Pool) OutgoingGet(id string, timeout time.Duration) (net.Conn, error)
```

#### IncomingGet
获取一个可用的连接，并返回其ID。

```go
func (p *Pool) IncomingGet(timeout time.Duration) (string, net.Conn, error)
```

#### Flush
清空连接池中的所有连接。

```go
func (p *Pool) Flush()
```

#### Close
关闭连接池并释放所有资源。

```go
func (p *Pool) Close()
```

#### Ready
检查连接池是否已初始化。

```go
func (p *Pool) Ready() bool
```

#### Active
获取当前活跃连接数。

```go
func (p *Pool) Active() int
```

#### Capacity
获取当前连接池容量。

```go
func (p *Pool) Capacity() int
```

#### Interval
获取当前连接创建间隔。

```go
func (p *Pool) Interval() time.Duration
```

#### AddError
增加错误计数。

```go
func (p *Pool) AddError()
```

#### ErrorCount
获取错误计数。

```go
func (p *Pool) ErrorCount() int
```

#### ResetError
重置错误计数。

```go
func (p *Pool) ResetError()
```

## 动态调整机制

Pool 具有智能的动态调整机制：

1. **连接创建间隔调整**：
   - 当空闲连接少于容量的20%时，减少创建间隔
   - 当空闲连接超过容量的80%时，增加创建间隔

2. **连接池容量调整**：
   - 当连接创建成功率低于20%时，减少池容量
   - 当连接创建成功率高于80%时，增加池容量

## TLS 安全模式

Pool 支持三种 TLS 安全模式：

1. **模式 "0"**：不使用 TLS 加密
2. **模式 "1"**：使用 TLS 自签名证书，跳过服务器证书验证
3. **模式 "2"**：使用 TLS 验证证书，进行完整的服务器证书验证

## 许可证

本项目采用 MIT 许可证。详情请见 [LICENSE](LICENSE) 文件。