// Package pool 实现了一个高性能、可靠的网络连接池管理系统
package pool

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// defaultMinCap 默认最小连接池容量
	defaultMinCap = 1
	
	// defaultMaxCap 默认最大连接池容量
	defaultMaxCap = 1
	
	// defaultMinIvl 默认最小连接创建间隔
	defaultMinIvl = 1 * time.Second
	
	// defaultMaxIvl 默认最大连接创建间隔
	defaultMaxIvl = 1 * time.Second
	
	// idReadTimeout 连接ID读取超时时间
	idReadTimeout = 1 * time.Minute
	
	// idRetryInterval ID重试间隔
	idRetryInterval = 50 * time.Millisecond
	
	// acceptRetryInterval 接受连接重试间隔
	acceptRetryInterval = 50 * time.Millisecond
	
	// intervalAdjustStep 间隔调整步长
	intervalAdjustStep = 100 * time.Millisecond
	
	// capacityAdjustLowRatio 容量调整低比率阈值
	capacityAdjustLowRatio = 0.2
	
	// capacityAdjustHighRatio 容量调整高比率阈值
	capacityAdjustHighRatio = 0.8
	
	// intervalLowThreshold 间隔调整低阈值
	intervalLowThreshold = 0.2
	
	// intervalHighThreshold 间隔调整高阈值
	intervalHighThreshold = 0.8
)

// Pool 连接池结构体，用于管理多个网络连接
type Pool struct {
	conns     sync.Map                 // 存储连接的映射表
	idChan    chan string              // 可用ID通道
	tlsCode   string                   // TLS安全模式代码
	hostname  string                   // 主机名
	clientIP  string                   // 客户端IP
	tlsConfig *tls.Config              // TLS配置
	dialer    func() (net.Conn, error) // 创建连接的函数
	listener  net.Listener             // 监听器
	first     atomic.Bool              // 首次标志
	errCount  atomic.Int32             // 错误计数
	capacity  atomic.Int32             // 当前容量
	minCap    int                      // 最小容量
	maxCap    int                      // 最大容量
	interval  atomic.Int64             // 连接创建间隔
	minIvl    time.Duration            // 最小间隔
	maxIvl    time.Duration            // 最大间隔
	keepAlive time.Duration            // 保活间隔
	ctx       context.Context          // 上下文
	cancel    context.CancelFunc       // 取消函数
}

// NewClientPool 创建新的客户端连接池
// minCap: 最小连接池容量
// maxCap: 最大连接池容量
// minIvl: 最小连接创建间隔
// maxIvl: 最大连接创建间隔
// keepAlive: TCP保活时间
// tlsCode: TLS安全模式代码 ("0"=无加密, "1"=自签名证书, "2"=验证证书)
// hostname: 主机名（用于TLS验证）
// dialer: 创建连接的函数
func NewClientPool(
	minCap, maxCap int,
	minIvl, maxIvl time.Duration,
	keepAlive time.Duration,
	tlsCode string,
	hostname string,
	dialer func() (net.Conn, error),
) *Pool {
	// 确保最小容量有效
	if minCap <= 0 {
		minCap = defaultMinCap
	}
	
	// 确保最大容量有效
	if maxCap <= 0 {
		maxCap = defaultMaxCap
	}
	
	// 确保最小容量不大于最大容量
	if minCap > maxCap {
		minCap, maxCap = maxCap, minCap
	}

	// 确保最小间隔有效
	if minIvl <= 0 {
		minIvl = defaultMinIvl
	}
	
	// 确保最大间隔有效
	if maxIvl <= 0 {
		maxIvl = defaultMaxIvl
	}
	
	// 确保最小间隔不大于最大间隔
	if minIvl > maxIvl {
		minIvl, maxIvl = maxIvl, minIvl
	}

	// 创建连接池实例
	pool := &Pool{
		conns:     sync.Map{},
		idChan:    make(chan string, maxCap),
		tlsCode:   tlsCode,
		hostname:  hostname,
		dialer:    dialer,
		minCap:    minCap,
		maxCap:    maxCap,
		minIvl:    minIvl,
		maxIvl:    maxIvl,
		keepAlive: keepAlive,
	}
	
	// 初始化容量和间隔
	pool.capacity.Store(int32(minCap))
	pool.interval.Store(int64(minIvl))
	
	// 创建上下文
	pool.ctx, pool.cancel = context.WithCancel(context.Background())
	
	return pool
}

// NewServerPool 创建新的服务端连接池
// maxCap: 最大连接池容量
// clientIP: 允许的客户端IP地址（空字符串表示不限制）
// tlsConfig: TLS配置（nil表示不使用TLS）
// listener: 网络监听器
// keepAlive: TCP保活时间
func NewServerPool(
	maxCap int,
	clientIP string,
	tlsConfig *tls.Config,
	listener net.Listener,
	keepAlive time.Duration,
) *Pool {
	// 确保最大容量有效
	if maxCap <= 0 {
		maxCap = defaultMaxCap
	}

	// 检查监听器是否有效
	if listener == nil {
		return nil
	}

	// 创建连接池实例
	pool := &Pool{
		conns:     sync.Map{},
		idChan:    make(chan string, maxCap),
		clientIP:  clientIP,
		tlsConfig: tlsConfig,
		listener:  listener,
		maxCap:    maxCap,
		keepAlive: keepAlive,
	}
	
	// 创建上下文
	pool.ctx, pool.cancel = context.WithCancel(context.Background())
	
	return pool
}

// createConnection 创建新的客户端连接
// 返回值: 连接创建是否成功
func (p *Pool) createConnection() bool {
	// 使用拨号函数创建连接
	conn, err := p.dialer()
	if err != nil {
		return false
	}

	// 设置TCP保活
	conn.(*net.TCPConn).SetKeepAlive(true)
	conn.(*net.TCPConn).SetKeepAlivePeriod(p.keepAlive)

	var id string
	// 根据TLS代码应用不同级别的TLS安全
	switch p.tlsCode {
	case "0":
		// 不使用TLS
	case "1":
		// 使用自签名证书（不验证）
		tlsConn := tls.Client(conn, &tls.Config{
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS13,
		})
		if err := tlsConn.Handshake(); err != nil {
			conn.Close()
			return false
		}
		conn = tlsConn
	case "2":
		// 使用验证证书（安全模式）
		tlsConn := tls.Client(conn, &tls.Config{
			InsecureSkipVerify: false,
			MinVersion:         tls.VersionTLS13,
			ServerName:         p.hostname,
		})
		if err := tlsConn.Handshake(); err != nil {
			conn.Close()
			return false
		}
		conn = tlsConn
	}

	// 接收连接ID
	conn.SetReadDeadline(time.Now().Add(idReadTimeout))
	buf := make([]byte, 4)
	n, err := io.ReadFull(conn, buf)
	if err != nil || n != 4 {
		conn.Close()
		return false
	}
	id = hex.EncodeToString(buf)
	conn.SetReadDeadline(time.Time{})

	// 建立映射并存入通道
	p.conns.Store(id, conn)
	select {
	case p.idChan <- id:
		return true
	default:
		p.conns.Delete(id)
		conn.Close()
		return false
	}
}

// handleConnection 处理新的服务端连接
// conn: 新的网络连接
func (p *Pool) handleConnection(conn net.Conn) {
	// 确保连接最终被关闭
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()

	// 检查池是否已满
	if p.Active() >= p.maxCap {
		return
	}

	// 设置TCP保活
	conn.(*net.TCPConn).SetKeepAlive(true)
	conn.(*net.TCPConn).SetKeepAlivePeriod(p.keepAlive)

	// 验证客户端IP
	if p.clientIP != "" && conn.RemoteAddr().(*net.TCPAddr).IP.String() != p.clientIP {
		return
	}

	// 应用TLS
	if p.tlsConfig != nil {
		tlsConn := tls.Server(conn, p.tlsConfig)
		if err := tlsConn.Handshake(); err != nil {
			return
		}
		conn = tlsConn
	}

	// 生成连接ID
	rawID, id, err := p.generateID()
	if err != nil {
		return
	}

	// 防止重复连接ID
	if _, exist := p.conns.Load(id); exist {
		return
	}

	// 发送ID给客户端并在成功后建立映射
	if _, err := conn.Write(rawID); err != nil {
		return
	}

	// 尝试放入idChan
	select {
	case p.idChan <- id:
		p.conns.Store(id, conn)
		conn = nil
	default:
		// 池满
		return
	}
}

// ClientManager 客户端连接池管理器
// 负责维护连接池中的连接数量
func (p *Pool) ClientManager() {
	// 如果已有取消函数，则先调用
	if p.cancel != nil {
		p.cancel()
	}
	
	// 创建新的上下文
	p.ctx, p.cancel = context.WithCancel(context.Background())

	// 循环管理连接池
	for p.ctx.Err() == nil {
		// 调整连接创建间隔
		p.adjustInterval()
		
		// 计算需要创建的连接数
		capacity := int(p.capacity.Load())
		need := capacity - len(p.idChan)
		created := 0

		// 如果需要创建连接
		if need > 0 {
			var wg sync.WaitGroup
			results := make(chan int, need)
			
			// 并发创建连接
			for range need {
				wg.Go(func() {
					if p.createConnection() {
						results <- 1
					}
				})
			}
			
			// 等待所有连接创建完成
			wg.Wait()
			close(results)
			
			// 统计成功创建的连接数
			for r := range results {
				created += r
			}
		}

		// 调整连接池容量
		p.adjustCapacity(created)

		// 等待下一个创建周期
		select {
		case <-p.ctx.Done():
			return
		case <-time.After(time.Duration(p.interval.Load())):
		}
	}
}

// ServerManager 服务端连接池管理器
// 负责接受和处理新的连接请求
func (p *Pool) ServerManager() {
	// 如果已有取消函数，则先调用
	if p.cancel != nil {
		p.cancel()
	}
	
	// 创建新的上下文
	p.ctx, p.cancel = context.WithCancel(context.Background())

	// 循环接受连接
	for p.ctx.Err() == nil {
		// 接受新的连接
		conn, err := p.listener.Accept()
		if err != nil {
			// 检查是否应该退出
			if p.ctx.Err() != nil || err == net.ErrClosed {
				return
			}

			// 等待重试
			select {
			case <-p.ctx.Done():
				return
			case <-time.After(acceptRetryInterval):
			}
			continue
		}

		// 异步处理连接
		go p.handleConnection(conn)
	}
}

// OutgoingGet 根据ID获取可用池连接
// id: 连接ID
// timeout: 超时时间
// 返回值: 网络连接和错误信息
func (p *Pool) OutgoingGet(id string, timeout time.Duration) (net.Conn, error) {
	// 创建带超时的上下文
	ctx, cancel := context.WithTimeout(p.ctx, timeout)
	defer cancel()
	
	// 循环尝试获取连接
	for {
		// 尝试加载并删除指定ID的连接
		if conn, ok := p.conns.LoadAndDelete(id); ok {
			// 从通道中取出一个ID（与放入时对应）
			<-p.idChan
			return conn.(net.Conn), nil
		}
		
		// 等待重试或超时
		select {
		case <-time.After(idRetryInterval):
		case <-ctx.Done():
			return nil, fmt.Errorf("OutgoingGet: pool connection not found")
		}
	}
}

// IncomingGet 获取可用池连接返回ID
// timeout: 超时时间
// 返回值: 连接ID、网络连接和错误信息
func (p *Pool) IncomingGet(timeout time.Duration) (string, net.Conn, error) {
	// 创建带超时的上下文
	ctx, cancel := context.WithTimeout(p.ctx, timeout)
	defer cancel()
	
	// 循环尝试获取连接
	for {
		select {
		// 超时
		case <-ctx.Done():
			return "", nil, fmt.Errorf("IncomingGet: insufficient pool connections")
		// 从ID通道获取ID
		case id := <-p.idChan:
			// 尝试加载并删除指定ID的连接
			if conn, ok := p.conns.LoadAndDelete(id); ok {
				return id, conn.(net.Conn), nil
			}
			continue
		}
	}
}

// Flush 清空连接池中的所有连接
func (p *Pool) Flush() {
	// 创建等待组
	var wg sync.WaitGroup
	
	// 遍历所有连接并关闭
	p.conns.Range(func(key, value any) bool {
		wg.Go(func() {
			if value != nil {
				value.(net.Conn).Close()
			}
		})
		return true
	})
	
	// 等待所有连接关闭
	wg.Wait()

	// 重新初始化连接映射和ID通道
	p.conns = sync.Map{}
	p.idChan = make(chan string, p.maxCap)
}

// Close 关闭连接池并释放资源
func (p *Pool) Close() {
	// 调用取消函数
	if p.cancel != nil {
		p.cancel()
	}
	
	// 清空所有连接
	p.Flush()
}

// Ready 检查连接池是否已初始化
// 返回值: 连接池是否已初始化
func (p *Pool) Ready() bool {
	return p.ctx != nil
}

// Active 获取当前活跃连接数
// 返回值: 当前活跃连接数
func (p *Pool) Active() int {
	return len(p.idChan)
}

// Capacity 获取当前连接池容量
// 返回值: 当前连接池容量
func (p *Pool) Capacity() int {
	return int(p.capacity.Load())
}

// Interval 获取当前连接创建间隔
// 返回值: 当前连接创建间隔
func (p *Pool) Interval() time.Duration {
	return time.Duration(p.interval.Load())
}

// AddError 增加错误计数
func (p *Pool) AddError() {
	p.errCount.Add(1)
}

// ErrorCount 获取错误计数
// 返回值: 当前错误计数
func (p *Pool) ErrorCount() int {
	return int(p.errCount.Load())
}

// ResetError 重置错误计数
func (p *Pool) ResetError() {
	p.errCount.Store(0)
}

// adjustInterval 根据连接池使用情况动态调整连接创建间隔
func (p *Pool) adjustInterval() {
	// 获取当前空闲连接数、容量和创建间隔
	idle := len(p.idChan)
	capacity := int(p.capacity.Load())
	interval := time.Duration(p.interval.Load())

	// 如果空闲连接少于容量的低阈值且当前间隔大于最小间隔，则减少间隔
	if idle < int(float64(capacity)*intervalLowThreshold) && interval > p.minIvl {
		newInterval := max(interval-intervalAdjustStep, p.minIvl)
		p.interval.Store(int64(newInterval))
	}

	// 如果空闲连接超过容量的高阈值且当前间隔小于最大间隔，则增加间隔
	if idle > int(float64(capacity)*intervalHighThreshold) && interval < p.maxIvl {
		newInterval := min(interval+intervalAdjustStep, p.maxIvl)
		p.interval.Store(int64(newInterval))
	}
}

// adjustCapacity 根据创建成功率动态调整连接池容量
// created: 成功创建的连接数
func (p *Pool) adjustCapacity(created int) {
	// 获取当前容量
	capacity := int(p.capacity.Load())
	
	// 计算创建成功率
	ratio := float64(created) / float64(capacity)

	// 如果创建成功率低于低比率阈值且当前容量大于最小容量，则减少容量
	if ratio < capacityAdjustLowRatio && capacity > p.minCap {
		p.capacity.Add(-1)
	}

	// 如果创建成功率高于高比率阈值且当前容量小于最大容量，则增加容量
	if ratio > capacityAdjustHighRatio && capacity < p.maxCap {
		p.capacity.Add(1)
	}
}

// generateID 生成唯一连接ID
// 返回值: 原始ID字节、十六进制ID字符串和错误信息
func (p *Pool) generateID() ([]byte, string, error) {
	// 第一次生成特殊ID
	if p.first.CompareAndSwap(false, true) {
		return []byte{0, 0, 0, 0}, "00000000", nil
	}

	// 生成随机ID
	rawID := make([]byte, 4)
	if _, err := rand.Read(rawID); err != nil {
		return nil, "", err
	}
	id := hex.EncodeToString(rawID)
	return rawID, id, nil
}