package pprof

import (
	"fmt"
	"time"

	"gosched/internal/model"
)

// 题目口径的生产默认值。验收的四项硬指标都由这些上限保证：
//
//	落盘期业务 p99 <= 10ms  —— 热路径只做分片计数，落盘在独立 goroutine 小块写
//	单份文件 <= 32MiB       —— RotatingSink 按记录边界轮转，硬上限 MaxFileBytes
//	剖析 1 秒内             —— 在线聚合 + 有界基数，Drain/Build/编码全量远低于 1s
//	内存 <= 32MiB           —— 分片 map 基数熔断 + 流式编码，子系统记账与进程 RSS 双口径
const (
	// DefaultFlushInterval 是事故口径：剖析文件每 10 秒落盘一次。
	DefaultFlushInterval = 10 * time.Second

	// DefaultMaxFileBytes 是单份剖析文件的硬上限 32MiB。
	DefaultMaxFileBytes int64 = 32 << 20

	// DefaultMemoryBudget 是剖析子系统自记账的内存预算 32MiB。
	DefaultMemoryBudget int64 = 32 << 20

	// DefaultChunkBytes 是落盘时单次 write 的最大块：256KiB。
	// 事故版本把 200MB 作为一个大块一次写，瞬间打满磁盘队列；
	// 小块写让队列里始终只有浅而小的作业。
	DefaultChunkBytes = 256 << 10

	// DefaultShards 是聚合分片数，热路径按样本名 FNV 哈希落片。
	DefaultShards = 16

	// DefaultMaxKeysPerShard 限制每个分片内不同样本名的数量。
	// 超出基数的新名字折叠进 __overflow__ 桶（与真实 profiler 的 top-K+other 同义），
	// 保证内存与单文件体积都有确定性上界。总不同名上限 = Shards*MaxKeysPerShard。
	DefaultMaxKeysPerShard = 2048

	// DefaultMaxNameLen 限制样本名长度（字节），超长截断，防止单个键吞掉预算。
	DefaultMaxNameLen = 96

	// DefaultSampleRate=1 表示全量计数：事件不丢弃，只做合并，对账可以逐项对齐。
	// 大于 1 时每 SampleRate 次记录采 1 次，被采样跳过的次数计入 SampledOut。
	DefaultSampleRate = 1
)

// OverflowName 是基数熔断后所有超界样本名的折叠桶名。
const OverflowName = "__overflow__"

// Config 是剖析流水线的全部可调参数。零值字段经 withDefaults 补成生产默认。
type Config struct {
	// Interval 周期落盘间隔，生产默认 10s；测试可缩短。
	Interval time.Duration

	// MaxFileBytes 单份文件字节硬上限，默认 32MiB。
	MaxFileBytes int64

	// MemoryBudget 剖析子系统自记账内存预算，默认 32MiB。
	MemoryBudget int64

	// ChunkBytes 落盘分块大小，默认 256KiB。
	ChunkBytes int

	// Shards 聚合分片数。
	Shards int

	// MaxKeysPerShard 每分片不同样本名上限。
	MaxKeysPerShard int

	// MaxNameLen 样本名最大字节数。
	MaxNameLen int

	// SampleRate 采样分母，1 为全采。
	SampleRate int

	// WriteRateBps 落盘限速（字节/秒），0 表示不限速（分块+轮转已足够）。
	WriteRateBps int64

	// Dir 输出目录；为空时使用 NullSink（只聚合不落盘，供纯内存测试）。
	Dir string

	// Prefix 文件名前缀，生成 <Prefix>-c<cycle>-p<part>.jsonl。
	Prefix string

	// Now 注入时钟（测试用）；nil 用 time.Now。
	Now func() time.Time
}

// DefaultConfig 返回指向 dir 的生产口径配置。
func DefaultConfig(dir string) Config {
	return Config{
		Interval:        DefaultFlushInterval,
		MaxFileBytes:    DefaultMaxFileBytes,
		MemoryBudget:    DefaultMemoryBudget,
		ChunkBytes:      DefaultChunkBytes,
		Shards:          DefaultShards,
		MaxKeysPerShard: DefaultMaxKeysPerShard,
		MaxNameLen:      DefaultMaxNameLen,
		SampleRate:      DefaultSampleRate,
		WriteRateBps:    0,
		Dir:             dir,
		Prefix:          "profile",
	}
}

// withDefaults 补零值并做边界校验，返回可直接使用的配置。
func (c Config) withDefaults() (Config, error) {
	if c.Interval == 0 {
		c.Interval = DefaultFlushInterval
	}
	if c.Interval < 0 {
		return c, fmt.Errorf("%w: Interval 不能为负", model.ErrBadOption)
	}
	if c.MaxFileBytes == 0 {
		c.MaxFileBytes = DefaultMaxFileBytes
	}
	if c.MaxFileBytes < 4096 {
		return c, fmt.Errorf("%w: MaxFileBytes 至少 4096 字节", model.ErrBadOption)
	}
	if c.MemoryBudget == 0 {
		c.MemoryBudget = DefaultMemoryBudget
	}
	if c.MemoryBudget < 1<<20 {
		return c, fmt.Errorf("%w: MemoryBudget 至少 1MiB", model.ErrBadOption)
	}
	if c.ChunkBytes == 0 {
		c.ChunkBytes = DefaultChunkBytes
	}
	if c.ChunkBytes < 1<<10 || c.ChunkBytes > 16<<20 {
		return c, fmt.Errorf("%w: ChunkBytes 应在 1KiB..16MiB", model.ErrBadOption)
	}
	if c.Shards == 0 {
		c.Shards = DefaultShards
	}
	if c.Shards < 1 || c.Shards > 256 {
		return c, fmt.Errorf("%w: Shards 应在 1..256", model.ErrBadOption)
	}
	if c.MaxKeysPerShard == 0 {
		c.MaxKeysPerShard = DefaultMaxKeysPerShard
	}
	if c.MaxKeysPerShard < 1 || c.MaxKeysPerShard > 1<<20 {
		return c, fmt.Errorf("%w: MaxKeysPerShard 越界", model.ErrBadOption)
	}
	if c.MaxNameLen == 0 {
		c.MaxNameLen = DefaultMaxNameLen
	}
	if c.MaxNameLen < 16 || c.MaxNameLen > 4096 {
		return c, fmt.Errorf("%w: MaxNameLen 应在 16..4096", model.ErrBadOption)
	}
	if c.SampleRate == 0 {
		c.SampleRate = DefaultSampleRate
	}
	if c.SampleRate < 1 {
		return c, fmt.Errorf("%w: SampleRate 必须 >= 1", model.ErrBadOption)
	}
	if c.WriteRateBps < 0 {
		return c, fmt.Errorf("%w: WriteRateBps 不能为负", model.ErrBadOption)
	}
	if c.Prefix == "" {
		c.Prefix = "profile"
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c, nil
}

// WithDefaults 是 withDefaults 的导出包装，供 cmd/pprofverify 等外部包使用。
func (c Config) WithDefaults() (Config, error) { return c.withDefaults() }

// maxKeys 返回全周期不同样本名的硬上限（含每个分片各自的 overflow 桶）。
func (c Config) maxKeys() int { return c.Shards * c.MaxKeysPerShard }
