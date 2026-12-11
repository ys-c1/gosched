package pprof

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gosched/internal/model"
)

// FormatVersion 是 JSONL 剖析文件格式版本。
const FormatVersion = 1

// 行类型。
const (
	lineKindHeader = "pprof-part"
	lineKindSample = "sample"
	lineKindFooter = "footer"
)

// PartInfo 描述一个落盘分片文件。
type PartInfo struct {
	Path         string `json:"path"`
	Part         int    `json:"part"`
	Cycle        int64  `json:"cycle"`
	Bytes        int64  `json:"bytes"`         // 磁盘上的实际字节数
	EncodedBytes int64  `json:"encoded_bytes"` // 写入的逻辑字节数（含头/尾）
	Samples      int    `json:"samples"`
	Hits         int64  `json:"hits"`
}

// Profile 是一个周期 Drain 后归并排序的剖析结果。
type Profile struct {
	Cycle       int64    `json:"cycle"`
	Samples     []Sample `json:"samples"` // 按 Hits 降序、Name 升序，确定可复现
	TotalHits   int64    `json:"total_hits"`
	TotalCostUs int64    `json:"total_cost_us"`
	Keys        int      `json:"keys"`
}

// BuildProfile 把多个分片的样本按名字归并，并按 Hits 降序（同分按名字升序）排序。
// 输入相同则输出逐项一致，反复开关/多轮之间结果不漂移。
func BuildProfile(ss []Sample) Profile {
	merged := make(map[string]*Sample, len(ss))
	var order []string
	for i := range ss {
		s := &ss[i]
		if s.Name == "" {
			continue
		}
		v, ok := merged[s.Name]
		if !ok {
			cp := Sample{Name: s.Name, Hits: s.Hits, CostUs: s.CostUs}
			merged[s.Name] = &cp
			order = append(order, s.Name)
			continue
		}
		v.Hits += s.Hits
		v.CostUs += s.CostUs
	}
	out := make([]Sample, 0, len(order))
	var totalHits, totalCost int64
	for _, name := range order {
		v := merged[name]
		out = append(out, *v)
		totalHits += int64(v.Hits)
		totalCost += int64(v.CostUs)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Hits != out[j].Hits {
			return out[i].Hits > out[j].Hits
		}
		return out[i].Name < out[j].Name
	})
	return Profile{Samples: out, TotalHits: totalHits, TotalCostUs: totalCost, Keys: len(out)}
}

// partHeader 是每个分片文件的首行。
type partHeader struct {
	Kind         string `json:"kind"`
	Version      int    `json:"version"`
	Cycle        int64  `json:"cycle"`
	Part         int    `json:"part"`
	MaxFileBytes int64  `json:"max_file_bytes"`
	FlushedAt    string `json:"flushed_at"`
}

type sampleLine struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Hits   int    `json:"hits"`
	CostUs int    `json:"cost_us"`
}

type partFooter struct {
	Kind    string `json:"kind"`
	Cycle   int64  `json:"cycle"`
	Part    int    `json:"part"`
	Samples int    `json:"samples"`
	Hits    int64  `json:"hits"`
	CostUs  int64  `json:"cost_us"`
}

// footerReserve 是轮转判断时为每个文件尾部 footer 行预留的空间，
// 保证含头尾在内的最终文件绝不超过 MaxFileBytes。
const footerReserve = 4096

// RateLimiter 是简单令牌桶：按字节速率放行；rate<=0 表示不限速。
type RateLimiter struct {
	rate   int64 // bytes/s
	tokens int64
	last   int64 // unix nano
}

func NewRateLimiter(rateBps int64) *RateLimiter {
	return &RateLimiter{rate: rateBps, tokens: rateBps, last: time.Now().UnixNano()}
}

// WaitBytes 等待直到可以写 n 字节。默认配置 rate=0 时立即返回。
func (r *RateLimiter) WaitBytes(n int) {
	if r == nil || r.rate <= 0 || n <= 0 {
		return
	}
	now := time.Now().UnixNano()
	elapsed := now - r.last
	r.last = now
	r.tokens += elapsed * r.rate / 1e9
	if r.tokens > r.rate {
		r.tokens = r.rate
	}
	if r.tokens < int64(n) {
		need := int64(n) - r.tokens
		waitNs := need * 1e9 / r.rate
		time.Sleep(time.Duration(waitNs))
		r.tokens = 0
		r.last = time.Now().UnixNano()
		return
	}
	r.tokens -= int64(n)
}

// pacedWriter 把任意 Write 拆成不超过 chunk 字节的小块交给底层文件，
// 块间可选限速。这是“小块落盘、不打满磁盘队列”的执行点。
type pacedWriter struct {
	f       *os.File
	chunk   int
	limiter *RateLimiter
}

func (w *pacedWriter) Write(b []byte) (int, error) {
	total := 0
	for len(b) > 0 {
		n := len(b)
		if n > w.chunk {
			n = w.chunk
		}
		w.limiter.WaitBytes(n)
		off := 0
		for off < n {
			p, err := w.f.Write(b[off:n])
			total += p
			off += p
			if err != nil {
				return total, err
			}
			if p == 0 {
				return total, io.ErrShortWrite
			}
		}
		b = b[n:]
	}
	return total, nil
}

// FileSink 把 Profile 以 JSONL 写入 Dir，并按 MaxFileBytes 在记录边界轮转。
// 每个分片文件都是带独立头/尾的合法 JSONL，可单独解析；同一周期的所有
// part 合并起来就是完整剖面。
type FileSink struct {
	cfg Config
}

// NewFileSink 创建文件 sink 并确保目录存在。
func NewFileSink(cfg Config) (*FileSink, error) {
	c, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if c.Dir == "" {
		return nil, fmt.Errorf("%w: FileSink 需要 Dir", model.ErrBadOption)
	}
	if err := os.MkdirAll(c.Dir, 0o755); err != nil {
		return nil, err
	}
	return &FileSink{cfg: c}, nil
}

// Dir 返回输出目录。
func (s *FileSink) Dir() string { return s.cfg.Dir }

// WriteCycle 写一个周期的剖面，返回各分片信息。
func (s *FileSink) WriteCycle(cycle int64, p Profile) ([]PartInfo, error) {
	limiter := NewRateLimiter(s.cfg.WriteRateBps)
	var parts []PartInfo

	cur := &partWriter{
		cfg:     s.cfg,
		cycle:   cycle,
		part:    1,
		limiter: limiter,
		now:     s.cfg.Now,
	}
	if err := cur.open(); err != nil {
		return nil, err
	}

	for _, sm := range p.Samples {
		line, err := json.Marshal(sampleLine{Kind: lineKindSample, Name: sm.Name, Hits: sm.Hits, CostUs: sm.CostUs})
		if err != nil {
			_ = cur.abort()
			return nil, err
		}
		line = append(line, '\n')
		// 轮转判断：当前文件 + 本行 + footer 预留不得越过硬上限。
		if cur.size+int64(len(line))+footerReserve > s.cfg.MaxFileBytes && cur.samples > 0 {
			info, err := cur.close()
			if err != nil {
				return nil, err
			}
			parts = append(parts, info)
			cur = &partWriter{cfg: s.cfg, cycle: cycle, part: len(parts) + 1, limiter: limiter, now: s.cfg.Now}
			if err := cur.open(); err != nil {
				return nil, err
			}
		}
		if err := cur.writeLine(line); err != nil {
			_ = cur.abort()
			return nil, err
		}
		cur.samples++
		cur.hits += int64(sm.Hits)
		cur.costUs += int64(sm.CostUs)
	}

	info, err := cur.close()
	if err != nil {
		return nil, err
	}
	parts = append(parts, info)
	return parts, nil
}

// partWriter 管理单个分片文件的写入与字节计量。
type partWriter struct {
	cfg     Config
	cycle   int64
	part    int
	limiter *RateLimiter
	now     func() time.Time

	f       *os.File
	pw      *pacedWriter
	bw      *bufio.Writer
	size    int64
	samples int
	hits    int64
	costUs  int64
	path    string
}

func (w *partWriter) open() error {
	name := fmt.Sprintf("%s-c%d-p%d.jsonl", w.cfg.Prefix, w.cycle, w.part)
	w.path = filepath.Join(w.cfg.Dir, name)
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	w.f = f
	w.pw = &pacedWriter{f: f, chunk: w.cfg.ChunkBytes, limiter: w.limiter}
	w.bw = bufio.NewWriterSize(w.pw, w.cfg.ChunkBytes)
	hdr, err := json.Marshal(partHeader{
		Kind: lineKindHeader, Version: FormatVersion, Cycle: w.cycle, Part: w.part,
		MaxFileBytes: w.cfg.MaxFileBytes, FlushedAt: w.now().Format("2006-01-02T15:04:05.000000000Z07:00"),
	})
	if err != nil {
		_ = f.Close()
		return err
	}
	hdr = append(hdr, '\n')
	if _, err := w.bw.Write(hdr); err != nil {
		_ = f.Close()
		return err
	}
	w.size += int64(len(hdr))
	return nil
}

func (w *partWriter) writeLine(line []byte) error {
	n, err := w.bw.Write(line)
	w.size += int64(n)
	return err
}

func (w *partWriter) close() (PartInfo, error) {
	footer, err := json.Marshal(partFooter{
		Kind: lineKindFooter, Cycle: w.cycle, Part: w.part,
		Samples: w.samples, Hits: w.hits, CostUs: w.costUs,
	})
	if err != nil {
		return PartInfo{}, err
	}
	footer = append(footer, '\n')
	if _, err := w.bw.Write(footer); err != nil {
		return PartInfo{}, err
	}
	w.size += int64(len(footer))
	if err := w.bw.Flush(); err != nil {
		return PartInfo{}, err
	}
	// 落盘后做一次轻量元数据同步，保证关闭即持久（不做每块 fsync）。
	if err := w.f.Sync(); err != nil {
		// 某些临时文件系统不支持 Sync；不把它当作数据错误。
		_ = err
	}
	if err := w.f.Close(); err != nil {
		return PartInfo{}, err
	}
	st, err := os.Stat(w.path)
	if err != nil {
		return PartInfo{}, err
	}
	actual := st.Size()
	if actual > w.cfg.MaxFileBytes {
		return PartInfo{}, fmt.Errorf("分片 %s 实际 %d 字节超过上限 %d", w.path, actual, w.cfg.MaxFileBytes)
	}
	return PartInfo{
		Path: w.path, Part: w.part, Cycle: w.cycle,
		Bytes: actual, EncodedBytes: w.size, Samples: w.samples, Hits: w.hits,
	}, nil
}

func (w *partWriter) abort() error {
	if w.bw != nil {
		_ = w.bw.Flush()
	}
	if w.f != nil {
		_ = w.f.Close()
	}
	return os.Remove(w.path)
}

// ReadProfileFile 回读一个 JSONL 分片，返回其中的样本与头尾计数。
func ReadProfileFile(path string) (samples []Sample, hdr partHeader, ftr partFooter, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, hdr, ftr, err
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var raw map[string]json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			if err == io.EOF {
				break
			}
			return nil, hdr, ftr, err
		}
		var kind string
		if err := json.Unmarshal(raw["kind"], &kind); err != nil {
			return nil, hdr, ftr, err
		}
		switch kind {
		case lineKindHeader:
			if err := json.Unmarshal(rawValues(raw), &hdr); err != nil {
				return nil, hdr, ftr, err
			}
		case lineKindSample:
			var sl sampleLine
			if err := json.Unmarshal(rawValues(raw), &sl); err != nil {
				return nil, hdr, ftr, err
			}
			samples = append(samples, Sample{Name: sl.Name, Hits: sl.Hits, CostUs: sl.CostUs})
		case lineKindFooter:
			if err := json.Unmarshal(rawValues(raw), &ftr); err != nil {
				return nil, hdr, ftr, err
			}
		}
	}
	return samples, hdr, ftr, nil
}

// rawValues 把 map[string]json.RawMessage 重新编码回 JSON 供具体结构解码。
func rawValues(raw map[string]json.RawMessage) []byte {
	b, _ := json.Marshal(raw)
	return b
}

// ReadDirProfiles 回读目录下全部 profile JSONL（按文件名排序），
// 返回合并样本与每个文件的 PartInfo 式摘要，供对账使用。
func ReadDirProfiles(dir string) ([]Sample, []PartInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	var paths []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".jsonl") {
			paths = append(paths, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(paths)
	var all []Sample
	var infos []PartInfo
	for _, p := range paths {
		ss, hdr, ftr, err := ReadProfileFile(p)
		if err != nil {
			return nil, nil, fmt.Errorf("解析 %s 失败：%w", p, err)
		}
		st, _ := os.Stat(p)
		var size int64
		if st != nil {
			size = st.Size()
		}
		all = append(all, ss...)
		infos = append(infos, PartInfo{
			Path: p, Part: hdr.Part, Cycle: hdr.Cycle, Bytes: size,
			Samples: ftr.Samples, Hits: ftr.Hits,
		})
	}
	return all, infos, nil
}
