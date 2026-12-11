package freq

// CurvePoint 是频率曲线上的一个采样点。
type CurvePoint struct {
	AtMS int64 `json:"at_ms"` // 虚拟时刻
	MHz  int   `json:"mhz"`   // 当时生效频率
	Util int   `json:"util"`  // 当时采样利用率（可为 0）
}

// DropEvent 描述曲线上的一次频率回落及独立审计结论。
type DropEvent struct {
	AtMS      int64  `json:"at_ms"`
	FromMHz   int    `json:"from_mhz"`
	ToMHz     int    `json:"to_mhz"`
	Util      int    `json:"util"`
	Kind      string `json:"kind"`       // high-pressure / contradicted / normal
	FalseDrop bool   `json:"false_drop"` // 是否误降频
}

// Audit 是对一条频率曲线的独立审计结果。
type Audit struct {
	Points            int         `json:"points"`
	MinMHz            int         `json:"min_mhz"`
	MaxMHz            int         `json:"max_mhz"`
	Drops             []DropEvent `json:"drops"`
	DropCount         int         `json:"drop_count"`
	FalseDrops        int         `json:"false_drops"`
	HighPressureDrops int         `json:"high_pressure_drops"`
	ContradictedDrops int         `json:"contradicted_drops"`
	MaxRampToMaxMS    int64       `json:"max_ramp_to_max_ms"` // 从首个达到最高档阈值的采样到首次到顶的最大时延
	ReachMax          bool        `json:"reach_max"`
}

// AuditCurve 只看曲线本身，用题面口径判定误降频，可被验收方独立调用：
//
//   - 回落发生时（或相邻采样）利用率仍 >80% → high-pressure，计误降；
//   - 回落后 ContradictWindowMS 内频率又回到原高档、且期间存在 util>80
//     的采样 → contradicted（抖动式误降），计误降；
//   - 其余回落视为负载真实下降后的正常降档。
//
// levels 用于确定最高档与最高档进入阈值；传 nil 用 DefaultLevels。
func AuditCurve(pts []CurvePoint, levels []Level) Audit {
	if len(levels) == 0 {
		levels = DefaultLevels
	}
	a := Audit{Points: len(pts), MinMHz: 1 << 30}
	if len(pts) == 0 {
		a.MinMHz = 0
		return a
	}
	top := levels[len(levels)-1]
	a.MaxMHz = top.MHz

	// 第一遍：极值、回落事件、高压判定。
	for i, p := range pts {
		if p.MHz < a.MinMHz {
			a.MinMHz = p.MHz
		}
		if p.MHz >= top.MHz {
			a.ReachMax = true
		}
		if i == 0 {
			continue
		}
		prev := pts[i-1]
		if p.MHz < prev.MHz {
			u := p.Util
			if prev.Util > u {
				u = prev.Util
			}
			ev := DropEvent{
				AtMS: p.AtMS, FromMHz: prev.MHz, ToMHz: p.MHz, Util: u,
			}
			if u > HighPressureUtil {
				ev.Kind = "high-pressure"
				ev.FalseDrop = true
				a.HighPressureDrops++
				a.FalseDrops++
			} else {
				ev.Kind = "normal"
			}
			a.Drops = append(a.Drops, ev)
		}
	}

	// 第二遍：矛盾回落（降下去很快又升回来，且高压未解除）。
	const windowMS int64 = 100
	for di := range a.Drops {
		d := &a.Drops[di]
		if d.FalseDrop {
			continue
		}
		for _, p := range pts {
			if p.AtMS <= d.AtMS || p.AtMS > d.AtMS+windowMS {
				continue
			}
			if p.MHz >= d.FromMHz {
				// 窗口内回到原档；检查窗口内是否仍有高压采样。
				for _, q := range pts {
					if q.AtMS >= d.AtMS && q.AtMS <= p.AtMS && q.Util > HighPressureUtil {
						d.Kind = "contradicted"
						d.FalseDrop = true
						a.ContradictedDrops++
						a.FalseDrops++
						break
					}
				}
				break
			}
		}
	}
	a.DropCount = len(a.Drops)

	// 升顶时延：每个「首次出现 util>=top.Util」的需求段，到曲线首次
	// 出现 top.MHz 的时间差；取所有段的最大值。
	a.MaxRampToMaxMS = maxRampLatency(pts, top.Util, top.MHz)
	return a
}

// maxRampLatency 扫描若干高需求段，返回需求出现到频率到顶的最大毫秒数。
func maxRampLatency(pts []CurvePoint, topUtil, topMHz int) int64 {
	var worst int64
	var demandAt int64
	inDemand := false
	for _, p := range pts {
		if !inDemand && p.Util >= topUtil {
			inDemand = true
			demandAt = p.AtMS
		}
		if inDemand && p.MHz >= topMHz {
			if d := p.AtMS - demandAt; d > worst {
				worst = d
			}
			inDemand = false
		}
	}
	return worst
}
