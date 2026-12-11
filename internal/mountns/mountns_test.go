package mountns

import (
	"testing"

	"gosched/internal/model"
)

func TestMountns(t *testing.T) {
	ms := []Mount{{Source: "/a", Target: "/x"}, {Source: "/b", Target: "/y", Shared: true}}
	if err := Check(ms); err != nil {
		t.Fatal(err)
	}
	dup := append([]Mount(nil), ms...)
	dup[1].Target = "/x"
	if err := Check(dup); err != model.ErrConflict {
		t.Fatalf("目标重复应报错：%v", err)
	}
	if SharedCount(ms) != 1 {
		t.Fatalf("共享挂载应为 1：%d", SharedCount(ms))
	}
}
