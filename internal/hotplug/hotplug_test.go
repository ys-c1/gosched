package hotplug

import "testing"

func TestHotplug(t *testing.T) {
	cs := []CPU{{ID: 0, Online: true, Tasks: 5}, {ID: 1, Tasks: 3}}
	if Migrate(cs) != 3 {
		t.Fatalf("需迁移应为 3：%d", Migrate(cs))
	}
	if !Safe(cs) {
		t.Fatal("有在线核应判安全")
	}
	if Safe([]CPU{{ID: 0, Tasks: 1}}) {
		t.Fatal("全部下线应判不安全")
	}
}
