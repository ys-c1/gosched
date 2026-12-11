package freq

import "testing"

func TestPick(t *testing.T) {
	ls := []Level{{MHz: 800, Util: 10}, {MHz: 2000, Util: 60}, {MHz: 3000, Util: 90}}
	if Pick(ls, 70) != 1 {
		t.Fatalf("应选第 2 档：%d", Pick(ls, 70))
	}
	if !Dropped(ls, 0, 90) {
		t.Fatal("高利用低档应判降频过度")
	}
	if Dropped(ls, 2, 90) {
		t.Fatal("高档不应判过度")
	}
	if Pick(nil, 50) != -1 {
		t.Fatal("空集合应返回 -1")
	}
}
