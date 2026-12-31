package tenant

import "testing"

func TestNameBoundaries(t *testing.T) {
	for _, team := range []string{Default, "red", "red-blue"} {
		name, err := Name(team, "web")
		if err != nil {
			t.Fatal(err)
		}
		if team == Default && name != "web" {
			t.Fatal("legacy name changed")
		}
		if owner, logical := Split(name); owner != team || logical != "web" {
			t.Fatal(owner, logical)
		}
	}
	for _, team := range []string{"", "a--b", "../red"} {
		if _, err := Name(team, "web"); err == nil {
			t.Fatal(team)
		}
	}
	for _, team := range []string{Default, "red", "blue"} {
		if got, err := Name(team, "ktn-red--web"); err == nil {
			t.Fatalf("tenant %s: qualified name accepted as %s", team, got)
		}
	}
}
