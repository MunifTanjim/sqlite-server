package policy

import "testing"

func TestFirstKeyword(t *testing.T) {
	for in, want := range map[string]string{
		"":                         "",
		"   \n":                    "",
		"select 1":                 "SELECT",
		"  /* c */ -- x\n commit;": "COMMIT",
		"Rollback TO sp":           "ROLLBACK",
		"; commit":                 "",
		"'commit'":                 "",
	} {
		if got := FirstKeyword(in); got != want {
			t.Errorf("FirstKeyword(%q) = %q, want %q", in, got, want)
		}
	}
}
