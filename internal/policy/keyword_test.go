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

func TestIsRollback(t *testing.T) {
	for in, want := range map[string]bool{
		"ROLLBACK":                     true,
		"rollback;":                    true,
		"  /* c */ -- x\n Rollback ; ": true,
		"ROLLBACK TRANSACTION":         true,
		"rollback transaction t1;":     true,
		"ROLLBACK TO sp":               false,
		"ROLLBACK TO SAVEPOINT sp":     false,
		"ROLLBACK TRANSACTION TO sp":   false,
		"ROLLBACK; DROP TABLE t":       false,
		"COMMIT":                       false,
		"END":                          false,
		"":                             false,
		"select 'rollback'":            false,
	} {
		if got := IsRollback(in); got != want {
			t.Errorf("IsRollback(%q) = %v, want %v", in, got, want)
		}
	}
}
