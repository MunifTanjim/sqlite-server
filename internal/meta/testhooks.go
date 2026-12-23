package meta

// SetPutStateHookForTesting makes the backup-state writer call fn inside
// each batch transaction before it writes a state; an error fails that
// state. It is for tests in other packages: call it before Open and call
// restore after Close.
func SetPutStateHookForTesting(fn func(BackupState) error) (restore func()) {
	prev := putStateHook
	putStateHook = fn
	return func() { putStateHook = prev }
}
